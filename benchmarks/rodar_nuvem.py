"""Experimentos com os bancos em nuvem (E9: 10 consultas; E10: tempo de carga). Protocolo em benchmarks/README.md.

    python benchmarks/rodar_nuvem.py [E9 E10]

E9: cada consulta roda 1 vez de aquecimento + 5 medidas no Supabase (usuário de leitura) e no MongoDB. Para separar
rede de processamento, registra também o tempo no servidor (EXPLAIN ANALYZE no PostgreSQL; executionTimeMillis
do explain no MongoDB) e a latência de ida e volta (SELECT 1 / ping), medida antes de cada consulta.
E10: carga de fato_deter (131.720 linhas) em tabela/coleção temporária, 5 repetições, mesmo lote e mesma máquina.
"""
from __future__ import annotations

import csv
import os
import re
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))
from mongodb.pipelines import PIPELINES, banco  # noqa: E402
from src.carga_supabase import valor  # noqa: E402
from src.testar_conexoes import carregar_env  # noqa: E402

REPETICOES = 5
RESULTADOS = RAIZ / "benchmarks/resultados.csv"
COLUNAS = ["experimento", "variante", "parametro", "repeticao", "segundos", "linhas_entrada", "bytes_entrada",
           "linhas_saida", "motor", "ambiente", "data_hora_utc", "app_id", "observacao"]
EXTRAS = RAIZ / "benchmarks/resultados_nuvem_detalhe.csv"


def agora() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def gravar(linhas: list[dict], detalhes: list[dict]) -> None:
    with RESULTADOS.open("a", newline="", encoding="utf-8") as f:
        campos = RESULTADOS.open(encoding="utf-8").readline().strip().split(",")  # segue o cabeçalho atual
        csv.DictWriter(f, fieldnames=campos, restval="").writerows(linhas)
    novo = not EXTRAS.exists()
    with EXTRAS.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(detalhes[0]))
        if novo:
            w.writeheader()
        w.writerows(detalhes)


def base(exp, variante, param, rep, seg, saida, motor, obs="", entrada=None):
    return {"experimento": exp, "variante": variante, "parametro": param, "repeticao": rep, "segundos": seg,
            "linhas_entrada": entrada, "bytes_entrada": None, "linhas_saida": saida, "motor": motor,
            "ambiente": "cliente local; Supabase us-east-2; Atlas M0", "data_hora_utc": agora(), "app_id": "",
            "observacao": obs}


def consultas_sql() -> dict[str, str]:
    texto = (RAIZ / "supabase/consultas.sql").read_text(encoding="utf-8")
    b = re.split(r"^-- (Q\d\d): .*$", texto, flags=re.M)[1:]
    return {b[i]: b[i + 1].strip().rstrip(";") for i in range(0, len(b), 2)}


def e9() -> None:
    pg = psycopg.connect(os.environ.get("SUPABASE_LEITOR_URL") or os.environ["SUPABASE_DB_URL"])
    cli, db = banco()
    for q, sql in consultas_sql().items():
        linhas, det = [], []
        for rep in range(REPETICOES + 1):
            # Supabase
            t = time.perf_counter(); pg.execute("SELECT 1").fetchone(); rede = time.perf_counter() - t
            t = time.perf_counter(); n = len(pg.execute(sql).fetchall()); seg = time.perf_counter() - t
            plano = pg.execute(f"EXPLAIN (ANALYZE, FORMAT JSON) {sql}").fetchone()[0][0]
            servidor = (plano["Planning Time"] + plano["Execution Time"]) / 1000
            linhas.append(base("E9", "supabase", q, rep, round(seg, 4), n, "postgresql"))
            det.append({"experimento": "E9", "motor": "supabase", "consulta": q, "repeticao": rep,
                        "total_s": round(seg, 4), "servidor_s": round(servidor, 4), "rede_rtt_s": round(rede, 4)})
            # MongoDB
            colecao, pipeline = PIPELINES[q]
            t = time.perf_counter(); db.command("ping"); rede = time.perf_counter() - t
            t = time.perf_counter(); n = len(list(db[colecao].aggregate(pipeline))); seg = time.perf_counter() - t
            exp = db.command("explain", {"aggregate": colecao, "pipeline": pipeline, "cursor": {}},
                             verbosity="executionStats")
            ms = _tempo_mongo(exp)
            linhas.append(base("E9", "mongodb", q, rep, round(seg, 4), n, "mongodb"))
            det.append({"experimento": "E9", "motor": "mongodb", "consulta": q, "repeticao": rep,
                        "total_s": round(seg, 4), "servidor_s": None if ms is None else round(ms / 1000, 4),
                        "rede_rtt_s": round(rede, 4)})
        gravar(linhas, det)
        for m in ["supabase", "mongodb"]:
            ts = [x["segundos"] for x in linhas if x["variante"] == m and x["repeticao"] > 0]
            print(f"E9 {m:<9} {q} mediana {statistics.median(ts):.3f} s", flush=True)
    pg.close()
    cli.close()


def _tempo_mongo(exp: dict):
    """executionTimeMillis do explain (procura no documento, que varia conforme o pipeline)."""
    if isinstance(exp, dict):
        for k, v in exp.items():
            if k in ("executionTimeMillis", "executionTimeMillisEstimate") and isinstance(v, (int, float)):
                return v
            r = _tempo_mongo(v)
            if r is not None:
                return r
    elif isinstance(exp, list):
        for v in exp:
            r = _tempo_mongo(v)
            if r is not None:
                return r
    return None


def e10() -> None:
    df = pd.read_parquet(RAIZ / "data/nuvem/fato_deter.parquet")
    linhas_pg = [[valor(v) for v in r] for r in df.itertuples(index=False, name=None)]
    docs = [{k: valor(v) for k, v in zip(df.columns, r)} for r in df.itertuples(index=False, name=None)]
    cols = ", ".join(df.columns)
    pg = psycopg.connect(os.environ["SUPABASE_DB_URL"])
    cli, db = banco()
    from pymongo import MongoClient
    db = MongoClient(os.environ["MONGODB_URI"])[os.environ.get("MONGODB_DB", "dw_desmatamento")]  # usuário de carga
    linhas, det = [], []
    for rep in range(REPETICOES + 1):
        pg.execute("DROP TABLE IF EXISTS dw.bench_carga")
        pg.execute("CREATE TABLE dw.bench_carga (LIKE dw.fato_deter INCLUDING DEFAULTS)")
        pg.commit()
        t = time.perf_counter()
        with pg.cursor() as cur, cur.copy(f"COPY dw.bench_carga ({cols}) FROM STDIN") as cp:
            for r in linhas_pg:
                cp.write_row(r)
        pg.commit()
        seg = time.perf_counter() - t
        linhas.append(base("E10", "supabase_copy", "fato_deter", rep, round(seg, 3), len(df), "postgresql",
                           entrada=len(df)))
        db.drop_collection("bench_carga")
        t = time.perf_counter()
        for i in range(0, len(docs), 10_000):
            db.bench_carga.insert_many([dict(d) for d in docs[i:i + 10_000]], ordered=False)
        seg = time.perf_counter() - t
        linhas.append(base("E10", "mongodb_insert_many", "fato_deter", rep, round(seg, 3), len(df), "mongodb",
                           obs="lotes de 10.000", entrada=len(df)))
        det += [{"experimento": "E10", "motor": l["variante"], "consulta": "fato_deter", "repeticao": rep,
                 "total_s": l["segundos"], "servidor_s": None, "rede_rtt_s": None} for l in linhas[-2:]]
        print(f"E10 rep {rep}: supabase {linhas[-2]['segundos']} s, mongodb {linhas[-1]['segundos']} s", flush=True)
    pg.execute("DROP TABLE IF EXISTS dw.bench_carga"); pg.commit(); pg.close()
    db.drop_collection("bench_carga")
    cli.close()
    gravar(linhas, det)


if __name__ == "__main__":
    carregar_env()
    for e in sys.argv[1:] or ["E9", "E10"]:
        {"E9": e9, "E10": e10}[e]()
