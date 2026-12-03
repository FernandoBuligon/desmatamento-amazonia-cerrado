"""Carga do recorte D6 (data/nuvem/*.parquet) no Supabase: esquema, COPY por tabela, índices, visão
materializada, usuário somente leitura e tamanho ocupado.

    python src/carga_supabase.py

Saídas: reports/supabase_carga.csv (linhas e tempo de cada etapa) e reports/supabase_tamanho.csv.
A senha do usuário somente leitura é gerada aqui e gravada só no .env (SUPABASE_LEITOR_URL).
"""
from __future__ import annotations

import math
import re
import secrets
import sys
import time
from decimal import Decimal
from pathlib import Path

import pandas as pd
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.testar_conexoes import RAIZ, carregar_env  # noqa: E402

ORDEM = ["dim_tempo", "dim_municipio", "dim_uf", "dim_bioma", "dim_satelite", "dim_classe_deter", "dim_faixa_area",
         "fato_focos", "fato_deter", "fato_prodes", "agg_uf_ano", "agg_bioma_mes", "agg_municipio_ano"]
LEITOR = "leitor_dw"


def valor(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if isinstance(v, Decimal):
        return float(v)
    return v.item() if hasattr(v, "item") else v


def copiar(con: psycopg.Connection, tabela: str) -> tuple[int, float]:
    df = pd.read_parquet(RAIZ / f"data/nuvem/{tabela}.parquet")
    cols = ", ".join(df.columns)
    t = time.perf_counter()
    with con.cursor() as cur, cur.copy(f"COPY dw.{tabela} ({cols}) FROM STDIN") as cp:
        for linha in df.itertuples(index=False, name=None):
            cp.write_row([valor(v) for v in linha])
    con.commit()
    return len(df), round(time.perf_counter() - t, 2)


def usuario_leitura(con: psycopg.Connection, url: str) -> None:
    senha = secrets.token_hex(16)
    with con.cursor() as cur:
        existe = cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (LEITOR,)).fetchone()
        acao = "ALTER" if existe else "CREATE"
        cur.execute(f"{acao} ROLE {LEITOR} LOGIN PASSWORD '{senha}'")
        cur.execute(f"GRANT USAGE ON SCHEMA dw TO {LEITOR}")
        cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA dw TO {LEITOR}")
        cur.execute(f"ALTER ROLE {LEITOR} SET default_transaction_read_only = on")
    con.commit()
    # postgresql://postgres.<ref>:<senha>@host -> postgresql://leitor_dw.<ref>:<nova>@host
    leitor = re.sub(r"://postgres(\.[^:]+):[^@]+@", rf"://{LEITOR}\1:{senha}@", url)
    env = RAIZ / ".env"
    linhas = [x for x in env.read_text(encoding="utf-8").splitlines() if not x.startswith("SUPABASE_LEITOR_URL=")]
    env.write_text("\n".join(linhas + [f"SUPABASE_LEITOR_URL={leitor}"]) + "\n", encoding="utf-8")


def main() -> None:
    carregar_env()
    import os
    url = os.environ["SUPABASE_DB_URL"]
    esquema, pos = (RAIZ / "supabase/schema.sql").read_text(encoding="utf-8").split("-- @POS_CARGA")
    registro = []
    with psycopg.connect(url, connect_timeout=20) as con:
        con.execute("SET statement_timeout = 0")
        t = time.perf_counter()
        con.execute(esquema)
        con.commit()
        registro.append({"etapa": "esquema", "tabela": "", "linhas": 0, "segundos": round(time.perf_counter() - t, 2)})
        for tab in ORDEM:
            n, s = copiar(con, tab)
            registro.append({"etapa": "copy", "tabela": tab, "linhas": n, "segundos": s})
            print(registro[-1], flush=True)
        t = time.perf_counter()
        con.execute(pos)
        con.commit()
        registro.append({"etapa": "indices_mv_analyze", "tabela": "", "linhas": 0,
                         "segundos": round(time.perf_counter() - t, 2)})
        print(registro[-1], flush=True)
        usuario_leitura(con, url)
        tam = pd.DataFrame(con.execute("""
            SELECT c.relname AS tabela, c.relkind AS tipo,
                   ROUND(pg_total_relation_size(c.oid) / 1048576.0, 2) AS mb_total,
                   ROUND(pg_relation_size(c.oid) / 1048576.0, 2) AS mb_dados,
                   ROUND(pg_indexes_size(c.oid) / 1048576.0, 2) AS mb_indices
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'dw' AND c.relkind IN ('r', 'm') ORDER BY mb_total DESC""").fetchall(),
            columns=["tabela", "tipo", "mb_total", "mb_dados", "mb_indices"])
        banco = con.execute("SELECT ROUND(pg_database_size(current_database()) / 1048576.0, 1)").fetchone()[0]
    tam.loc[len(tam)] = ["(banco inteiro: pg_database_size)", "", banco, None, None]
    pd.DataFrame(registro).to_csv(RAIZ / "reports/supabase_carga.csv", index=False)
    tam.to_csv(RAIZ / "reports/supabase_tamanho.csv", index=False)
    print(tam.to_string(index=False))
    print("carga total (s):", round(sum(r["segundos"] for r in registro), 1))


if __name__ == "__main__":
    main()
