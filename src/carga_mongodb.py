"""Carga do recorte D6 (data/nuvem/*.parquet) no MongoDB Atlas (banco MONGODB_DB).

Modelagem orientada a documentos: cada fato vira um documento com as dimensões EMBUTIDAS (município, satélite,
classe, faixa), porque as dimensões são pequenas, quase imutáveis e sempre lidas junto com o fato — embutir evita
$lookup em todas as consultas. Os agregados da Gold viram coleções próprias (leitura direta pelo painel).

    python src/carga_mongodb.py

Saídas: reports/mongodb_carga.csv (tempo por coleção e índice) e reports/mongodb_tamanho.csv (db.stats e collStats).
"""
from __future__ import annotations

import math
import os
import sys
import time
from decimal import Decimal
from pathlib import Path

import pandas as pd
from pymongo import ASCENDING, MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.testar_conexoes import RAIZ, carregar_env  # noqa: E402

LOTE = 10_000
INDICES = {
    "focos_mensal": [[("bioma", ASCENDING), ("referencia", ASCENDING), ("ano", ASCENDING)],
                     [("municipio.uf", ASCENDING), ("ano", ASCENDING)]],
    "deter_mensal": [[("grupo", ASCENDING), ("ano", ASCENDING), ("mes", ASCENDING)],
                     [("municipio.cod", ASCENDING)]],
    "prodes_anual": [[("bioma", ASCENDING), ("ano", ASCENDING)]],
    "agregados_uf_ano": [[("ano", ASCENDING), ("uf", ASCENDING)]],
    "agregados_bioma_mes": [[("bioma", ASCENDING), ("ano", ASCENDING), ("mes", ASCENDING)]],
    "agregados_municipio_ano": [[("ano", ASCENDING), ("uf", ASCENDING)]],
}


def ler(nome: str) -> pd.DataFrame:
    return pd.read_parquet(RAIZ / f"data/nuvem/{nome}.parquet")


def limpo(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    if isinstance(v, Decimal):
        return float(v)
    return v.item() if hasattr(v, "item") else v


def documentos() -> dict[str, list[dict]]:
    tempo = ler("dim_tempo").set_index("sk_tempo")
    mun = ler("dim_municipio").set_index("sk_municipio")
    uf = ler("dim_uf").set_index("sk_uf")
    bioma = ler("dim_bioma").set_index("sk_bioma").bioma
    sat = ler("dim_satelite").set_index("sk_satelite")
    classe = ler("dim_classe_deter").set_index("sk_classe")
    faixa = ler("dim_faixa_area").set_index("sk_faixa")

    def m(sk):
        r = mun.loc[sk]
        return {"cod": int(r.cod_municipio), "nome": r.municipio, "uf": r.uf, "uf_nome": r.uf_nome,
                "regiao": r.regiao, "area_km2": limpo(r.area_km2)}

    mun_doc = {sk: m(sk) for sk in mun.index}
    docs: dict[str, list[dict]] = {}
    f = ler("fato_focos")
    # Focos: documento enxuto por causa da cota de 512 MB do M0 (a primeira versão, com o município completo e
    # as medidas de risco de fogo e dias sem chuva, passou do limite). Município só com código, UF e região;
    # as medidas auxiliares ficam na Gold e no Supabase.
    mun_curto = {sk: {"cod": v["cod"], "uf": v["uf"], "regiao": v["regiao"]} for sk, v in mun_doc.items()}
    docs["focos_mensal"] = [{
        "ano": int(tempo.at[r.sk_tempo, "ano"]), "mes": int(tempo.at[r.sk_tempo, "mes"]),
        "municipio": mun_curto[r.sk_municipio], "bioma": bioma[r.sk_bioma],
        "satelite": sat.at[r.sk_satelite, "satelite"], "referencia": bool(sat.at[r.sk_satelite, "referencia"]),
        "n_focos": int(r.n_focos), **({"soma_frp": float(r.soma_frp), "n_frp": int(r.n_frp),
                                       "frp_max": float(r.frp_max)} if r.n_frp else {}),
    } for r in f.itertuples(index=False)]
    d = ler("fato_deter")
    docs["deter_mensal"] = [{
        "ano": int(tempo.at[r.sk_tempo, "ano"]), "mes": int(tempo.at[r.sk_tempo, "mes"]),
        "municipio": {k: v for k, v in mun_doc[r.sk_municipio].items() if k != "uf_nome"},
        "bioma": bioma[r.sk_bioma], "classe": classe.at[r.sk_classe, "classe"], "grupo": classe.at[r.sk_classe, "grupo"],
        "faixa": {"ordem": int(r.sk_faixa), "nome": faixa.at[r.sk_faixa, "faixa"]},
        "n_alertas": int(r.n_alertas), "area_km2": float(r.area_km2), "area_max_km2": float(r.area_max_km2),
    } for r in d.itertuples(index=False)]
    p = ler("fato_prodes")
    docs["prodes_anual"] = [{
        "ano": int(r.ano),
        "uf": {"sigla": uf.at[r.sk_uf, "uf"], "nome": uf.at[r.sk_uf, "uf_nome"], "regiao": uf.at[r.sk_uf, "regiao"],
               "area_km2": float(uf.at[r.sk_uf, "area_km2"])},
        "bioma": bioma[r.sk_bioma], "faixa": {"ordem": int(r.sk_faixa), "nome": faixa.at[r.sk_faixa, "faixa"]},
        "n_poligonos": int(r.n_poligonos), "area_km2": float(r.area_km2), "area_max_km2": float(r.area_max_km2),
    } for r in p.itertuples(index=False)]
    for nome in ["agg_uf_ano", "agg_bioma_mes", "agg_municipio_ano"]:
        df = ler(nome)
        docs[nome.replace("agg_", "agregados_")] = [{k: limpo(v) for k, v in zip(df.columns, linha)}
                                                     for linha in df.itertuples(index=False, name=None)]
    return docs


def main() -> None:
    carregar_env()
    cli = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=20000)
    db = cli[os.environ.get("MONGODB_DB", "dw_desmatamento")]
    t = time.perf_counter()
    docs = documentos()
    registro = [{"etapa": "montar_documentos", "colecao": "", "documentos": sum(map(len, docs.values())),
                 "segundos": round(time.perf_counter() - t, 2)}]
    for nome, lista in docs.items():
        db.drop_collection(nome)
        t = time.perf_counter()
        for i in range(0, len(lista), LOTE):
            db[nome].insert_many(lista[i:i + LOTE], ordered=False)
        registro.append({"etapa": "insert_many", "colecao": nome, "documentos": len(lista),
                         "segundos": round(time.perf_counter() - t, 2)})
        print(registro[-1], flush=True)
        t = time.perf_counter()
        for chaves in INDICES.get(nome, []):
            db[nome].create_index(chaves)
        registro.append({"etapa": "indices", "colecao": nome, "documentos": 0,
                         "segundos": round(time.perf_counter() - t, 2)})
    est = db.command("dbstats", scale=1024 * 1024)
    tam = [{"colecao": c, "documentos": s["count"], "mb_dados": round(s["size"], 2),
            "mb_armazenamento": round(s["storageSize"], 2), "mb_indices": round(s["totalIndexSize"], 2)}
           for c in docs for s in [db.command("collStats", c, scale=1024 * 1024)]]
    tam.append({"colecao": "(db.stats)", "documentos": est["objects"], "mb_dados": round(est["dataSize"], 2),
                "mb_armazenamento": round(est["storageSize"], 2), "mb_indices": round(est["indexSize"], 2)})
    pd.DataFrame(registro).to_csv(RAIZ / "reports/mongodb_carga.csv", index=False)
    pd.DataFrame(tam).to_csv(RAIZ / "reports/mongodb_tamanho.csv", index=False)
    print(pd.DataFrame(tam).to_string(index=False))
    print("carga total (s):", round(sum(r["segundos"] for r in registro), 1))
    cli.close()


if __name__ == "__main__":
    main()
