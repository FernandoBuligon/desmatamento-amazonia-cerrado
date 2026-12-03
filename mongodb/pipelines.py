"""As 10 consultas analíticas como pipelines de agregação do MongoDB (recorte D6, coleções de src/carga_mongodb.py).

    python mongodb/pipelines.py        # executa, grava reports/consultas_mongodb/qNN.csv e o explain de Q03 e Q06

Cada entrada de PIPELINES é (coleção, pipeline) e corresponde à consulta de mesmo número em
warehouse/consultas.sql. Diferenças de linguagem: joins não são necessários (dimensões embutidas); LAG vira
$setWindowFields + $shift; CORR é calculada a partir de somas ($group) e da fórmula de Pearson.
Observação: $round arredonda metade para o par (banker's rounding); o PostgreSQL arredonda metade para cima,
então pode haver diferença de 1 na última casa decimal em valores exatamente no meio.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

ANOS = {"$gte": 2016, "$lte": 2025}

PIPELINES: dict[str, tuple[str, list[dict]]] = {
    "Q01": ("prodes_anual", [
        {"$group": {"_id": {"ano": "$ano", "bioma": "$bioma"}, "area_km2": {"$sum": "$area_km2"},
                    "poligonos": {"$sum": "$n_poligonos"}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "bioma": "$_id.bioma", "area_km2": {"$round": ["$area_km2", 1]},
                      "poligonos": 1}},
        {"$sort": {"bioma": 1, "ano": 1}},
    ]),
    "Q02": ("prodes_anual", [
        {"$group": {"_id": {"uf": "$uf.sigla", "uf_nome": "$uf.nome"}, "area_km2": {"$sum": "$area_km2"},
                    "area_uf": {"$max": "$uf.area_km2"}}},
        {"$project": {"_id": 0, "uf": "$_id.uf", "uf_nome": "$_id.uf_nome", "area_km2": {"$round": ["$area_km2", 1]},
                      "pct_territorio_uf": {"$round": [{"$divide": [{"$multiply": [100, "$area_km2"]}, "$area_uf"]}, 3]}}},
        {"$sort": {"area_km2": -1}},
        {"$limit": 10},
    ]),
    "Q03": ("deter_mensal", [
        {"$group": {"_id": {"ano": "$ano", "mes": "$mes", "bioma": "$bioma", "grupo": "$grupo"},
                    "alertas": {"$sum": "$n_alertas"}, "area_km2": {"$sum": "$area_km2"}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "mes": "$_id.mes", "bioma": "$_id.bioma", "grupo": "$_id.grupo",
                      "alertas": 1, "area_km2": {"$round": ["$area_km2", 2]}}},
        {"$sort": {"ano": 1, "mes": 1, "bioma": 1, "grupo": 1}},
    ]),
    "Q04": ("prodes_anual", [
        {"$group": {"_id": {"bioma": "$bioma", "sk_faixa": "$faixa.ordem", "faixa": "$faixa.nome"},
                    "poligonos": {"$sum": "$n_poligonos"}, "area_km2": {"$sum": "$area_km2"}}},
        {"$addFields": {"produto": "PRODES"}},
        {"$unionWith": {"coll": "deter_mensal", "pipeline": [
            {"$group": {"_id": {"bioma": "$bioma", "sk_faixa": "$faixa.ordem", "faixa": "$faixa.nome"},
                        "poligonos": {"$sum": "$n_alertas"}, "area_km2": {"$sum": "$area_km2"}}},
            {"$addFields": {"produto": "DETER"}}]}},
        {"$project": {"_id": 0, "produto": 1, "bioma": "$_id.bioma", "sk_faixa": "$_id.sk_faixa",
                      "faixa": "$_id.faixa", "poligonos": 1, "area_km2": {"$round": ["$area_km2", 1]}}},
        {"$sort": {"produto": 1, "bioma": 1, "sk_faixa": 1}},
    ]),
    "Q05": ("deter_mensal", [
        {"$match": {"grupo": "desmatamento", "municipio.cod": {"$gt": 0}}},
        {"$group": {"_id": {"municipio": "$municipio.nome", "uf": "$municipio.uf"},
                    "area_km2": {"$sum": "$area_km2"}, "area_mun": {"$max": "$municipio.area_km2"}}},
        {"$project": {"_id": 0, "municipio": "$_id.municipio", "uf": "$_id.uf",
                      "area_km2": {"$round": ["$area_km2", 1]},
                      "pct_area_municipio": {"$round": [{"$divide": [{"$multiply": [100, "$area_km2"]}, "$area_mun"]}, 2]}}},
        {"$sort": {"area_km2": -1}},
        {"$limit": 20},
    ]),
    "Q06": ("focos_mensal", [
        {"$match": {"satelite.referencia": True}},
        {"$group": {"_id": {"ano": "$ano", "bioma": "$bioma"}, "focos_referencia": {"$sum": "$n_focos"}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "bioma": "$_id.bioma", "focos_referencia": 1}},
        {"$sort": {"bioma": 1, "ano": 1}},
    ]),
    "Q07": ("agregados_bioma_mes", [
        {"$match": {"ano": ANOS, "bioma": {"$in": ["Amazônia", "Cerrado"]}}},
        {"$group": {"_id": {"bioma": "$bioma", "mes": "$mes", "nome_mes": "$nome_mes"},
                    "media": {"$avg": "$focos_referencia"}}},
        {"$project": {"_id": 0, "bioma": "$_id.bioma", "mes": "$_id.mes", "nome_mes": "$_id.nome_mes",
                      "media_focos": {"$round": ["$media", 1]}}},
        {"$sort": {"bioma": 1, "mes": 1}},
    ]),
    "Q08": ("agregados_uf_ano", [
        {"$match": {"ano": {"$in": [2024, 2025]}}},
        {"$group": {"_id": {"uf": "$uf", "uf_nome": "$uf_nome"},
                    "taxa_2024": {"$max": {"$cond": [{"$eq": ["$ano", 2024]}, "$focos_ref_por_100mil_hab", None]}},
                    "taxa_2025": {"$max": {"$cond": [{"$eq": ["$ano", 2025]}, "$focos_ref_por_100mil_hab", None]}}}},
        {"$project": {"_id": 0, "uf": "$_id.uf", "uf_nome": "$_id.uf_nome", "taxa_2024": 1, "taxa_2025": 1}},
        {"$sort": {"taxa_2024": -1}},
    ]),
    "Q09": ("agregados_municipio_ano", [
        {"$match": {"ano": ANOS}},
        {"$group": {"_id": "$regiao", "n": {"$sum": 1}, "sx": {"$sum": "$focos_referencia"},
                    "sy": {"$sum": "$area_deter_desmat_km2"},
                    "sxx": {"$sum": {"$multiply": ["$focos_referencia", "$focos_referencia"]}},
                    "syy": {"$sum": {"$multiply": ["$area_deter_desmat_km2", "$area_deter_desmat_km2"]}},
                    "sxy": {"$sum": {"$multiply": ["$focos_referencia", "$area_deter_desmat_km2"]}}}},
        {"$project": {"_id": 0, "regiao": "$_id", "municipios_ano": "$n", "correlacao": {"$round": [{"$divide": [
            {"$subtract": [{"$multiply": ["$n", "$sxy"]}, {"$multiply": ["$sx", "$sy"]}]},
            {"$sqrt": {"$multiply": [
                {"$subtract": [{"$multiply": ["$n", "$sxx"]}, {"$multiply": ["$sx", "$sx"]}]},
                {"$subtract": [{"$multiply": ["$n", "$syy"]}, {"$multiply": ["$sy", "$sy"]}]}]}}]}, 3]}}},
        {"$sort": {"correlacao": -1}},
    ]),
    "Q10": ("prodes_anual", [
        {"$group": {"_id": {"bioma": "$bioma", "ano": "$ano"}, "area": {"$sum": "$area_km2"}}},
        {"$project": {"_id": 0, "bioma": "$_id.bioma", "ano": "$_id.ano", "area_km2": {"$round": ["$area", 1]}}},
        {"$setWindowFields": {"partitionBy": "$bioma", "sortBy": {"ano": 1},
                              "output": {"anterior": {"$shift": {"output": "$area_km2", "by": -1}}}}},
        {"$project": {"bioma": 1, "ano": 1, "area_km2": 1, "variacao_pct": {"$cond": [
            {"$eq": ["$anterior", None]}, None,
            {"$round": [{"$divide": [{"$multiply": [100, {"$subtract": ["$area_km2", "$anterior"]}]}, "$anterior"]}, 1]}]}}},
        {"$sort": {"bioma": 1, "ano": 1}},
    ]),
}
COLUNAS = {  # ordem das colunas igual à do SQL
    "Q01": ["ano", "bioma", "area_km2", "poligonos"], "Q02": ["uf", "uf_nome", "area_km2", "pct_territorio_uf"],
    "Q03": ["ano", "mes", "bioma", "grupo", "alertas", "area_km2"],
    "Q04": ["produto", "bioma", "sk_faixa", "faixa", "poligonos", "area_km2"],
    "Q05": ["municipio", "uf", "area_km2", "pct_area_municipio"], "Q06": ["ano", "bioma", "focos_referencia"],
    "Q07": ["bioma", "mes", "nome_mes", "media_focos"], "Q08": ["uf", "uf_nome", "taxa_2024", "taxa_2025"],
    "Q09": ["regiao", "municipios_ano", "correlacao"], "Q10": ["bioma", "ano", "area_km2", "variacao_pct"],
}


def banco():
    from pymongo import MongoClient
    from src.testar_conexoes import carregar_env
    carregar_env()
    cli = MongoClient(os.environ.get("MONGODB_LEITOR_URI") or os.environ["MONGODB_URI"],
                      serverSelectionTimeoutMS=20000)
    return cli, cli[os.environ.get("MONGODB_DB", "dw_desmatamento")]


def executar(db, q: str) -> pd.DataFrame:
    colecao, pipeline = PIPELINES[q]
    return pd.DataFrame(list(db[colecao].aggregate(pipeline, allowDiskUse=True)), columns=COLUNAS[q])


def resumo_plano(db, q: str) -> dict:
    colecao, pipeline = PIPELINES[q]
    exp = db.command("explain", {"aggregate": colecao, "pipeline": pipeline, "cursor": {}},
                     verbosity="executionStats")
    texto = json.dumps(exp, default=str)
    return {"consulta": q, "colecao": colecao, "usa_indice": "IXSCAN" in texto, "varre_colecao": "COLLSCAN" in texto,
            "indices": sorted(set(p.split('"')[0] for p in texto.split('"indexName": "')[1:]))}


def main() -> None:
    cli, db = banco()
    saida = RAIZ / "reports/consultas_mongodb"
    saida.mkdir(parents=True, exist_ok=True)
    tempos = []
    for q in PIPELINES:
        t = time.perf_counter()
        df = executar(db, q)
        seg = round(time.perf_counter() - t, 3)
        df.to_csv(saida / f"{q.lower()}.csv", index=False)
        tempos.append({"consulta": q, "colecao": PIPELINES[q][0], "linhas": len(df), "segundos": seg})
        print(f"{q} {len(df):>5} linhas {seg:>6.2f} s", flush=True)
    pd.DataFrame(tempos).to_csv(saida / "tempos.csv", index=False)
    planos = pd.DataFrame([resumo_plano(db, q) for q in ["Q03", "Q05", "Q06"]])
    planos.to_csv(saida / "explain_resumo.csv", index=False)
    print(planos.to_string(index=False))
    cli.close()


if __name__ == "__main__":
    main()
