"""Parte 1 revisada: EDA, limpeza e base tratada em pandas, sobre os arquivos locais da Bronze.

Recorte: focos de calor de ANOS_REFERENCIA_FOCOS (todos os biomas) + PRODES e DETER 2016–2025 completos + IBGE.
Saídas:
    reports/log_limpeza.csv           regra · tabela · problema · decisão · justificativa · linhas afetadas
    reports/contagens_referencia.csv  linhas e somas por tabela e ano (a Silver Spark deve bater)
    reports/eda/*.csv                 ausentes, resumo numérico e frequências
    data/silver/pandas/*.parquet      base tratada

    python src/parte1_pandas.py
"""
from __future__ import annotations

import glob
import json
import sys
import time
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src import regras as R  # noqa: E402

RAIZ = Path(__file__).resolve().parent.parent
BRONZE = RAIZ / "data/bronze"
SAIDA = RAIZ / "data/silver/pandas"
REPORTS = RAIZ / "reports"
TABELA_ACENTOS = str.maketrans(R.ACENTOS, R.SEM_ACENTO)
afetadas: dict[str, int | str] = {}


def norm(s: pd.Series) -> pd.Series:
    """Mesma normalização de spark/jobs/silver.py: maiúsculas, sem acento, só [A-Z0-9] e espaços simples."""
    s = s.astype("string").str.upper().str.translate(TABELA_ACENTOS)
    return s.str.replace(r"[^A-Z0-9]", " ", regex=True).str.replace(r" +", " ", regex=True).str.strip()


# ---------------------------------------------------------------- IBGE
def ibge() -> tuple[pd.DataFrame, pd.DataFrame]:
    dados = json.load(open(BRONZE / "ibge_municipios/ano=2026/municipios.json", encoding="utf-8"))
    mun = pd.DataFrame([{
        "cod_municipio": x["id"], "municipio": x["nome"],
        "uf": x["regiao-imediata"]["regiao-intermediaria"]["UF"]["sigla"],
        "uf_nome": x["regiao-imediata"]["regiao-intermediaria"]["UF"]["nome"],
        "regiao": x["regiao-imediata"]["regiao-intermediaria"]["UF"]["regiao"]["nome"],
    } for x in dados])
    censo = pd.DataFrame(json.load(open(BRONZE / "ibge_censo/ano=2022/censo_2022.json", encoding="utf-8"))[1:])
    censo["V"] = pd.to_numeric(censo["V"], errors="coerce")
    piv = censo.pivot_table(index="D1C", columns="D2N", values="V", aggfunc="first")
    piv.index = piv.index.astype(int)
    mun["area_km2"] = mun.cod_municipio.map(piv["Área da unidade territorial"])
    pops = []
    for f in sorted(glob.glob(str(BRONZE / "ibge_populacao/ano=*/populacao_estimada_????.json"))):
        d = pd.DataFrame(json.load(open(f, encoding="utf-8"))[1:])
        pops.append(pd.DataFrame({"cod_municipio": d.D1C.astype(int), "ano": d.D3C.astype(int),
                                  "populacao": pd.to_numeric(d.V, errors="coerce")}))
    pop = pd.concat(pops)
    p22 = pd.DataFrame({"cod_municipio": piv.index, "ano": 2022, "populacao": piv["População residente"].values})
    pop = pd.concat([pop, p22])
    # I01: 2023 = média de 2022 (Censo) e 2024 (estimativa)
    w = pop[pop.ano.isin([2022, 2024])].pivot(index="cod_municipio", columns="ano", values="populacao")
    p23 = pd.DataFrame({"cod_municipio": w.index, "ano": 2023, "populacao": ((w[2022] + w[2024]) / 2).round().values})
    pop = pd.concat([pop, p23]).dropna().astype({"populacao": "int64"}).sort_values(["ano", "cod_municipio"])
    afetadas["I01"] = int(len(p22) + len(p23))
    return mun, pop.reset_index(drop=True)


def chave_municipio(mun: pd.DataFrame) -> pd.Series:
    k = norm(mun.municipio) + "|" + mun.uf
    return pd.Series(mun.cod_municipio.values, index=k.values)


# ---------------------------------------------------------------- Focos
def focos(mun: pd.DataFrame) -> pd.DataFrame:
    partes = []
    for ano in R.ANOS_REFERENCIA_FOCOS:
        z = zipfile.ZipFile(glob.glob(str(BRONZE / f"focos_calor/ano={ano}/*.zip"))[0])
        # R01: skipinitialspace + conversão numérica tolerante a espaços finais
        partes.append(pd.read_csv(z.open(z.namelist()[0]), skipinitialspace=True, low_memory=False))
    df = pd.concat(partes, ignore_index=True)
    eda(df, "focos_bruto")
    afetadas["R01"] = "todas (formato do arquivo)"
    # R02
    n = 0
    for c in R.COLUNAS_SENTINELA:
        m = df[c] == R.SENTINELA
        n += int(m.sum())
        df.loc[m, c] = np.nan
    afetadas["R02"] = n
    # R03
    m1 = ~df.risco_fogo.between(0, 1) & df.risco_fogo.notna()
    m2 = df.numero_dias_sem_chuva < 0
    m3 = df.precipitacao < 0
    m4 = df.frp < 0
    afetadas["R03"] = int(m1.sum() + m2.sum() + m3.sum() + m4.sum())
    df.loc[m1, "risco_fogo"] = np.nan
    df.loc[m2, "numero_dias_sem_chuva"] = np.nan
    df.loc[m3, "precipitacao"] = np.nan
    df.loc[m4, "frp"] = np.nan
    # R04
    ok = df.latitude.between(R.LAT_MIN, R.LAT_MAX) & df.longitude.between(R.LON_MIN, R.LON_MAX)
    afetadas["R04"] = int((~ok).sum())
    df = df[ok]
    # R05
    df = df.assign(data_hora=pd.to_datetime(df.data_pas, format="%Y-%m-%d %H:%M:%S", errors="coerce"))
    afetadas["R05"] = int(df.data_hora.isna().sum())
    df = df[df.data_hora.notna()]
    # R06
    antes = len(df)
    df = df.drop_duplicates(R.CHAVE_FOCO)
    afetadas["R06"] = antes - len(df)
    # R07
    afetadas["R07"] = int(df.bioma.isna().sum())
    df["bioma"] = df.bioma.fillna("Não informado")
    # R08
    ufs = dict(zip(norm(mun.uf_nome), mun.uf))
    df["uf"] = norm(df.estado).map(ufs)
    k = norm(df.municipio) + "|" + df.uf
    k = k.replace(R.DE_PARA_MUNICIPIOS)
    df["cod_municipio"] = k.map(chave_municipio(mun)).astype("Int64")
    afetadas["R08"] = int(df.cod_municipio.isna().sum())
    # R09, R10
    df["satelite_referencia"] = df.satelite == R.SATELITE_REFERENCIA
    df["area_industrial"] = df.id_area_industrial > 0
    afetadas["R09"] = int((~df.satelite_referencia).sum())
    afetadas["R10"] = int(df.area_industrial.sum())
    df["ano"] = df.data_hora.dt.year
    df["mes"] = df.data_hora.dt.month
    return df[["data_hora", "ano", "mes", "latitude", "longitude", "satelite", "satelite_referencia", "uf",
               "cod_municipio", "bioma", "numero_dias_sem_chuva", "precipitacao", "risco_fogo", "frp",
               "area_industrial"]].reset_index(drop=True)


# ---------------------------------------------------------------- PRODES
def ler_wfs(tema: str, colunas: list[str]) -> pd.DataFrame:
    fs = sorted(glob.glob(str(BRONZE / f"{tema}/ano=*/*.csv")))
    return pd.concat([pd.read_csv(f, usecols=lambda c: c in colunas, low_memory=False) for f in fs],
                     ignore_index=True)


def prodes(mun: pd.DataFrame) -> pd.DataFrame:
    cols = ["uuid", "state", "main_class", "year", "area_km", "image_date", "satellite"]
    a = ler_wfs("prodes_amazonia", cols).assign(bioma="Amazônia")
    c = ler_wfs("prodes_cerrado", cols).assign(bioma="Cerrado")
    df = pd.concat([a, c], ignore_index=True)
    eda(df, "prodes_bruto")
    # P01
    df["main_class"] = df.main_class.str.lower()
    afetadas["P01"] = int((df.main_class != "desmatamento").sum())
    df = df[df.main_class == "desmatamento"]
    # P02
    ufs = dict(zip(norm(mun.uf_nome), mun.uf)) | {u: u for u in mun.uf.unique()}
    df = df.assign(uf=norm(df.state).map(ufs))
    afetadas["P02"] = int((df.state != df.uf).sum())
    # P03
    ok = df.area_km > 0
    afetadas["P03"] = int((~ok).sum())
    df = df[ok]
    # P04
    antes = len(df)
    df = df.drop_duplicates("uuid")
    afetadas["P04"] = antes - len(df)
    afetadas["P05"] = len(df)
    df = df.rename(columns={"year": "ano", "image_date": "data_imagem"})
    df["data_imagem"] = pd.to_datetime(df.data_imagem, errors="coerce")
    df["satelite"] = df.satellite.str.upper()
    return df[["uuid", "ano", "bioma", "uf", "area_km", "data_imagem", "satelite"]].reset_index(drop=True)


# ---------------------------------------------------------------- DETER
def deter(mun: pd.DataFrame) -> pd.DataFrame:
    a = ler_wfs("deter_amazonia", ["FID", "classname", "view_date", "areamunkm", "municipality", "mun_geocod",
                                   "uf"]).assign(bioma="Amazônia")
    c = ler_wfs("deter_cerrado", ["FID", "classname", "view_date", "areamunkm", "municipality", "uf"]).assign(
        bioma="Cerrado")
    df = pd.concat([a, c], ignore_index=True)
    eda(df, "deter_bruto")
    # D01
    antes = len(df)
    df = df.drop_duplicates(R.CHAVE_DETER)
    afetadas["D01"] = antes - len(df)
    # D02
    ok = df.areamunkm > 0
    afetadas["D02"] = int((~ok).sum())
    df = df[ok].copy()
    # D03
    k = (norm(df.municipality) + "|" + df.uf).replace(R.DE_PARA_MUNICIPIOS)
    por_nome = k.map(chave_municipio(mun)).astype("Int64")
    sem = df.mun_geocod.isna()
    afetadas["D03"] = int(sem.sum())
    df["cod_municipio"] = df.mun_geocod.astype("Int64").where(~sem, por_nome)
    # D04
    df["grupo"] = df.classname.map(R.GRUPO_DETER).fillna("outros")
    afetadas["D04"] = len(df)
    afetadas["D05"] = len(df)
    df["data"] = pd.to_datetime(df.view_date, errors="coerce")
    df["ano"] = df.data.dt.year
    df["mes"] = df.data.dt.month
    df = df.rename(columns={"FID": "id_alerta", "classname": "classe", "areamunkm": "area_km"})
    return df[["id_alerta", "data", "ano", "mes", "bioma", "uf", "cod_municipio", "classe", "grupo",
               "area_km"]].reset_index(drop=True)


# ---------------------------------------------------------------- EDA e saídas
def eda(df: pd.DataFrame, nome: str) -> None:
    pasta = REPORTS / "eda"
    pasta.mkdir(parents=True, exist_ok=True)
    resumo = pd.DataFrame({"tipo": df.dtypes.astype(str), "ausentes": df.isna().sum(),
                           "ausentes_pct": (df.isna().mean() * 100).round(2), "distintos": df.nunique()})
    resumo["memoria_mb"] = (df.memory_usage(deep=True, index=False) / 2**20).round(1)
    resumo.to_csv(pasta / f"{nome}_colunas.csv", index_label="coluna")
    df.describe().T.round(3).to_csv(pasta / f"{nome}_numericas.csv", index_label="coluna")


def contagens(tabelas: dict[str, pd.DataFrame]) -> pd.DataFrame:
    linhas = []
    for nome, df in tabelas.items():
        g = df.groupby("ano")
        r = g.size().rename("linhas").to_frame()
        if "area_km" in df:
            r["soma_area_km"] = g.area_km.sum().round(4)
        if "cod_municipio" in df:
            r["sem_municipio"] = g.cod_municipio.apply(lambda s: int(s.isna().sum()))
        if "satelite_referencia" in df:
            r["focos_referencia"] = g.satelite_referencia.sum()
        linhas.append(r.reset_index().assign(tabela=nome))
    return pd.concat(linhas)[["tabela", "ano", "linhas", "soma_area_km", "sem_municipio", "focos_referencia"]]


def main() -> None:
    t0 = time.perf_counter()
    SAIDA.mkdir(parents=True, exist_ok=True)
    mun, pop = ibge()
    tabs = {"focos": focos(mun), "prodes": prodes(mun), "deter": deter(mun)}
    for nome, df in tabs.items():
        df.to_parquet(SAIDA / f"{nome}.parquet", index=False)
        eda(df, f"{nome}_tratado")
    mun.to_parquet(SAIDA / "municipios.parquet", index=False)
    pop.to_parquet(SAIDA / "populacao.parquet", index=False)
    contagens(tabs).to_csv(REPORTS / "contagens_referencia.csv", index=False)
    log = pd.DataFrame([{"regra": k, "tabela": v[0], "problema": v[1], "decisao": v[2], "justificativa": v[3],
                         "linhas_afetadas_pandas": afetadas.get(k, "")} for k, v in R.REGRAS.items()])
    log["recorte_pandas"] = np.where(log.tabela == "focos", f"focos {R.ANOS_REFERENCIA_FOCOS}",
                                     "completo 2016–2025")
    log.to_csv(REPORTS / "log_limpeza.csv", index=False)
    print(log[["regra", "linhas_afetadas_pandas"]].to_string(index=False))
    print({k: len(v) for k, v in tabs.items()}, f"{time.perf_counter() - t0:.0f}s")


if __name__ == "__main__":
    main()
