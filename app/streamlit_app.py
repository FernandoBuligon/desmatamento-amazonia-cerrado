"""Painel: desmatamento e fogo na Amazônia e no Cerrado (2016–2025).

    streamlit run app/streamlit_app.py

Lê o DW em nuvem (Supabase ou MongoDB Atlas, à escolha) com usuários somente leitura. Credenciais em
.streamlit/secrets.toml (SUPABASE_LEITOR_URL, MONGODB_LEITOR_URI, MONGODB_DB) — fora do Git.
Todos os filtros (período, UF, bioma) são aplicados dentro do banco (WHERE / $match), não no pandas.
"""
from __future__ import annotations

import time
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

RAIZ = Path(__file__).resolve().parents[1]
AZUL, LARANJA, AQUA = "#257de0", "#f47230", "#00b894"
COR_BIOMA = {"Amazônia": AZUL, "Cerrado": LARANJA}
SEQ = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
UFS = ["AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA", "PB", "PE", "PI", "PR",
       "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO"]
TILES = {"RR": (1, 0), "AP": (3, 0), "AM": (1, 1), "PA": (2, 1), "MA": (3, 1), "CE": (4, 1), "RN": (5, 1),
         "AC": (0, 2), "RO": (1, 2), "MT": (2, 2), "TO": (3, 2), "PI": (4, 2), "PB": (5, 2), "MS": (1, 3),
         "GO": (2, 3), "DF": (3, 3), "BA": (4, 3), "PE": (5, 3), "PR": (1, 4), "SP": (2, 4), "MG": (3, 4),
         "ES": (4, 4), "AL": (5, 4), "SC": (1, 5), "RJ": (3, 5), "SE": (5, 5), "RS": (1, 6)}
FONTE = "Fonte: INPE (PRODES, DETER, BDQueimadas) e IBGE; DW do projeto (recorte 2016–2025)."

st.set_page_config(page_title="Desmatamento e fogo — Amazônia e Cerrado", layout="wide")


# ---------------------------------------------------------------- conexões (cache_resource)
@st.cache_resource
def conexao_pg():
    import psycopg
    return psycopg.connect(st.secrets["SUPABASE_LEITOR_URL"], autocommit=True)


@st.cache_resource
def conexao_mongo():
    from pymongo import MongoClient
    uri = st.secrets.get("MONGODB_LEITOR_URI") or st.secrets["MONGODB_URI"]
    return MongoClient(uri, serverSelectionTimeoutMS=15000)[st.secrets.get("MONGODB_DB", "dw_desmatamento")]


def sql(texto: str, params: dict) -> pd.DataFrame:
    con = conexao_pg()
    try:
        cur = con.execute(texto, params)
    except Exception:  # conexão caída (pausa do Supabase, rede): reconecta uma vez
        conexao_pg.clear()
        cur = conexao_pg().execute(texto, params)
    return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


def mongo(colecao: str, pipeline: list[dict]) -> pd.DataFrame:
    return pd.DataFrame(list(conexao_mongo()[colecao].aggregate(pipeline)))


# ---------------------------------------------------------------- consultas (cache_data com ttl)
FILTRO_SQL = """t.ano BETWEEN %(ini)s AND %(fim)s AND m.uf = ANY(%(ufs)s) AND b.bioma = ANY(%(biomas)s)"""


def filtro_mongo(f: dict, uf_campo="municipio.uf") -> dict:
    return {"ano": {"$gte": f["ini"], "$lte": f["fim"]}, uf_campo: {"$in": f["ufs"]}, "bioma": {"$in": f["biomas"]}}


@st.cache_data(ttl=600, show_spinner=False)
def focos_ano(fonte: str, f: dict) -> pd.DataFrame:
    if fonte == "Supabase":
        return sql(f"""SELECT t.ano, b.bioma, SUM(x.n_focos)::int AS focos FROM dw.fato_focos x
            JOIN dw.dim_tempo t USING (sk_tempo) JOIN dw.dim_municipio m USING (sk_municipio)
            JOIN dw.dim_bioma b USING (sk_bioma) JOIN dw.dim_satelite s USING (sk_satelite)
            WHERE s.referencia AND {FILTRO_SQL} GROUP BY t.ano, b.bioma ORDER BY t.ano""", f)
    d = mongo("focos_mensal", [{"$match": {**filtro_mongo(f), "referencia": True}},
                               {"$group": {"_id": {"ano": "$ano", "bioma": "$bioma"}, "focos": {"$sum": "$n_focos"}}},
                               {"$project": {"_id": 0, "ano": "$_id.ano", "bioma": "$_id.bioma", "focos": 1}}])
    return d.sort_values("ano") if len(d) else pd.DataFrame(columns=["ano", "bioma", "focos"])


@st.cache_data(ttl=600, show_spinner=False)
def deter_mes(fonte: str, f: dict) -> pd.DataFrame:
    if fonte == "Supabase":
        return sql(f"""SELECT t.ano, t.mes, b.bioma, SUM(x.area_km2)::float AS area_km2,
                SUM(x.n_alertas)::int AS alertas
            FROM dw.fato_deter x JOIN dw.dim_tempo t USING (sk_tempo) JOIN dw.dim_municipio m USING (sk_municipio)
            JOIN dw.dim_bioma b USING (sk_bioma) JOIN dw.dim_classe_deter c USING (sk_classe)
            WHERE c.grupo = 'desmatamento' AND {FILTRO_SQL} GROUP BY t.ano, t.mes, b.bioma""", f)
    d = mongo("deter_mensal", [{"$match": {**filtro_mongo(f), "grupo": "desmatamento"}},
                               {"$group": {"_id": {"ano": "$ano", "mes": "$mes", "bioma": "$bioma"},
                                           "area_km2": {"$sum": "$area_km2"}, "alertas": {"$sum": "$n_alertas"}}},
                               {"$project": {"_id": 0, "ano": "$_id.ano", "mes": "$_id.mes", "bioma": "$_id.bioma",
                                             "area_km2": 1, "alertas": 1}}])
    return d if len(d) else pd.DataFrame(columns=["ano", "mes", "bioma", "area_km2", "alertas"])


@st.cache_data(ttl=600, show_spinner=False)
def prodes_ano(fonte: str, f: dict) -> pd.DataFrame:
    if fonte == "Supabase":
        return sql("""SELECT p.ano, b.bioma, SUM(p.area_km2)::float AS area_km2 FROM dw.fato_prodes p
            JOIN dw.dim_uf u USING (sk_uf) JOIN dw.dim_bioma b USING (sk_bioma)
            WHERE p.ano BETWEEN %(ini)s AND %(fim)s AND u.uf = ANY(%(ufs)s) AND b.bioma = ANY(%(biomas)s)
            GROUP BY p.ano, b.bioma ORDER BY p.ano""", f)
    d = mongo("prodes_anual", [{"$match": filtro_mongo(f, "uf.sigla")},
                               {"$group": {"_id": {"ano": "$ano", "bioma": "$bioma"}, "area_km2": {"$sum": "$area_km2"}}},
                               {"$project": {"_id": 0, "ano": "$_id.ano", "bioma": "$_id.bioma", "area_km2": 1}}])
    return d.sort_values("ano") if len(d) else pd.DataFrame(columns=["ano", "bioma", "area_km2"])


@st.cache_data(ttl=600, show_spinner=False)
def focos_uf(fonte: str, f: dict) -> pd.DataFrame:
    """Focos de referência por UF no período (para o mapa), com a população média do período (agg_uf_ano)."""
    if fonte == "Supabase":
        return sql(f"""WITH x AS (SELECT m.uf, SUM(x.n_focos) AS focos FROM dw.fato_focos x
                JOIN dw.dim_tempo t USING (sk_tempo) JOIN dw.dim_municipio m USING (sk_municipio)
                JOIN dw.dim_bioma b USING (sk_bioma) JOIN dw.dim_satelite s USING (sk_satelite)
                WHERE s.referencia AND {FILTRO_SQL} GROUP BY m.uf),
              p AS (SELECT uf, AVG(populacao) AS pop FROM dw.agg_uf_ano
                    WHERE ano BETWEEN %(ini)s AND %(fim)s GROUP BY uf)
            SELECT x.uf, x.focos::int AS focos,
                   (x.focos * 100000.0 / p.pop / (%(fim)s - %(ini)s + 1))::float AS taxa
            FROM x JOIN p USING (uf)""", f)
    d = mongo("focos_mensal", [{"$match": {**filtro_mongo(f), "referencia": True}},
                               {"$group": {"_id": "$municipio.uf", "focos": {"$sum": "$n_focos"}}},
                               {"$project": {"_id": 0, "uf": "$_id", "focos": 1}}])
    p = mongo("agregados_uf_ano", [{"$match": {"ano": {"$gte": f["ini"], "$lte": f["fim"]}}},
                                   {"$group": {"_id": "$uf", "pop": {"$avg": "$populacao"}}},
                                   {"$project": {"_id": 0, "uf": "$_id", "pop": 1}}])
    if not len(d):
        return pd.DataFrame(columns=["uf", "focos", "taxa"])
    d = d.merge(p, on="uf")
    d["taxa"] = d.focos * 100000.0 / d["pop"] / (f["fim"] - f["ini"] + 1)
    return d[["uf", "focos", "taxa"]]


@st.cache_data(ttl=600, show_spinner=False)
def top_municipios(fonte: str, f: dict) -> pd.DataFrame:
    if fonte == "Supabase":
        return sql(f"""SELECT m.municipio, m.uf, SUM(x.area_km2)::float AS area_km2,
                (100 * SUM(x.area_km2) / MAX(m.area_km2))::float AS pct_municipio
            FROM dw.fato_deter x JOIN dw.dim_tempo t USING (sk_tempo) JOIN dw.dim_municipio m USING (sk_municipio)
            JOIN dw.dim_bioma b USING (sk_bioma) JOIN dw.dim_classe_deter c USING (sk_classe)
            WHERE c.grupo = 'desmatamento' AND m.sk_municipio > 0 AND {FILTRO_SQL}
            GROUP BY m.municipio, m.uf ORDER BY area_km2 DESC LIMIT 15""", f)
    d = mongo("deter_mensal", [
        {"$match": {**filtro_mongo(f), "grupo": "desmatamento", "municipio.cod": {"$gt": 0}}},
        {"$group": {"_id": {"m": "$municipio.nome", "uf": "$municipio.uf"}, "area_km2": {"$sum": "$area_km2"},
                    "area_mun": {"$max": "$municipio.area_km2"}}},
        {"$sort": {"area_km2": -1}}, {"$limit": 15},
        {"$project": {"_id": 0, "municipio": "$_id.m", "uf": "$_id.uf", "area_km2": 1,
                      "pct_municipio": {"$divide": [{"$multiply": [100, "$area_km2"]}, "$area_mun"]}}}])
    return d if len(d) else pd.DataFrame(columns=["municipio", "uf", "area_km2", "pct_municipio"])


def medir(func, *args):
    t = time.perf_counter()
    r = func(*args)
    return r, time.perf_counter() - t


def fmt(x: float, casas: int = 0) -> str:
    return f"{x:,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def layout(fig: go.Figure, titulo: str, sub: str, y: str) -> go.Figure:
    fig.update_layout(title=dict(text=f"<b>{titulo}</b><br><span style='font-size:12px;color:#666'>{sub}</span>"),
                      template="simple_white", hovermode="x unified", margin=dict(t=80, b=40),
                      yaxis=dict(title=y, gridcolor="#e6e6e6", showgrid=True, separatethousands=True),
                      legend=dict(orientation="h", y=1.02, x=1, xanchor="right"), separators=",.")
    return fig


# ---------------------------------------------------------------- barra lateral: fonte e filtros
st.sidebar.title("Desmatamento e fogo")
pagina = st.sidebar.radio("Página", ["Visão geral", "Análises", "Desempenho"])
fonte = st.sidebar.radio("Fonte dos dados", ["Supabase", "MongoDB"], horizontal=True,
                         help="Os dois bancos têm o mesmo recorte; os números devem ser iguais.")
ini, fim = st.sidebar.slider("Período", 2016, 2025, (2016, 2025))
biomas = st.sidebar.multiselect("Bioma", ["Amazônia", "Cerrado"], default=["Amazônia", "Cerrado"])
ufs = st.sidebar.multiselect("UF (vazio = todas)", UFS, default=[])
f = {"ini": ini, "fim": fim, "ufs": ufs or UFS, "biomas": biomas or ["Amazônia", "Cerrado"]}
st.sidebar.caption("Filtros aplicados no banco (WHERE no PostgreSQL, $match no MongoDB). "
                   "Resultados em cache por 10 min.")
tempos: dict[str, float] = {}

# ---------------------------------------------------------------- páginas
if pagina == "Visão geral":
    st.title("Desmatamento e fogo na Amazônia e no Cerrado")
    st.caption(f"{ini}–{fim} · {', '.join(f['biomas'])} · {'todas as UFs' if not ufs else ', '.join(ufs)} · "
               f"fonte: **{fonte}**")
    fa, tempos["focos por ano"] = medir(focos_ano, fonte, f)
    dm, tempos["DETER por mês"] = medir(deter_mes, fonte, f)
    pa, tempos["PRODES por ano"] = medir(prodes_ano, fonte, f)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Área desmatada (PRODES)", f"{fmt(pa.area_km2.sum())} km²")
    c2.metric("Alertas de desmatamento (DETER)", f"{fmt(dm.area_km2.sum())} km²",
              help=f"{fmt(dm.alertas.sum())} registros de alerta")
    c3.metric("Focos de calor (satélite de referência)", fmt(fa.focos.sum()))
    ult = pa[pa.ano == fim].area_km2.sum()
    ant = pa[pa.ano == fim - 1].area_km2.sum()
    c4.metric(f"PRODES {fim} × {fim - 1}", f"{fmt(ult)} km²",
              delta=f"{fmt(100 * (ult - ant) / ant, 1)}%" if ant else None, delta_color="inverse")
    e, d = st.columns(2)
    fig = go.Figure()
    for b, g in pa.groupby("bioma"):
        fig.add_trace(go.Scatter(x=g.ano, y=g.area_km2, name=b, mode="lines+markers",
                                 line=dict(color=COR_BIOMA.get(b, AQUA), width=2), marker=dict(size=8),
                                 hovertemplate="%{y:,.0f} km²"))
    e.plotly_chart(layout(fig, "Área desmatada por ano", "PRODES, ano agosto–julho", "km²"), width="stretch")
    fig = go.Figure()
    for b, g in fa.groupby("bioma"):
        fig.add_trace(go.Scatter(x=g.ano, y=g.focos, name=b, mode="lines+markers",
                                 line=dict(color=COR_BIOMA.get(b, AQUA), width=2), marker=dict(size=8),
                                 hovertemplate="%{y:,.0f} focos"))
    d.plotly_chart(layout(fig, "Focos de calor por ano", "satélite de referência AQUA_M-T", "focos"),
                   width="stretch")
    dm = dm.assign(data=pd.to_datetime(dict(year=dm.ano, month=dm.mes, day=1))).sort_values("data")
    fig = go.Figure()
    for b, g in dm.groupby("bioma"):
        fig.add_trace(go.Scatter(x=g.data, y=g.area_km2, name=b, mode="lines",
                                 line=dict(color=COR_BIOMA.get(b, AQUA), width=2), hovertemplate="%{y:,.1f} km²"))
    st.plotly_chart(layout(fig, "Alertas de desmatamento por mês", "DETER, grupo desmatamento", "km²"),
                    width="stretch")

elif pagina == "Análises":
    st.title("Onde acontece")
    st.caption(f"{ini}–{fim} · {', '.join(f['biomas'])} · fonte: **{fonte}**")
    fu, tempos["focos por UF"] = medir(focos_uf, fonte, f)
    tm, tempos["top municípios"] = medir(top_municipios, fonte, f)
    e, d = st.columns([1, 1.2])
    v = fu.set_index("uf").taxa
    limites = [10, 25, 50, 100, 200, 400]
    rot = ["< 10", "10–25", "25–50", "50–100", "100–200", "200–400", "≥ 400"]
    fig = go.Figure()
    for uf, (c, r) in TILES.items():
        x = v.get(uf)
        k = None if x is None or pd.isna(x) else sum(x >= lim for lim in limites)
        fig.add_shape(type="rect", x0=c, x1=c + 0.94, y0=-r, y1=-r + 0.94, line=dict(color="white", width=2), opacity=1, layer="below",
                      fillcolor="#efefef" if k is None else SEQ[k])
        tinta = "white" if k is not None and k >= 3 else "#191919"
        fig.add_annotation(x=c + 0.47, y=-r + 0.47, showarrow=False, font=dict(color=tinta, size=12),
                           text=f"<b>{uf}</b><br>{'–' if k is None else fmt(x)}")
    fig.add_trace(go.Scatter(x=[c + 0.47 for c, _ in TILES.values()], y=[-r + 0.47 for _, r in TILES.values()],
                             mode="markers", marker=dict(size=40, opacity=0), hoverinfo="text",
                             text=[f"{uf}: {fmt(v.get(uf, 0), 1)} focos/100 mil hab./ano · "
                                   f"{fmt(fu.set_index('uf').focos.get(uf, 0))} focos" for uf in TILES]))
    fig.update_layout(template="simple_white", height=560, showlegend=False, margin=dict(t=100, l=0, r=0),
                      xaxis=dict(visible=False, range=[-0.2, 6.2]), yaxis=dict(visible=False, range=[-6.2, 1.1],
                                                                                scaleanchor="x"),
                      title=dict(text="<b>Focos por 100 mil habitantes por ano</b><br><span style='font-size:12px;"
                                      f"color:#666'>cartograma em grade por UF<br>faixas: {' · '.join(rot)}</span>"))
    e.plotly_chart(fig, width="stretch")
    tm = tm.iloc[::-1]
    fig = go.Figure(go.Bar(x=tm.area_km2, y=[f"{m} ({u})" for m, u in zip(tm.municipio, tm.uf)], orientation="h",
                           marker_color=AZUL, text=[f"{fmt(a)} km² · {fmt(p, 1)}%" for a, p in
                                                    zip(tm.area_km2, tm.pct_municipio)],
                           textposition="outside", hovertemplate="%{y}: %{x:,.0f} km²<extra></extra>"))
    fig.update_layout(template="simple_white", height=560, margin=dict(t=80, l=10),
                      xaxis=dict(title="km² (e % da área do município)", range=[0, tm.area_km2.max() * 1.35 if len(tm) else 1]),
                      title=dict(text="<b>Municípios com mais área de alertas de desmatamento</b><br>"
                                      "<span style='font-size:12px;color:#666'>DETER, grupo desmatamento, "
                                      "15 maiores no filtro</span>"), separators=",.")
    d.plotly_chart(fig, width="stretch")
    with st.expander("Tabela"):
        st.dataframe(fu.sort_values("taxa", ascending=False), width="stretch", hide_index=True)

else:
    st.title("Desempenho")
    st.caption("Resultados dos testes (benchmarks/resultados.csv): mediana de 5 execuções após aquecimento.")
    r = pd.read_csv(RAIZ / "benchmarks/resultados.csv")
    r = r[r.repeticao > 0]
    med = (r.groupby(["experimento", "variante", "parametro"]).segundos.agg(["median", "std", "count"])
           .round(3).reset_index().rename(columns={"median": "mediana_s", "std": "desvio_s", "count": "n"}))
    exp = st.selectbox("Experimento", sorted(med.experimento.unique()))
    st.dataframe(med[med.experimento == exp], width="stretch", hide_index=True)
    figs = {"E1": "d1_e1_pandas_spark", "E3": "d2_e3_formatos", "E5": "d3_e5_e6_joins_camadas",
            "E6": "d3_e5_e6_joins_camadas", "E9": "d4_e9_motores"}
    png = RAIZ / f"reports/figuras/{figs.get(exp, '')}.png"
    if png.exists():
        st.image(str(png), width="stretch")
    det = RAIZ / "benchmarks/resultados_nuvem_detalhe.csv"
    if exp == "E9" and det.exists():
        d = pd.read_csv(det)
        d = d[(d.experimento == "E9") & (d.repeticao > 0)].groupby("motor")[["total_s", "servidor_s", "rede_rtt_s"]]
        st.subheader("Rede × servidor (mediana por consulta)")
        st.dataframe(d.median().round(3), width="stretch")

# ---------------------------------------------------------------- rodapé: tempo de resposta e fonte
if tempos:
    st.divider()
    st.caption(f"**Fonte:** {fonte} · **tempo de resposta:** "
               + " · ".join(f"{k} {fmt(v * 1000)} ms" for k, v in tempos.items())
               + " (≈ 0 ms = resultado em cache)")
st.caption(FONTE)
