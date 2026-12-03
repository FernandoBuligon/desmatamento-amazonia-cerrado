"""Figuras do relatório e do painel, a partir dos resultados das consultas (Gold) e dos testes de desempenho.

    python src/figuras.py               # todas
    python src/figuras.py analiticas    # só as 6 da Gold
    python src/figuras.py desempenho    # só as 5 de desempenho (precisa de benchmarks/resultados.csv)

Saídas em reports/figuras/ (PNG 150 dpi; a figura interativa também em HTML).
Paleta validada (scripts do skill de visualização, modo claro, todos os pares): Amazônia = azul, Cerrado = laranja,
3ª série = verde-água. Laranja e verde-água ficam abaixo de 3:1 sobre o branco, por isso toda série tem rótulo direto.
"""
from __future__ import annotations

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

RAIZ = Path(__file__).resolve().parent.parent
Q = RAIZ / "reports/consultas_gold"
FIG = RAIZ / "reports/figuras"
AZUL, LARANJA, AQUA = "#257de0", "#f47230", "#00b894"
TEXTO, TEXTO2, GRADE = "#191919", "#666666", "#e6e6e6"
COR_BIOMA = {"Amazônia": AZUL, "Cerrado": LARANJA}
SEQ = ["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
FONTE_INPE = "Fonte: INPE (PRODES, DETER, BDQueimadas) e IBGE; elaboração própria a partir da Gold do projeto."

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": GRADE, "axes.labelcolor": TEXTO2,
    "xtick.color": TEXTO2, "ytick.color": TEXTO2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRADE, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "figure.dpi": 150, "savefig.bbox": "tight", "lines.linewidth": 2,
})


def q(n: int) -> pd.DataFrame:
    return pd.read_csv(Q / f"q{n:02d}.csv")


def titulo(fig, ax, texto: str, sub: str, fonte: str = FONTE_INPE) -> None:
    ax.set_title(texto, loc="left", fontsize=12.5, color=TEXTO, fontweight="bold", pad=24)
    ax.text(0, 1.02, sub, transform=ax.transAxes, fontsize=9.5, color=TEXTO2)
    fig.text(0.01, -0.05, fonte, fontsize=7.5, color=TEXTO2)


def milhar(x, _=None) -> str:
    return f"{x:,.0f}".replace(",", ".")


def rotulo_final(ax, x, y, texto, cor) -> None:
    ax.plot([x], [y], "o", color=cor, ms=6, mec="white", mew=1.5, zorder=5)
    ax.annotate(texto, (x, y), xytext=(8, 0), textcoords="offset points", va="center", fontsize=9.5,
                color=TEXTO, fontweight="bold")


def salvar(fig, nome: str) -> None:
    FIG.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIG / f"{nome}.png")
    plt.close(fig)
    print("figura:", nome)


# ---------------------------------------------------------------- analíticas
def f1_prodes() -> None:
    d = q(1)
    fig, ax = plt.subplots(figsize=(8, 4.2))
    for b, g in d.groupby("bioma"):
        ax.plot(g.ano, g.area_km2, color=COR_BIOMA[b])
        rotulo_final(ax, g.ano.iloc[-1], g.area_km2.iloc[-1], f"{b}  {milhar(g.area_km2.iloc[-1])} km²", COR_BIOMA[b])
    amz = d[d.bioma == "Amazônia"].set_index("ano").area_km2
    ax.annotate(f"pico: {milhar(amz.max())} km² ({amz.idxmax()})", (amz.idxmax(), amz.max()), xytext=(-12, -4),
                textcoords="offset points", ha="right", va="top", fontsize=9, color=TEXTO2)
    ax.yaxis.set_major_formatter(milhar)
    ax.set_ylabel("área desmatada no ano (km²)")
    ax.set_xticks(range(2016, 2026))
    ax.set_xlim(2015.6, 2027.6)
    ax.set_ylim(0, None)
    titulo(fig, ax, "Desmatamento na Amazônia caiu 59% desde o pico de 2022",
           "Área anual mapeada pelo PRODES por bioma, 2016–2025 (ano PRODES: agosto a julho)")
    salvar(fig, "a1_prodes_area_anual")


TILES = {"RR": (1, 0), "AP": (3, 0), "AM": (1, 1), "PA": (2, 1), "MA": (3, 1), "CE": (4, 1), "RN": (5, 1),
         "AC": (0, 2), "RO": (1, 2), "MT": (2, 2), "TO": (3, 2), "PI": (4, 2), "PB": (5, 2), "MS": (1, 3),
         "GO": (2, 3), "DF": (3, 3), "BA": (4, 3), "PE": (5, 3), "PR": (1, 4), "SP": (2, 4), "MG": (3, 4),
         "ES": (4, 4), "AL": (5, 4), "SC": (1, 5), "RJ": (3, 5), "SE": (5, 5), "RS": (1, 6)}


def f2_mapa() -> None:
    d = q(8).set_index("uf")
    v = d.taxa_2024
    limites = [0, 10, 25, 50, 100, 200, 400, np.inf]
    rot = ["< 10", "10–25", "25–50", "50–100", "100–200", "200–400", "≥ 400"]
    fig, ax = plt.subplots(figsize=(6.2, 6.6))
    for uf, (c, r) in TILES.items():
        x = v.get(uf, np.nan)
        k = int(np.digitize(x, limites[1:-1])) if pd.notna(x) else None
        cor = SEQ[k] if k is not None else "#efefef"
        ax.add_patch(plt.Rectangle((c, -r), 0.94, 0.94, color=cor, ec="white", lw=2))
        tinta = "white" if k is not None and k >= 3 else TEXTO
        ax.text(c + 0.47, -r + 0.6, uf, ha="center", va="center", fontsize=10, fontweight="bold", color=tinta)
        ax.text(c + 0.47, -r + 0.3, "–" if pd.isna(x) else f"{x:,.0f}".replace(",", "."), ha="center",
                va="center", fontsize=8.5, color=tinta)
    ax.set_xlim(-0.2, 6.2)
    ax.set_ylim(-6.9, 1.1)
    ax.set_aspect("equal")
    ax.axis("off")
    for i, (cor, r) in enumerate(zip(SEQ, rot)):
        ax.add_patch(plt.Rectangle((2.2, -5.45 - i * 0.2), 0.25, 0.16, color=cor))
        ax.text(2.55, -5.45 - i * 0.2 + 0.08, r, fontsize=8, va="center", color=TEXTO2)
    ax.text(2.2, -5.2, "focos por 100 mil hab.", fontsize=8.5, color=TEXTO2)
    top = v.sort_values(ascending=False).head(2)
    titulo(fig, ax, f"{top.index[0]} e {top.index[1]} lideram os focos por habitante",
           "Focos de calor (satélite de referência) por 100 mil habitantes, 2024 — cartograma em grade por UF")
    salvar(fig, "a2_mapa_focos_por_habitante")


def f3_deter_mensal() -> None:
    d = q(3)
    d = d[d.grupo == "desmatamento"].assign(data=lambda x: pd.to_datetime(dict(year=x.ano, month=x.mes, day=1)))
    fig, ax = plt.subplots(figsize=(9, 4))
    for b, g in d.groupby("bioma"):
        g = g.set_index("data").area_km2.asfreq("MS", fill_value=0)
        ax.plot(g.index, g.values, color=COR_BIOMA[b], lw=1.6)
        ax.annotate(b, (g.index[-1], g.values[-1]), xytext=(6, 0), textcoords="offset points", fontsize=9.5,
                    color=TEXTO, fontweight="bold", va="center")
    ax.yaxis.set_major_formatter(milhar)
    ax.set_ylabel("área de alertas no mês (km²)")
    ax.set_ylim(0, None)
    titulo(fig, ax, "62% da área de alertas de desmatamento cai entre maio e setembro",
           "Área mensal dos alertas DETER do grupo desmatamento, por bioma, 2016–2025")
    salvar(fig, "a3_deter_mensal")


def f4_tamanhos() -> None:
    d = q(4)
    d["pct_area"] = 100 * d.area_km2 / d.groupby(["produto", "bioma"]).area_km2.transform("sum")
    faixas = d.drop_duplicates("sk_faixa").sort_values("sk_faixa").faixa.tolist()
    grupos = [("PRODES", "Amazônia"), ("PRODES", "Cerrado"), ("DETER", "Amazônia"), ("DETER", "Cerrado")]
    fig, axs = plt.subplots(1, 4, figsize=(11, 3.8), sharey=True)
    for ax, (p, b) in zip(axs, grupos):
        g = d[(d.produto == p) & (d.bioma == b)].set_index("faixa").reindex(faixas).pct_area.fillna(0)
        ax.barh(range(len(g)), g.values, color=COR_BIOMA[b], height=0.7)
        for i, val in enumerate(g.values):
            ax.text(val + 1, i, f"{val:.0f}%", va="center", fontsize=8.5, color=TEXTO)
        ax.set_title(f"{p} — {b}", fontsize=10, color=TEXTO, loc="left")
        ax.set_xlim(0, 75)
        ax.grid(axis="y", visible=False)
        ax.set_xlabel("% da área total")
    axs[0].set_yticks(range(len(faixas)), faixas)
    axs[0].invert_yaxis()
    fig.suptitle("O PRODES capta muito desmatamento pequeno; no DETER a área vem de polígonos maiores", x=0.01, ha="left",
                 fontsize=12.5, fontweight="bold", color=TEXTO, y=1.06)
    fig.text(0.01, 0.97, "Distribuição da área por faixa de tamanho do polígono, por produto e bioma, 2016–2025",
             fontsize=9.5, color=TEXTO2)
    fig.text(0.01, -0.04, FONTE_INPE, fontsize=7.5, color=TEXTO2)
    salvar(fig, "a4_tamanho_poligonos")


def f5_municipios() -> None:
    d = q(5).head(15).iloc[::-1]
    fig, ax = plt.subplots(figsize=(8, 5))
    ax.barh([f"{m} ({u})" for m, u in zip(d.municipio, d.uf)], d.area_km2, color=AZUL, height=0.7)
    for i, (a, p) in enumerate(zip(d.area_km2, d.pct_area_municipio)):
        ax.text(a + 30, i, f"{milhar(a)} km² · " + f"{p:.1f}".replace(".", ",") + "% do município", va="center", fontsize=8.5, color=TEXTO)
    ax.xaxis.set_major_formatter(milhar)
    ax.set_xlabel("área de alertas de desmatamento, 2016–2025 (km²)")
    ax.set_xlim(0, d.area_km2.max() * 1.45)
    ax.grid(axis="y", visible=False)
    titulo(fig, ax, "Altamira (PA) lidera em área; em Balsas (MA) os alertas somam 10% do território",
           "15 municípios com maior área de alertas DETER do grupo desmatamento, 2016–2025")
    salvar(fig, "a5_municipios_deter")


def f6_focos_interativo() -> None:
    import plotly.graph_objects as go
    d = q(6)
    d = d[d.bioma.isin(["Amazônia", "Cerrado"])]
    fig = go.Figure()
    for b, g in d.groupby("bioma"):
        fig.add_trace(go.Scatter(x=g.ano, y=g.focos_referencia, name=b, mode="lines+markers",
                                 line=dict(color=COR_BIOMA[b], width=2), marker=dict(size=8),
                                 hovertemplate="%{x}: %{y:,.0f} focos<extra>" + b + "</extra>"))
    fig.update_layout(
        title=dict(text="<b>2024 teve o maior número de focos na Amazônia desde 2007</b><br><span style='font-size:12px;"
                        "color:#666'>Focos de calor detectados pelo satélite de referência (AQUA_M-T), por bioma, "
                        "1998–2025</span>", x=0.01),
        hovermode="x unified", template="simple_white", font=dict(family="DejaVu Sans", color=TEXTO),
        yaxis=dict(title="focos no ano", gridcolor=GRADE, separatethousands=True),
        xaxis=dict(title="", dtick=2), legend=dict(orientation="h", y=1.02, x=1, xanchor="right"),
        margin=dict(t=90), annotations=[dict(text=FONTE_INPE, x=0, y=-0.15, xref="paper", yref="paper",
                                             showarrow=False, font=dict(size=10, color=TEXTO2))])
    FIG.mkdir(parents=True, exist_ok=True)
    fig.write_html(FIG / "a6_focos_bioma_interativo.html", include_plotlyjs="cdn")
    # versão estática para o relatório
    f, ax = plt.subplots(figsize=(9, 4))
    for b, g in d.groupby("bioma"):
        ax.plot(g.ano, g.focos_referencia, color=COR_BIOMA[b])
        rotulo_final(ax, g.ano.iloc[-1], g.focos_referencia.iloc[-1], b, COR_BIOMA[b])
    ax.yaxis.set_major_formatter(milhar)
    ax.set_ylabel("focos no ano")
    ax.set_xlim(1997.5, 2028)
    titulo(f, ax, "2024 teve o maior número de focos na Amazônia desde 2007",
           "Focos de calor do satélite de referência (AQUA_M-T), por bioma, 1998–2025")
    salvar(f, "a6_focos_bioma")


# ---------------------------------------------------------------- desempenho
def resultados() -> pd.DataFrame:
    r = pd.read_csv(RAIZ / "benchmarks/resultados.csv")
    return r[(r.repeticao > 0) & ~r.observacao.fillna("").str.startswith("FALHA")]


def d1_e1(r: pd.DataFrame) -> None:
    e = r[r.experimento == "E1"].groupby(["variante", "linhas_entrada"]).segundos.agg(["median", "std"]).reset_index()
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    cores = {"pandas": LARANJA, "pyspark_cluster": AZUL}
    nomes = {"pandas": "pandas (1 processo)", "pyspark_cluster": "PySpark no YARN (8 núcleos)"}
    for v, g in e.groupby("variante"):
        ax.errorbar(g.linhas_entrada / 1e6, g["median"], yerr=g["std"], color=cores[v], marker="o", ms=7,
                    capsize=3, mec="white")
        ax.annotate(nomes[v], (g.linhas_entrada.iloc[-1] / 1e6, g["median"].iloc[-1]), xytext=(8, 0),
                    textcoords="offset points", va="center", fontsize=9.5, color=TEXTO, fontweight="bold")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks([1, 2, 5, 10], ["1", "2", "5", "10"])
    ax.set_xlim(0.8, 40)
    ax.set_yticks([0.3, 0.5, 1, 2, 5, 10], ["0,3", "0,5", "1", "2", "5", "10"])
    ax.minorticks_off()
    ax.set_xlabel("linhas processadas (milhões, escala log)")
    ax.set_ylabel("tempo, mediana de 5 execuções (s, log)")
    fim = e[e.linhas_entrada == e.linhas_entrada.max()].set_index("variante")["median"]
    titulo(fig, ax, f"Com 11,6 mi de linhas o Spark é {fim['pandas'] / fim['pyspark_cluster']:.1f}× mais rápido "
                    "que o pandas".replace(".", ","),
           "E1 — ler CSV de focos (2024–2025) e agregar por UF, bioma e mês; frações 0,1 / 0,5 / 1,0",
           "Fonte: benchmarks/resultados.csv (este projeto). Barras: desvio padrão.")
    salvar(fig, "d1_e1_pandas_spark")


def d5_e2(r: pd.DataFrame) -> None:
    e = r[r.experimento == "E2"].groupby("parametro").segundos.agg(["median", "std"])
    e.index = e.index.astype(int)
    e = e.sort_index()
    sp = e["median"].iloc[0] / e["median"]
    fig, ax = plt.subplots(figsize=(7, 4.2))
    ax.plot(e.index, e.index, color="#9c9c9c", lw=1.2, ls="--")
    ax.annotate("ideal (linear)", (e.index[-1], e.index[-1]), xytext=(-6, 4), textcoords="offset points",
                ha="right", fontsize=9, color=TEXTO2)
    ax.plot(e.index, sp, color=AZUL, marker="o", ms=8, mec="white", mew=1.5)
    for n, v, t in zip(e.index, sp, e["median"]):
        ax.annotate(f"{v:.1f}× ({t:.0f} s)".replace(".", ","), (n, v), xytext=(8, -12), textcoords="offset points",
                    fontsize=9, color=TEXTO)
    ax.set_xticks(e.index)
    ax.set_xlabel("executores (1 núcleo e 1 GiB cada)")
    ax.set_ylabel("speedup em relação a 1 executor (×)")
    ax.set_xlim(0.5, e.index.max() + 0.8)
    ax.set_ylim(0, e.index.max() + 0.5)
    titulo(fig, ax, f"Com {e.index.max()} executores o job fica {sp.iloc[-1]:.1f}× mais rápido".replace(".", ","),
           "E2 — ler os 5,9 GB de CSV dos focos e agregar por UF, bioma e ano; mediana de 5 execuções",
           "Fonte: benchmarks/resultados.csv (este projeto). Linha tracejada: speedup ideal.")
    salvar(fig, "d5_e2_speedup")


def d2_e3(r: pd.DataFrame) -> None:
    e = r[r.experimento == "E3"].groupby("variante").agg(seg=("segundos", "median"), gb=("bytes_entrada", "first"))
    ordem = ["csv", "parquet_sem_particao", "parquet_particionado_ano"]
    nomes = ["CSV", "Parquet", "Parquet particionado\npor ano"]
    e = e.reindex(ordem)
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(10, 3.8))
    a1.bar(nomes, e.gb / 2**30, color=AZUL, width=0.6)
    a2.bar(nomes, e.seg, color=AZUL, width=0.6)
    for a, vals, fmt in [(a1, e.gb / 2**30, "{:.1f} GB"), (a2, e.seg, "{:.2f} s")]:
        for i, val in enumerate(vals):
            a.text(i, val, fmt.format(val).replace(".", ","), ha="center", va="bottom", fontsize=9.5, color=TEXTO)
        a.grid(axis="x", visible=False)
    a1.set_title("Tamanho no HDFS (sem replicação)", loc="left", fontsize=10, color=TEXTO)
    a2.set_title("Tempo: focos de 2024 por bioma (mediana)", loc="left", fontsize=10, color=TEXTO)
    a1.set_ylabel("GB")
    a2.set_ylabel("segundos")
    fig.suptitle((f"Parquet ocupa {e.gb.iloc[0] / e.gb.iloc[1]:.1f}× menos que CSV e a partição deixa a leitura "
                  f"{e.seg.iloc[0] / e.seg.iloc[2]:.0f}× mais rápida").replace(".", ","), x=0.01, ha="left", fontsize=12.5,
                 fontweight="bold", color=TEXTO, y=1.05)
    fig.text(0.01, 0.97, "E3 — 58,9 mi de focos (1998–2025) no mesmo cluster", fontsize=9.5, color=TEXTO2)
    fig.text(0.01, -0.04, "Fonte: benchmarks/resultados.csv (este projeto).", fontsize=7.5, color=TEXTO2)
    salvar(fig, "d2_e3_formatos")


def d3_e5_e6(r: pd.DataFrame) -> None:
    e = r[r.experimento.isin(["E5", "E6"])].groupby(["experimento", "variante"]).segundos.median()
    rot = {("E5", "broadcast_hash_join"): "E5 broadcast join", ("E5", "sort_merge_join"): "E5 sort-merge join",
           ("E6", "silver"): "E6 consulta na Silver", ("E6", "gold"): "E6 consulta na Gold"}
    e = e.reindex(list(rot))
    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    ax.barh([rot[k] for k in e.index][::-1], e.values[::-1], color=AZUL, height=0.6)
    for i, v in enumerate(e.values[::-1]):
        ax.text(v + 0.04, i, f"{v:.2f} s".replace(".", ","), va="center", fontsize=9.5, color=TEXTO)
    ax.set_xlabel("tempo, mediana de 5 execuções (s)")
    ax.grid(axis="y", visible=False)
    razao = e.iloc[1] / e.iloc[0]
    titulo(fig, ax, f"Broadcast evita o shuffle e é {razao:.1f}× mais rápido; Gold e Silver empatam".replace(".", ","),
           "E5 — focos (58,9 mi) × municípios; E6 — focos de referência por bioma e ano",
           "Fonte: benchmarks/resultados.csv (este projeto).")
    salvar(fig, "d3_e5_e6_joins_camadas")


def d4_e9(r: pd.DataFrame) -> None:
    e = r[r.experimento == "E9"].groupby(["variante", "parametro"]).segundos.median().unstack(0)
    motores = [("spark_sql", "Spark SQL (cluster local)", AZUL), ("supabase", "Supabase", LARANJA),
               ("mongodb", "MongoDB Atlas", AQUA)]
    motores = [m for m in motores if m[0] in e.columns]
    fig, ax = plt.subplots(figsize=(10, 4))
    x = np.arange(len(e))
    w = 0.8 / len(motores)
    for i, (m, nome, cor) in enumerate(motores):
        ax.bar(x + (i - (len(motores) - 1) / 2) * w, e[m], width=w * 0.92, color=cor, label=nome)
    ax.set_xticks(x, e.index)
    ax.set_ylabel("tempo, mediana de 5 execuções (s)")
    ax.grid(axis="x", visible=False)
    ax.legend(frameon=False, ncol=3, loc="upper left", bbox_to_anchor=(0, 1.0))
    med = e.median()
    partes = ", ".join(f"{n.split(' ')[0]} {med[m]:.2f} s" for m, n, _ in motores)
    titulo(fig, ax, "No recorte de nuvem, o tempo é dominado pela rede, não pelo motor",
           f"E9 — as 10 consultas no mesmo recorte (D6); mediana geral: {partes}",
           "Fonte: benchmarks/resultados.csv (este projeto). Supabase em us-east-2; Atlas M0.")
    salvar(fig, "d4_e9_motores")


def main() -> None:
    alvo = sys.argv[1] if len(sys.argv) > 1 else "todas"
    if alvo in ("todas", "analiticas"):
        for f in (f1_prodes, f2_mapa, f3_deter_mensal, f4_tamanhos, f5_municipios, f6_focos_interativo):
            f()
    if alvo in ("todas", "desempenho"):
        r = resultados()
        for f in (d1_e1, d5_e2, d2_e3, d3_e5_e6, d4_e9):
            f(r)


if __name__ == "__main__":
    main()
