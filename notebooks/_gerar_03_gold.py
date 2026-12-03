"""Gera notebooks/03_gold.ipynb (executar: python notebooks/_gerar_03_gold.py)."""
from pathlib import Path

import nbformat as nbf

md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell
nb = nbf.v4.new_notebook()
nb.cells = [
    md("""# 03 — Data warehouse na Gold

O DW é uma constelação de fatos (focos, DETER, PRODES) com 7 dimensões, gravada em Parquet em
`hdfs:///datalake/gold/` e registrada no metastore (banco `dw`). Diagrama, grãos, medidas e dicionário:
[`warehouse/modelo_dimensional.md`](../warehouse/modelo_dimensional.md).

```bash
docker compose exec -u dados -e HADOOP_USER_NAME=root -w /workspace client spark-submit spark/jobs/gold.py
docker compose exec -u dados -e HADOOP_USER_NAME=root -w /workspace client spark-submit spark/jobs/consultas_gold.py
```

O notebook lê os resultados gravados em `reports/`."""),
    code("""from pathlib import Path
import pandas as pd
R = Path("..") if Path("../reports").exists() else Path(".")
rep = R / "reports\""""),
    md("## 1. Tabelas do DW e conferência com a Silver"),
    code("""pd.read_csv(rep / "gold_tabelas.csv")"""),
    code("""conf = pd.read_csv(rep / "gold_conferencia.csv")
conf["diferenca"] = conf.gold - conf.silver
conf"""),
    md("Os totais de focos e as áreas DETER e PRODES da Gold são iguais aos da Silver: a agregação não perdeu "
       "nem duplicou linhas (os fatos sem município vão para o membro `-1` da dimensão)."),
    md("## 2. Dez consultas analíticas\n\nTexto SQL em [`warehouse/consultas.sql`](../warehouse/consultas.sql); "
       "tempo de execução no cluster (inclui a coleta do resultado para o driver):"),
    code("""tempos = pd.read_csv(rep / "consultas_gold/tempos.csv")
tempos"""),
    code("""def q(n): return pd.read_csv(rep / f"consultas_gold/q{n:02d}.csv")"""),
    md("### Q01 e Q10 — [P1] Área anual PRODES por bioma e variação"),
    code("""q(10).pivot(index="ano", columns="bioma", values=["area_km2", "variacao_pct"])"""),
    md("""A área desmatada na Amazônia subiu de ~7 mil km² (2016–2018) para o pico de ~12,5 mil km² em 2022 e caiu
para ~5,1 mil km² em 2025 (−59% em relação a 2022). Os valores são do PRODES bioma Amazônia, não da Amazônia Legal,
por isso ficam abaixo da taxa oficial divulgada pelo INPE."""),
    md("### Q02 — [P2] UFs com maior área PRODES acumulada"),
    code("""q(2)"""),
    md("### Q03 — [P3] Alertas DETER por mês (totais anuais por bioma e grupo)"),
    code("""q(3).groupby(["ano", "bioma", "grupo"]).area_km2.sum().unstack(["bioma", "grupo"]).round(0)"""),
    md("### Q04 — [P4] Tamanho dos polígonos"),
    code("""t = q(4)
t["pct_poligonos"] = (100 * t.poligonos / t.groupby(["produto", "bioma"]).poligonos.transform("sum")).round(1)
t["pct_area"] = (100 * t.area_km2 / t.groupby(["produto", "bioma"]).area_km2.transform("sum")).round(1)
t.pivot_table(index="faixa", columns=["produto", "bioma"], values=["pct_poligonos", "pct_area"], sort=False)"""),
    md("### Q05 — [P5] Municípios com maior área DETER de desmatamento"),
    code("""q(5)"""),
    md("### Q06 e Q07 — Focos de calor: série comparável e sazonalidade"),
    code("""q(6).pivot(index="ano", columns="bioma", values="focos_referencia").fillna(0).astype(int).tail(12)"""),
    code("""q(7).pivot(index=["mes", "nome_mes"], columns="bioma", values="media_focos")"""),
    md("### Q08 — Focos por 100 mil habitantes, 2024 × 2025"),
    code("""q(8).head(10)"""),
    md("### Q09 — Fogo acompanha o desmatamento?"),
    code("""q(9)"""),
    md("""No Norte, municípios-ano com mais área desmatada (DETER) também têm mais focos (r = 0,77): o fogo é etapa
do desmatamento na Amazônia. No Sul a correlação é nula — lá os focos vêm de queimadas agrícolas e campos."""),
]
nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
nbf.write(nb, Path(__file__).with_name("03_gold.ipynb"))
