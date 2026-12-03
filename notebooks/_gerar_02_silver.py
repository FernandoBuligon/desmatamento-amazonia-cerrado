"""Gera notebooks/02_silver.ipynb (executar: python notebooks/_gerar_02_silver.py)."""
from pathlib import Path

import nbformat as nbf

md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell
nb = nbf.v4.new_notebook()
nb.cells = [
    md("""# 02 — Parte 1 revisada e camada Silver

Este notebook reúne a **Parte 1 revisada** (EDA, log de limpeza e base tratada em pandas) e a **Silver em PySpark**,
que reimplementa as mesmas regras sobre toda a Bronze no HDFS.

| Implementação | Script | Recorte | Saída |
|---|---|---|---|
| pandas (referência) | `src/parte1_pandas.py` | focos de 2024–2025 (todos os biomas), PRODES e DETER 2016–2025 completos, IBGE | `data/silver/pandas/*.parquet` |
| PySpark no YARN | `spark/jobs/silver.py` | Bronze completa (focos 1998–2025) | `hdfs:///datalake/silver/<tabela>/ano=AAAA/` |

As regras estão definidas uma única vez em `src/regras.py` e são usadas pelos dois scripts. Os comandos abaixo
refazem o processamento; por padrão o notebook só lê os resultados já gravados em `reports/`.

```bash
python src/parte1_pandas.py                                                     # ~1,5 min
docker compose exec -u dados -e HADOOP_USER_NAME=root -w /workspace client \\
    spark-submit spark/jobs/silver.py                                          # cluster YARN
docker compose exec -u dados -e HADOOP_USER_NAME=root -w /workspace client \\
    spark-submit spark/jobs/validar_silver.py
```"""),
    code("""from pathlib import Path
import pandas as pd
pd.set_option("display.max_colwidth", 90)
R = Path("..") if Path("../reports").exists() else Path(".")
rep = R / "reports\""""),
    md("## 1. Análise exploratória (dados brutos)\n\nTipos, ausentes, cardinalidade e memória por coluna, "
       "calculados por `src/parte1_pandas.py` antes de qualquer limpeza."),
    code("""for nome in ["focos_bruto", "prodes_bruto", "deter_bruto"]:
    print(f"== {nome}")
    display(pd.read_csv(rep / f"eda/{nome}_colunas.csv"))"""),
    code("""display(pd.read_csv(rep / "eda/focos_bruto_numericas.csv"))"""),
    md("""### Problemas encontrados, por prioridade

1. **Mesmo fogo detectado por vários satélites** (15 satélites em 2020): contar todas as linhas infla e muda a série
   conforme a constelação de cada ano. → R09: flag `satelite_referencia` (AQUA_M-T), usada nas séries temporais.
2. **Valor sentinela -999** em dias sem chuva, precipitação, risco de fogo e FRP. → R02 (nulo).
3. **DETER: o FID não é chave** — um alerta tem uma linha por município e há FIDs repetidos entre a série
   histórica e a atual. Usar o FID como chave apagaria 55% dos alertas. → D01 com chave composta.
4. **Município sem código IBGE** nos focos e no DETER Cerrado (nome e UF por extenso, grafias antigas). → R08/D03.
5. **PRODES sem município** (só UF e geometria): a análise do PRODES fica no grão UF × ano.
6. Duplicatas exatas de focos (~0,03%), área ≤ 0 no PRODES e no DETER, bioma ausente (poucas linhas)."""),
    md("## 2. Log de limpeza\n\nLinhas afetadas por regra: pandas no recorte de referência e Spark na Bronze "
       "inteira. Para os focos, a coluna `spark_mesmo_recorte` soma só os arquivos de 2024 e 2025."),
    code("""log = pd.read_csv(rep / "log_limpeza.csv")
sp = pd.read_csv(rep / "regras_spark.csv")
sp_ref = sp[sp.arquivo_ano.isin(["2024", "2025", "todos"])].groupby("regra").linhas_afetadas.sum()
sp_tot = sp.groupby("regra").linhas_afetadas.sum()
log["spark_mesmo_recorte"] = log.regra.map(sp_ref)
log["spark_bronze_completa"] = log.regra.map(sp_tot)
log"""),
    md("## 3. Validação: Silver Spark × base tratada em pandas\n\nMesmas métricas por tabela e ano: linhas, "
       "soma de área, linhas sem município e focos do satélite de referência."),
    code("""ref = pd.read_csv(rep / "contagens_referencia.csv")
# Focos: a Silver Spark tem 1998–2025; spark/jobs/validar_silver.py filtra os arquivos de 2024 e 2025.
val = pd.read_csv(rep / "validacao_silver_referencia.csv")
comp = ref.merge(val, on=["tabela", "ano"], how="left", suffixes=("_pandas", "_spark"))
for m in ["linhas", "soma_area_km", "sem_municipio", "focos_referencia"]:
    comp[f"dif_{m}"] = (comp[f"{m}_spark"] - comp[f"{m}_pandas"]).round(3)
comp"""),
    code("""difs = comp.filter(like="dif_").abs().sum()
print("Diferença absoluta total por métrica:"); print(difs)
assert (difs < 1e-2).all(), "Silver Spark e pandas divergem"
print("OK: totais iguais nas duas implementações.")"""),
    md("## 4. Silver no HDFS: volume, partições e nulos"),
    code("""sil = pd.read_csv(rep / "validacao_silver.csv")
sil.groupby("tabela").agg(anos=("ano", "nunique"), linhas=("linhas", "sum"))"""),
    code("""sil[sil.tabela == "focos"][["ano", "linhas", "focos_referencia"]].set_index("ano").T"""),
    code("""nul = pd.read_csv(rep / "silver_nulos.csv")
nul[nul.nulos > 0]"""),
    md("""## 5. Execução no Spark

- **Leitura com `StructType` explícito** (`SCHEMA_FOCOS`, `SCHEMA_PRODES_*`, `SCHEMA_DETER_*`): evita uma passada
  extra de inferência sobre 5,9 GB de CSV e garante os tipos (`-999` como número, datas como texto até o parse).
- **Broadcast join**: as tabelas de UF e de municípios (5,6 mil linhas, com o de-para) vão para todos os executores
  com `F.broadcast`, evitando o shuffle dos 59 mi de focos.
- **Spark SQL**: interpolação da população de 2023 (regra I01) em `spark.sql(...)`.
- **DataFrame API**: regras R02–R10 (`withColumns`, `when`, `dropDuplicates`, joins).
- **Função de janela**: `row_number()` sobre `Window.partitionBy(chave)` para deduplicar PRODES (P04) e DETER (D01).
- **Particionamento** por `ano` (decisão D5): os filtros por período leem só as pastas necessárias."""),
    code("""pd.read_csv(rep / "silver_tempos.csv")"""),
    code("""plano = (rep / "silver_explain.txt").read_text()
print(plano[:6000])"""),
    md("""No plano físico dos focos aparecem `BroadcastExchange` + `BroadcastHashJoin` (tabelas de UF e de municípios
enviadas a todos os executores, sem shuffle dos 59 mi de linhas) e um `Exchange` de hash para o `dropDuplicates` da
regra R06 — o único shuffle grande antes da escrita, que ainda acrescenta o `repartition("ano")`. Os outros
`Exchange` pequenos vêm do `distinct` da tabela de UFs. Cada `Exchange` marca o limite entre estágios na Spark UI;
as métricas dos estágios, exportadas pela API do History Server, estão abaixo."""),
    code("""est = pd.read_csv(rep / "silver_estagios_spark.csv")
print(len(est), "estágios")
est.sort_values("duracao_s", ascending=False).head(8)"""),
    md("""Os estágios mais longos são a leitura dos 6 GB de CSV com escrita de 3,7 GB de shuffle (deduplicação) e a
escrita do Parquet particionado, que lê esse shuffle e grava ~1,3 GB comprimidos."""),
]
nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
nbf.write(nb, Path(__file__).with_name("02_silver.ipynb"))
