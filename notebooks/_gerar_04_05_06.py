"""Gera notebooks/04_nuvem.ipynb, 05_benchmarks.ipynb e 06_visualizacoes.ipynb (python notebooks/_gerar_04_05_06.py)."""
from pathlib import Path

import nbformat as nbf

md = nbf.v4.new_markdown_cell
code = nbf.v4.new_code_cell
PASTA = Path(__file__).parent
INICIO = code("""from pathlib import Path
import pandas as pd
from IPython.display import Image, display
pd.set_option("display.max_colwidth", 80)
R = Path("..") if Path("../reports").exists() else Path(".")
rep = R / "reports\"""")


def salvar(nome: str, celulas: list) -> None:
    nb = nbf.v4.new_notebook()
    nb.cells = celulas
    nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3", "language": "python"}
    nbf.write(nb, PASTA / f"{nome}.ipynb")


salvar("04_nuvem", [
    md("""# 04 — DW em nuvem: Supabase e MongoDB Atlas

**Recorte (decisão D6):** 2016–2025, com os focos restritos aos biomas Amazônia e Cerrado (o tema do projeto),
mais DETER e PRODES completos, todas as dimensões e os três agregados. É o mesmo recorte nos dois bancos e no
banco `dwn` do Spark, usado para conferir os resultados.

```bash
docker compose exec -u dados -e HADOOP_USER_NAME=root -w /workspace client spark-submit spark/jobs/exportar_nuvem.py
python src/carga_supabase.py        # esquema, COPY, índices, visão materializada, usuário somente leitura
python src/consultas_supabase.py    # 10 consultas + EXPLAIN ANALYZE (usuário somente leitura)
python src/carga_mongodb.py         # coleções desnormalizadas, carga em lotes, índices
python mongodb/pipelines.py         # 10 pipelines + explain
python src/comparar_consultas.py    # validação cruzada Spark × Supabase × MongoDB
```"""),
    INICIO,
    md("## 1. Recorte exportado da Gold"),
    code("""pd.read_csv(rep / "nuvem_recorte.csv")"""),
    md("""## 2. Supabase (PostgreSQL 17)

Esquema `dw` em [`supabase/schema.sql`](../supabase/schema.sql): PK em todas as tabelas, FK dos fatos para as
dimensões e medidas em `NUMERIC`. A carga segue a ordem dimensões → fatos → agregados e usa `COPY`; os índices
secundários e a visão materializada `mv_focos_bioma_ano` são criados depois da carga, que assim fica mais rápida."""),
    code("""pd.read_csv(rep / "supabase_carga.csv")"""),
    code("""pd.read_csv(rep / "supabase_tamanho.csv")"""),
    md("O banco ocupa ~150 MB (`pg_database_size`) dos 500 MB do plano gratuito; `fato_focos` responde por 3/4 do total, "
       "e os índices são ~40% do tamanho dela."),
    code("""print((rep / "consultas_supabase/usuario_leitura.txt").read_text())"""),
    code("""pd.read_csv(rep / "consultas_supabase/tempos.csv")"""),
    md("### EXPLAIN ANALYZE (Q03, Q05, Q06)"),
    code("""for q in ["q03", "q05", "q06"]:
    plano = (rep / f"consultas_supabase/explain_{q}.txt").read_text().splitlines()
    print(f"== {q.upper()}"); print("\\n".join(l for l in plano if "Scan" in l or "Join" in l or "Time" in l)[:2500]); print()"""),
    md("""Nas três consultas o planejador usa os índices criados depois da carga (`ix_deter_classe_tempo`,
`ix_focos_satelite_tempo`) para filtrar o fato antes do join, e faz `Hash Join` com as dimensões pequenas, que são
lidas inteiras (`Seq Scan`): ler 7 ou 34 linhas sequencialmente custa menos que consultar um índice."""),
    md("""## 3. MongoDB Atlas (M0)

**Modelagem:** cada fato vira um documento com as dimensões **embutidas** (município, bioma, satélite, classe, faixa).
As dimensões são pequenas, quase não mudam e sempre são lidas junto com o fato; embutir elimina os `$lookup`
(o equivalente aos joins) em todas as consultas. O custo é a repetição: o nome do município se repete em cada
documento. **Referenciar** só valeria a pena se as dimensões mudassem com frequência ou fossem grandes.

**Ajuste pela cota do M0:** a primeira carga (município completo e todas as medidas em `focos_mensal`) passou dos
512 MB do plano gratuito e o Atlas bloqueou as escritas. Na versão final, `focos_mensal` embute só código, UF e
região do município e guarda só as medidas de FRP; risco de fogo e dias sem chuva ficam na Gold e no Supabase.
É o principal limite prático encontrado: no documento, os nomes dos campos e os dados embutidos se repetem em
cada registro, e a mesma informação ocupa mais espaço que no modelo relacional."""),
    code("""pd.read_csv(rep / "mongodb_carga.csv")"""),
    code("""pd.read_csv(rep / "mongodb_tamanho.csv")"""),
    code("""pd.read_csv(rep / "consultas_mongodb/tempos.csv")"""),
    code("""pd.read_csv(rep / "consultas_mongodb/explain_resumo.csv")"""),
    md("## 4. Validação cruzada\n\nAs mesmas 10 consultas, no mesmo recorte, nos três motores. A tolerância é uma "
       "unidade na última casa decimal, por diferenças de arredondamento: o `$round` do MongoDB arredonda a metade "
       "para o número par, e o PostgreSQL arredonda para cima."),
    code("""v = pd.read_csv(rep / "validacao_cruzada.csv")
v"""),
    code("""assert v.igual_ao_spark.all(), v[~v.igual_ao_spark]
print("OK: Spark SQL, Supabase e MongoDB devolvem os mesmos números nas 10 consultas.")"""),
    md("""## 5. Comparação Spark SQL × Supabase × MongoDB

| Critério | Spark SQL (Gold no HDFS) | Supabase (PostgreSQL) | MongoDB Atlas |
|---|---|---|---|
| Modelagem | Esquema estrela em Parquet; tabelas externas no metastore | O mesmo esquema estrela, com PK/FK e tipos exatos (`NUMERIC`) | Documentos desnormalizados (dimensões embutidas) + coleções de agregados |
| Linguagem | SQL ANSI (+ DataFrame API) | SQL ANSI; as 10 consultas rodaram com uma única mudança (cast na Q09) | Pipeline de agregação: `$match`/`$group`/`$project`; LAG vira `$setWindowFields`, CORR vira fórmula com somas |
| Facilidade | Precisa do cluster no ar; ótimo para volume (58,9 mi de focos) | Mais fácil para BI: SQL, índices, `EXPLAIN ANALYZE`, usuário de leitura com `GRANT` | Sem joins nas consultas, mas cada consulta precisou ser reescrita |
| Tamanho do recorte | ~13 MB em Parquet | ~150 MB (dados + índices) | ver tabela acima (dados sem compressão; armazenamento comprimido menor) |
| Carga | escrita Parquet distribuída | `COPY`: ~77 s para 955 mil linhas | `insert_many` em lotes de 10 mil: bem mais lento no M0 (ver E10) |
| Limitações | latência de inicialização de jobs; precisa de infraestrutura | 500 MB no plano gratuito; pausa após 7 dias sem uso | 512 MB no M0 (estourado na 1ª carga); vazão de escrita limitada |"""),
])

salvar("05_benchmarks", [
    md("""# 05 — Testes de desempenho

Plano, ambiente e protocolo em [`benchmarks/README.md`](../benchmarks/README.md). Cada linha de
`benchmarks/resultados.csv` é uma execução; a repetição 0 é aquecimento e não entra nas estatísticas."""),
    INICIO,
    code("""r = pd.read_csv(R / "benchmarks/resultados.csv")
print(len(r), "execuções registradas;", r.observacao.fillna("").str.startswith("FALHA").sum(), "falhas")
med = (r[r.repeticao > 0].groupby(["experimento", "variante", "parametro"], sort=False).segundos
       .agg(mediana="median", desvio="std", n="count").round(3))
med"""),
    md("## E1 — pandas × PySpark no cluster"),
    code("""display(Image(rep / "figuras/d1_e1_pandas_spark.png"))
e1 = med.loc["E1"].mediana.unstack(0); e1["speedup_spark"] = (e1.pandas / e1.pyspark_cluster).round(2); e1"""),
    md("""Com 10% dos dados (1,2 mi de linhas) o pandas leva 0,7 s e o Spark 0,4 s: a diferença é pequena, porque o
custo fixo do Spark (agendar tarefas e serializar) pesa mais que o trabalho. O tempo do pandas cresce
linearmente com o volume (um núcleo); o do Spark cresce mais devagar, porque a leitura do CSV e a agregação
se dividem entre 8 núcleos. Com 11,6 mi de linhas o Spark é ~2,6× mais rápido. A base inteira (58,9 mi)
não entrou no E1: o recorte foi limitado aos anos que o pandas lê com folga na memória."""),
    md("## E2 — speedup por número de executores"),
    code("""display(Image(rep / "figuras/d5_e2_speedup.png"))
e2 = med.loc["E2"].reset_index()
e2["speedup"] = (e2.mediana.iloc[0] / e2.mediana).round(2)
e2[["parametro", "mediana", "desvio", "speedup"]]"""),
    code("""r[r.experimento == "E2"].drop_duplicates("variante")[["variante", "observacao"]]"""),
    md("""O ganho é quase linear até 4 executores (3,7×) e cai para 4,8× com 6: os executores dividem os mesmos núcleos,
o mesmo disco e o mesmo driver, e a parte serial do job (listar arquivos, agendar tarefas, juntar o resultado) não
se divide (lei de Amdahl). Na primeira tentativa, com executores de 3 GiB, o YARN só concedeu 3 executores quando
foram pedidos 4 ou 6; o teste foi refeito com executores de 1 GiB, e a coluna `observacao` registra quantos o
YARN realmente alocou."""),
    md("## E3 — CSV × Parquet × Parquet particionado"),
    code("""display(Image(rep / "figuras/d2_e3_formatos.png"))
e3 = r[(r.experimento == "E3") & (r.repeticao > 0)].groupby("variante").agg(
    mediana_s=("segundos", "median"), gb=("bytes_entrada", "first"))
e3["gb"] = (e3.gb / 2**30).round(2); e3"""),
    md("""O Parquet guarda colunas comprimidas e tipadas: ocupa ~4,8× menos que o CSV (1,2 GB × 5,9 GB) e a consulta lê só as colunas
`bioma` e data. Particionar por `ano` permite pular 27 das 28 pastas (poda de partição), e a leitura fica ~28×
mais rápida que no CSV."""),
    md("## E5 e E6 — tipo de join e camada consultada"),
    code("""display(Image(rep / "figuras/d3_e5_e6_joins_camadas.png"))
med.loc[["E5", "E6"]]"""),
    md("""**E5:** o broadcast envia a tabela de municípios (5,6 mil linhas) a cada executor e faz o join localmente,
sem embaralhar os 58,9 mi de focos; o sort-merge precisa de shuffle e ordenação dos dois lados (~4,3× mais lento).
**E6:** o fato da Gold é 33× menor que a Silver dos focos, mas a diferença de tempo é pequena: a consulta na Silver lê só 3 colunas
de um Parquet particionado, e nos dois casos o tempo fica perto do custo fixo de um job (~0,5 s). A vantagem da
Gold aparece nas consultas com várias dimensões e na carga dos bancos em nuvem, que não suportariam a Silver."""),
    md("## E9 — as 10 consultas em Spark SQL, Supabase e MongoDB"),
    code("""display(Image(rep / "figuras/d4_e9_motores.png"))
med.loc["E9"].mediana.unstack(0)"""),
    code("""det = pd.read_csv(R / "benchmarks/resultados_nuvem_detalhe.csv")
e9 = det[(det.experimento == "E9") & (det.repeticao > 0)]
e9.groupby("motor")[["total_s", "servidor_s", "rede_rtt_s"]].median().round(3)"""),
    md("""O tempo medido no cliente inclui a ida e volta até os EUA (~150 ms). O tempo no servidor (EXPLAIN ANALYZE e
`executionTimeMillis`) mostra quanto é processamento de fato; a diferença entre o total e o servidor é rede e
transferência do resultado."""),
    md("## E10 — tempo de carga"),
    code("""med.loc["E10"]"""),
])

salvar("06_visualizacoes", [
    md("""# 06 — Visualizações

Figuras geradas por `python src/figuras.py` a partir dos resultados das consultas da Gold
(`reports/consultas_gold/`) e dos testes (`benchmarks/resultados.csv`). Padrões: título com a conclusão,
eixos com unidade, fonte no rodapé, rótulos diretos nas séries e paleta validada para daltonismo (azul =
Amazônia, laranja = Cerrado). O painel interativo está em `app/streamlit_app.py`.

As figuras analíticas também cobrem as visualizações da Parte 1 revisada: série temporal (P1), mapa por UF com
taxa (P2), série mensal (P3), distribuição de tamanhos (P4) e ranking de municípios (P5)."""),
    INICIO,
    md("## Análises (Gold)"),
    *[c for nome, txt in [
        ("a1_prodes_area_anual", "**P1.** Taxa anual do PRODES por bioma."),
        ("a2_mapa_focos_por_habitante", "**P2 e nova.** Mapa coroplético por UF, com taxa por habitante (cartograma "
                                        "em grade: cada UF tem o mesmo tamanho e a cor mostra a taxa, para que as "
                                        "UFs pequenas não sumam)."),
        ("a3_deter_mensal", "**P3.** Sazonalidade dos alertas DETER."),
        ("a4_tamanho_poligonos", "**P4.** Distribuição dos tamanhos dos polígonos."),
        ("a5_municipios_deter", "**P5.** Municípios com mais área absoluta e relativa."),
        ("a6_focos_bioma", "**Nova.** Série de focos comparável entre anos. Versão interativa (Plotly): "
                           "`reports/figuras/a6_focos_bioma_interativo.html`."),
    ] for c in (md(txt), code(f'display(Image(rep / "figuras/{nome}.png"))'))],
    md("## Desempenho"),
    *[code(f'display(Image(rep / "figuras/{n}.png"))') for n in
      ["d1_e1_pandas_spark", "d5_e2_speedup", "d2_e3_formatos", "d3_e5_e6_joins_camadas", "d4_e9_motores"]],
    md("## Painel (capturas de tela, reserva para a apresentação)"),
    *[code(f'display(Image(rep / "figuras/painel/{n}.png", width=900))') for n in
      ["1_visao_geral_supabase", "2_visao_geral_mongodb", "3_analises", "4_desempenho"]],
])
