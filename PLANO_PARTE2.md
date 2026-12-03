# Plano de trabalho — Parte 2 (versão reduzida)

Plano de execução da [Parte 2](<Projeto - Parte 2_Descrição.docx.pdf>): Spark + Hadoop, arquitetura medalhão,
Supabase, MongoDB Atlas, Streamlit e testes de desempenho. Serve de roteiro e de registro de progresso.

> **Prazo: sexta-feira, 04/12/2026, 08:20** (tarefa "Parte 2 do Projeto" no Moodle; a apresentação deve ser na
> mesma aula). Em 03/12, às 10:20, faltavam cerca de 22 h. Esta versão substitui o plano completo de 02/12: cada
> etapa entrega o **mínimo que cobre o item do enunciado** e tem um tempo máximo. O que não couber vai para
> [Pendências](#pendências) e é declarado no relatório como limitação.

## Regras de trabalho

1. **Caixa de tempo por etapa.** Ao fim do horário previsto, o que faltar vira pendência e a etapa seguinte
   começa. Entregar todas as etapas de forma simples vale mais do que uma etapa completa.
2. **Nada é marcado como feito sem evidência** (arquivo, saída de comando ou número conferido), com o caminho
   indicado ao lado do item.
3. **Decisões vão para a tabela de [Decisões](#decisões)**, com data e justificativa.
4. **Credenciais nunca entram no Git**: `.env` e `.streamlit/secrets.toml` ficam no `.gitignore`; só `.env.example` é versionado.
5. Commit ao fim de cada etapa, com mensagem em português (`feat:`, `docs:`, `fix:`).
6. **Jobs pesados são scripts** (`spark/jobs/*.py`, executados com `spark-submit` no YARN). Os notebooks chamam os
   scripts, mostram as saídas e interpretam. Assim, um erro no notebook não obriga a refazer o processamento.

## Cronograma (03–04/12)

| Horário | Etapa | Entrega mínima |
|---|---|---|
| 10:30–11:00 | 1 (fechamento) | Commit da Etapa 1. **Em paralelo, o usuário cria as contas no Supabase e no Atlas.** |
| 11:00–14:00 | 2 — Silver | Log de limpeza aplicado em pandas (amostra) e em PySpark, com totais iguais |
| 14:00–16:00 | 3 — Gold | Esquema estrela, 3 agregados e 10 consultas |
| 16:00–18:00 | 4 — Nuvem | Recorte carregado no Supabase e no MongoDB, com consultas portadas |
| 18:00–19:30 | 5 — Desempenho | 6 experimentos em `benchmarks/resultados.csv` |
| 19:30–21:30 | 6 — Painel | Streamlit com 3 páginas e as visualizações |
| 21:30–01:00 | 7 — Relatório | Relatório, slides, README e zip |
| 04/12, 07:00–08:00 | Envio | Abrir o painel, conferir os links e **o usuário envia no Moodle** |

## Decisões

| ID | Decisão | Situação | Escolha / justificativa |
|----|---------|----------|--------------------------|
| D1 | Fonte para atingir 50 mi de linhas | decidida 02/12 | Focos de calor do INPE (BDQueimadas, todos os satélites) como tabela de volume, mais PRODES e DETER (desmatamento) e IBGE (integração). Atenção: o tema "Queimadas e focos de incêndio" é de outro aluno. No relatório, os focos entram como **fonte complementar** ao desmatamento, usada para cruzar focos com áreas desmatadas, e não como tema central. |
| D2 | Recorte temporal | **decidida 03/12** | Focos 1998–2025 (58,9 mi de linhas); PRODES e DETER 2016–2025; IBGE 2016–2025. O período comum de análise é **2016–2025**. Bronze com 60,6 mi de linhas (`reports/ambiente/volume_bronze.csv`). |
| D3 | Ambiente | decidida 02/12 | Docker Compose local: HDFS (NameNode + 2 DataNodes), YARN (RM + 2 NodeManagers) e Spark sobre YARN. |
| D4 | DW na Gold × Hive sobre a Silver | **decidida 03/12** | DW na Gold, em Parquet, registrada no catálogo do Spark. É o caminho recomendado no enunciado e o mesmo modelo é levado ao Supabase. |
| D5 | Chave de partição da Silver | **decidida 03/12** | `ano`. Os filtros por período são os mais comuns, e particionar também por UF geraria arquivos pequenos demais nos anos com poucos registros. |
| D6 | Recorte para os bancos em nuvem | **decidida 03/12** | Dimensões completas, fato no grão município × mês para 2016–2025 e os agregados. Deve ficar bem abaixo de 100 MB em cada banco. O tamanho será medido na Etapa 4. |
| D7 | Experimentos E1–E12 | **provisória 03/12** | O enunciado não os define, e o Moodle não tem outra versão nem fórum (consultado em 03/12). Executar os 6 experimentos listados na Etapa 5 e declarar no relatório a interpretação adotada. |
| D8 | Publicação do painel | **decidida 03/12** | Ngrok a partir da máquina local, como no texto do enunciado. Streamlit Community Cloud só se sobrar tempo. |

## Etapas

Legenda: `[ ]` a fazer · `[x]` feito (com evidência) · `[~]` adiado (ver Pendências).

### Etapa 1 — Ambiente e ingestão na Bronze

- [x] 1.1 Cluster em Docker Compose: `docker-compose.yml`, `spark/Dockerfile`, `hdfs/conf/`.
- [x] 1.2 Configuração documentada: `hdfs/README.md` (versões, nós, memória e núcleos).
- [x] 1.3 Teste de fumaça: job de 10 mi de linhas no YARN, com executores no worker1 e no worker2 (`reports/ambiente/teste_fumaca.txt`, `yarn_nodes.txt`, `hdfs_dfsadmin_report.txt`).
- [x] 1.4 D1 e D2 decididas a partir da contagem real (`reports/ambiente/volume_bronze.csv`).
- [x] 1.5–1.7 Ingestão em `/datalake/bronze/<tema>/ano=AAAA/` com metadados (`src/ingestao.py`, `reports/ambiente/metadados_bronze.csv` com 139 arquivos, `ingestao_*.log`).
- [x] 1.8 fsck: 4,1 GB, 217 blocos, replicação 2, 0 corrompidos ou sub-replicados (`reports/ambiente/hdfs_fsck_bronze.txt`, `hdfs_fsck_resumo.json`).
- [x] 1.9 Bronze com 60.608.604 linhas, acima do mínimo de 50 mi (`reports/ambiente/volume_bronze.csv`).
- [x] 1.10 Contas Supabase (PostgreSQL 17.12, us-east-2, ~157 ms) e Atlas (M0, MongoDB 8.0, ~145 ms) conectadas (`reports/metadata/conexoes_nuvem.json`).
- [x] 1.11 Executar `notebooks/01_ingestao.ipynb` no JupyterLab do contêiner, sem baixar de novo, e salvar com as saídas.

### Etapa 2 — Parte 1 revisada e Silver (até 14:00)

Recorte de referência para pandas: **focos de calor de 2016–2025 nos biomas Amazônia e Cerrado** (deve dar
alguns milhões de linhas), mais PRODES e DETER inteiros.

- [x] 2.1 Dicionário de dados (`reports/dicionario_dados.csv`) e fontes/licenças (`reports/fontes_licencas.md`).
- [x] 2.2 EDA em pandas (`reports/eda/`) e lista priorizada de problemas (`notebooks/02_silver.ipynb`, seção 1).
- [x] 2.3 Log de limpeza com 21 regras (`reports/log_limpeza.csv`; definição única em `src/regras.py`).
- [x] 2.4 Base tratada em pandas, 13,3 mi de linhas (`src/parte1_pandas.py`, `data/silver/pandas/`, `reports/contagens_referencia.csv`).
- [x] 2.5 `spark/jobs/silver.py` (StructType, 21 regras, broadcast, Spark SQL, janela); Silver com 58,85 mi de focos, 1,12 mi PRODES, 559 mil DETER, 1,2 GB (`reports/silver_execucao.log`, `silver_tempos.csv`). Focos descompactados para `bronze_csv` (`spark/jobs/descompactar_focos.sh`).
- [x] 2.6 Validação: diferença zero em linhas, áreas, sem município e focos de referência, e contagens por regra iguais (`reports/validacao_silver_referencia.csv`, `validacao_silver.csv`, `silver_nulos.csv`, `regras_spark.csv`).
- [x] 2.7 `explain()` (`reports/silver_explain.txt`) e métricas dos 137 estágios pela API do History Server (`reports/silver_estagios_spark.csv`). Captura de tela da UI: opcional.
- [x] 2.8 `notebooks/02_silver.ipynb`, executado.

### Etapa 3 — DW na Gold (até 16:00)

- [x] 3.1 Constelação de fatos: focos (mês × município × bioma × satélite), DETER (mês × município × bioma × classe × faixa) e PRODES (ano × UF × bioma × faixa), porque o PRODES não tem município (`warehouse/modelo_dimensional.md`).
- [x] 3.2 7 dimensões com chaves substitutas: tempo, município (com membro -1), UF, bioma, satélite, classe DETER, faixa de área.
- [x] 3.3 `spark/jobs/gold.py`: 40 MB em `/datalake/gold/`, tabelas externas no metastore Hive (banco `dw`); totais iguais à Silver (`reports/gold_conferencia.csv`, `gold_tabelas.csv`).
- [x] 3.4 `agg_uf_ano`, `agg_bioma_mes`, `agg_municipio_ano` (ranking com janela).
- [x] 3.5 10 consultas (`warehouse/consultas.sql`, `spark/jobs/consultas_gold.py`), resultados e tempos em `reports/consultas_gold/`.
- [x] 3.6 Diagrama Mermaid e dicionário da Gold (`warehouse/modelo_dimensional.md`).
- [x] 3.7 `notebooks/03_gold.ipynb`, executado.

### Etapa 4 — Supabase e MongoDB Atlas (até 18:00; depende de 1.10)

- [ ] 4.1 Exportar o recorte D6 da Gold em Parquet ou CSV (`data/nuvem/`).
- [ ] 4.2 Supabase: `supabase/schema.sql` (esquema `dw`, PK/FK, índices), carga com COPY via psycopg com tempo medido, 1 visão materializada, `supabase/consultas.sql` com as 10 consultas portadas, `EXPLAIN ANALYZE` em 3 delas e tamanho medido com `pg_total_relation_size`.
- [ ] 4.3 MongoDB: coleção `fatos` desnormalizada, com as dimensões embutidas, e coleção `agregados`; carga em lotes com tempo medido; 2 índices compostos verificados com `explain()`; 6 pipelines em `mongodb/pipelines.py`; tamanho medido com `db.stats()`.
- [ ] 4.4 Validação cruzada: os mesmos 3 números em Spark SQL, Supabase e MongoDB.
- [ ] 4.5 Tabela comparativa Spark SQL × Supabase × MongoDB e `notebooks/04_nuvem.ipynb`.

Corte, se faltar tempo: usuário somente leitura no Supabase e no Atlas, e porte de apenas 6 das 10 consultas para o Supabase.

### Etapa 5 — Testes de desempenho (até 19:30)

Protocolo: aquecimento descartado, **5 repetições**, mediana e desvio, ação forçada (`count`/`write`). Uma linha
por execução em `benchmarks/resultados.csv` (experimento, variante, repetição, segundos, linhas, bytes, data/hora).
Falhas e execuções acima de 30 min são registradas, não omitidas.

| ID | Experimento |
|----|-------------|
| E1 | pandas × PySpark no cluster, com frações 0,1 / 0,5 / 1,0 do recorte de focos |
| E3 | CSV × Parquet × Parquet particionado: tamanho e tempo de leitura |
| E5 | Broadcast join × sort-merge join (focos × municípios) |
| E6 | A mesma consulta na Silver × na Gold |
| E9 | 10 consultas: Spark SQL × Supabase × MongoDB |
| E10 | Tempo de carga: Supabase × MongoDB |

- [ ] 5.1 `benchmarks/README.md` (hardware, região dos bancos, horários e a interpretação adotada para D7).
- [ ] 5.2 `benchmarks/rodar.py` e `benchmarks/resultados.csv`.
- [ ] 5.3 `notebooks/05_benchmarks.ipynb`.

Não executados nesta versão, declarados no relatório: speedup por nº de executores, schema explícito × inferência, poda de partição, cache, índices e visão materializada.

### Etapa 6 — Visualizações e painel (até 21:30)

- [ ] 6.1 6 gráficos analíticos da Gold: mapa coroplético por UF com taxa por 100 mil hab., série temporal, focos × desmatamento, ranking, sazonalidade e um interativo (Plotly). Cada um com título que afirma a conclusão, unidade nos eixos, fonte e paleta acessível. Salvos em `reports/figuras/`. Reaproveitam-se como as visualizações da Parte 1 revisada.
- [ ] 6.2 4 gráficos de desempenho a partir de `resultados.csv`.
- [ ] 6.3 `app/streamlit_app.py`: seletor Supabase/MongoDB, 3 filtros aplicados na consulta (ano, UF, bioma) e 3 páginas (visão geral com `st.metric`, análises com mapa, desempenho). Exibe tempo de resposta e fonte, usa `st.cache_data(ttl=600)` e `st.cache_resource`, e lê credenciais de `st.secrets`.
- [ ] 6.4 `app/requirements.txt`; publicação com Ngrok e link registrado no README.
- [ ] 6.5 `notebooks/06_visualizacoes.ipynb`.

### Etapa 7 — Relatório, slides e envio (até 01:00)

- [ ] 7.1 Executar os notebooks 01–06 em sequência, sem erro, e salvá-los com as saídas.
- [ ] 7.2 Relatório integrado das Partes 1 e 2 (≤ 20 páginas, nas 11 seções do enunciado), com as limitações desta versão.
- [ ] 7.3 Slides para 15 min, com capturas do painel como reserva caso o Ngrok falhe.
- [ ] 7.4 README final: subir o ambiente e executar tudo, do download ao painel.
- [ ] 7.5 Conferência dos entregáveis e geração do zip (sem dados, `.env` nem `__pycache__`).
- [ ] 7.6 04/12, até 08:00: subir o painel, conferir o link e **o usuário envia no Moodle**.

## Pendências

| # | Pendência | Origem | Resolve em | Situação |
|---|-----------|--------|------------|----------|
| P1 | Parte 1 sem base tratada, EDA, log de limpeza e visualizações | Diagnóstico | Etapas 2 e 6 | aberta |
| P2 | E1–E12 não definidos no enunciado (D7) | Enunciado | Etapa 5 (interpretação declarada) | sem resposta no Moodle; declarar no relatório |
| P3 | Ngrok × Community Cloud (D8) | Enunciado | Etapa 6 | decidido: Ngrok |
| P4 | Sobreposição com o tema "Queimadas" de outro aluno | Moodle (escolha de temas) | Etapa 7 (justificativa no relatório) | aberta; opcional avisar a professora |
| P5 | Experimentos cortados (ver Etapa 5) | Prazo | Relatório (limitações) | aceita |

## Registro de progresso

| Data | Etapa | O que foi feito |
|------|-------|-----------------|
| 02/12/2026 | — | Plano criado a partir do enunciado e do estado do repositório. |
| 02/12/2026 | 1 | Cluster no ar, teste de fumaça no YARN, ingestão da Bronze (60,6 mi de linhas, 4,1 GB) e fsck saudável. |
| 03/12/2026 | 1 | Supabase e MongoDB Atlas conectados; latências registradas. |
| 03/12/2026 | 2–3 | Silver e Gold prontas às 11:40 (antes do horário). Achados: FID do DETER não é chave; disco do host a 93% deixava os nós YARN unhealthy (limite do health checker ajustado para 98%, com mínimo de 5 GB livres). |
| 03/12/2026 | 4–6 | Supabase (149 MB) e MongoDB (195 MB de dados; 1ª carga estourou a cota de 512 MB do M0 e o modelo de documentos foi enxugado) carregados; 10 consultas iguais em Spark, Supabase e MongoDB (`reports/validacao_cruzada.csv`); E1, E3, E5, E6, E9 (Spark) feitos; E2 refeito porque o YARN só alocava 3 executores de 3 GiB; figuras analíticas; painel publicado via ngrok. **Faltam:** E9/E10 de nuvem (`python benchmarks/rodar_nuvem.py`), figura de speedup (E2), `python src/figuras.py desempenho`, notebooks 04–06 (`python notebooks/_gerar_04_05_06.py` + nbconvert), notebook 01 executado, relatório, slides. |
| 03/12/2026 | 5–7 | E9 e E10 na nuvem (5 repetições; servidor: PostgreSQL 20 ms × MongoDB 51 ms; carga do DETER 3,3 s × 68 s); E2 refeito com executores de 1 GiB (speedup 4,8× com 6); `resultados.csv` com as colunas mínimas do enunciado e a falha de cota do MongoDB registrada (`benchmarks/padronizar.py`); figuras de desempenho, diagrama do modelo (`warehouse/modelo_dimensional.dot`) e capturas do painel; notebooks 01 e 04–06 executados sem erro; relatório integrado em `relatorio/relatorio.pdf` (14 páginas). Slides (14, com notas) no Claude; README final; zip em `entrega/`. **Falta (usuário):** exportar os slides em PDF, subir o painel na manhã de 04/12 e enviar no Moodle. |
| 03/12/2026 | — | Moodle consultado (somente leitura): prazo em 04/12 às 08:20, sem fóruns e sem enunciado alternativo. Plano reduzido; D2, D4, D5, D6 e D8 decididas; D7 provisória. |
