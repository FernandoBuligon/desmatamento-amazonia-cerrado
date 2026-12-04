# Desmatamento e fogo na Amazônia e no Cerrado

Projeto da disciplina de Big Data (UTFPR Santa Helena), Partes 1 e 2. Pergunta central: onde e quando se perde
vegetação nativa na Amazônia e no Cerrado, e se o fogo acompanha essa perda. Dados públicos do INPE (PRODES,
DETER e focos de calor do BDQueimadas) e do IBGE: **60,6 milhões de registros** na camada Bronze.

Enunciados: [Parte 1](<Projeto - Descrição da Etapa 1 (2)-1.pdf>) e [Parte 2](<Projeto - Parte 2_Descrição.docx.pdf>).
Roteiro, decisões (D1–D8) e registro de progresso: [`PLANO_PARTE2.md`](PLANO_PARTE2.md).

## Entregáveis

| Item | Onde |
|---|---|
| Relatório integrado (Partes 1 e 2, 14 páginas) | [`relatorio/relatorio.pdf`](relatorio/relatorio.pdf) (fonte: `relatorio/relatorio.html`, gerado com `python relatorio/gerar.py`) |
| Notebooks, executados com as saídas | [`notebooks/01_ingestao`](notebooks/01_ingestao.ipynb) → [`02_silver`](notebooks/02_silver.ipynb) → [`03_gold`](notebooks/03_gold.ipynb) → [`04_nuvem`](notebooks/04_nuvem.ipynb) → [`05_benchmarks`](notebooks/05_benchmarks.ipynb) → [`06_visualizacoes`](notebooks/06_visualizacoes.ipynb) |
| Painel Streamlit | [`app/streamlit_app.py`](app/streamlit_app.py), [`app/requirements.txt`](app/requirements.txt); publicado com Ngrok (link informado na entrega) |
| Slides (15 min) | [`apresentacao/apresentacao.pdf`](apresentacao/apresentacao.pdf) (15 slides) e roteiro de fala em [`apresentacao/roteiro.md`](apresentacao/roteiro.md) |
| Cluster | [`docker-compose.yml`](docker-compose.yml), [`hdfs/README.md`](hdfs/README.md) (versões, nós, memória, hardware) |
| Modelo dimensional | [`warehouse/modelo_dimensional.md`](warehouse/modelo_dimensional.md) (dicionário da Gold), diagrama em [`warehouse/modelo_dimensional.dot`](warehouse/modelo_dimensional.dot) → `reports/figuras/modelo_dimensional.png` |
| Supabase | [`supabase/schema.sql`](supabase/schema.sql), [`supabase/consultas.sql`](supabase/consultas.sql) |
| MongoDB Atlas | [`mongodb/pipelines.py`](mongodb/pipelines.py) |
| Testes de desempenho | [`benchmarks/README.md`](benchmarks/README.md) (protocolo), [`benchmarks/resultados.csv`](benchmarks/resultados.csv) (uma linha por execução) |
| Credenciais | [`.env.example`](.env.example) (sem valores reais); `.env` e `.streamlit/secrets.toml` estão no `.gitignore` |

## Arquitetura

```
INPE/IBGE ──► Bronze (HDFS, 4,1 GB, arquivos originais + manifesto)
          ──► Silver (Parquet por ano, 1,2 GB, 21 regras de limpeza em PySpark)
          ──► Gold  (DW: 7 dimensões, 3 fatos, 3 agregados; tabelas externas no metastore Hive, 40 MB)
          ──► recorte 2016–2025 ──► Supabase (PostgreSQL)  ─┐
                                └─► MongoDB Atlas (M0)     ─┴─► Streamlit (seletor de fonte) ──► Ngrok
```

Cluster em Docker Compose: NameNode, ResourceManager, 2 workers (DataNode + NodeManager, 6 vcores e 8 GiB de YARN
cada), Spark History Server e um contêiner cliente (driver Spark e JupyterLab). Hadoop 3.4.2, Spark 3.5.10.

## Como reproduzir

Requisitos: Docker com Compose v2, ~16 GiB de RAM livres, ~15 GB de disco; Python 3.10+ no host para a camada de
serviço e o painel. Os scripts do cluster rodam no contêiner `client` como o usuário `dados`:

```bash
docker compose up -d --build
alias noclient='docker compose exec -T -u dados -e HADOOP_USER_NAME=root -w /workspace client'
```

1. **Bronze** (download e ingestão no HDFS; comandos por tema em `notebooks/01_ingestao.ipynb`):
   `noclient python3 src/ingestao.py --temas focos_calor --anos 1998-2025` (e PRODES, DETER, IBGE), depois
   `noclient bash spark/jobs/descompactar_focos.sh`.
2. **Parte 1 revisada (pandas, referência)**: `python src/parte1_pandas.py` (no host, sobre `data/`).
3. **Silver e validação**: `noclient spark-submit spark/jobs/silver.py` e `noclient spark-submit spark/jobs/validar_silver.py`.
4. **Gold e consultas**: `noclient spark-submit spark/jobs/gold.py` e `noclient spark-submit spark/jobs/consultas_gold.py dw`.
5. **Recorte para a nuvem**: `noclient spark-submit spark/jobs/exportar_nuvem.py` (grava `data/nuvem/` e o banco `dwn`).
6. **Bancos em nuvem** (copie `.env.example` para `.env` e preencha; `pip install -e '.[nuvem]'`):
   ```bash
   python src/testar_conexoes.py
   python src/carga_supabase.py && python src/consultas_supabase.py
   python src/carga_mongodb.py  && python mongodb/pipelines.py
   noclient spark-submit spark/jobs/consultas_gold.py dwn
   python src/comparar_consultas.py          # validação cruzada Spark × Supabase × MongoDB
   ```
7. **Testes de desempenho**: `noclient spark-submit benchmarks/rodar_spark.py`, `noclient bash benchmarks/rodar_e2.sh`,
   `python benchmarks/rodar_nuvem.py`, depois `python benchmarks/padronizar.py`.
8. **Figuras e notebooks**: `python src/figuras.py`; notebooks 02–06 são gerados por `notebooks/_gerar_*.py` e executados
   com `jupyter nbconvert --to notebook --execute --inplace`.
9. **Painel**: crie `.streamlit/secrets.toml` com `SUPABASE_LEITOR_URL`, `MONGODB_URI` e `MONGODB_DB` (veja `app/streamlit_app.py`), e então
   ```bash
   pip install -r app/requirements.txt
   streamlit run app/streamlit_app.py --server.headless true --server.port 8501
   ngrok http 8501                           # domínio fixo da conta gratuita do ngrok
   ```

Interfaces locais: HDFS http://localhost:9870 · YARN http://localhost:8088 · Spark History http://localhost:18080 ·
JupyterLab http://localhost:8888.

## Organização

- `src/`: ingestão, regras de limpeza (`regras.py`, compartilhado por pandas e Spark), referência pandas, cargas, consultas e figuras.
- `spark/jobs/`: jobs PySpark (Silver, Gold, consultas, exportação).
- `warehouse/`, `supabase/`, `mongodb/`: modelo e consultas por motor.
- `benchmarks/`: scripts, protocolo e resultados.
- `reports/`: evidências (logs, validações, tamanhos, tempos, resultados das consultas, figuras e capturas do painel).
- `data/`: dados locais, fora do Git.
- Parte 1 original: `notebooks/01_analise_exploratoria.ipynb`, `relatorio_etapa_1.pdf`, `src/coleta.py`.
