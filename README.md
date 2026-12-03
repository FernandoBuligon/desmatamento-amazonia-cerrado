# Desmatamento na Amazônia e no Cerrado

Projeto de análise de dados públicos do INPE/TerraBrasilis, com informações territoriais do IBGE. O recorte proposto é 2020–2025, nos biomas Amazônia e Cerrado.

O trabalho segue o [enunciado da Parte 1](<Projeto - Descrição da Etapa 1 (2)-1.pdf>) (coleta, análise exploratória, limpeza e visualização) e o [enunciado da Parte 2](<Projeto - Parte 2_Descrição.docx.pdf>) (Hadoop + Spark, arquitetura medalhão, data warehouse no Supabase e no MongoDB Atlas, painel Streamlit e testes de desempenho). O roteiro e o andamento da Parte 2 estão em [`PLANO_PARTE2.md`](PLANO_PARTE2.md).

## Parte 2: ambiente e pipeline

Para atingir o mínimo de 50 milhões de linhas, a base inclui os focos de calor do INPE (BDQueimadas, todos os satélites, 1998–2025), além de PRODES e DETER (2016–2025) e do IBGE (municípios, população, área). Detalhes da escolha em `PLANO_PARTE2.md` (decisões D1 e D2).

Requisitos: Docker com Compose v2, cerca de 16 GiB de RAM livres e 10 GB de disco.

```bash
docker compose up -d --build                      # HDFS + YARN + Spark (configuração em hdfs/README.md)
docker compose exec -u dados -e HADOOP_USER_NAME=root client \
  python3 src/ingestao.py --temas focos_calor --anos 1998-2025      # Bronze no HDFS
```

Os demais comandos de ingestão (PRODES, DETER, IBGE) e as verificações (fsck, volume) estão em [`notebooks/01_ingestao.ipynb`](notebooks/01_ingestao.ipynb), que roda no JupyterLab do contêiner `client` (http://localhost:8888, token em `JUPYTER_TOKEN`, padrão `desmatamento`). Interfaces: HDFS http://localhost:9870, YARN http://localhost:8088, Spark History http://localhost:18080.

Credenciais do Supabase e do MongoDB Atlas: copie `.env.example` para `.env` e teste com `python src/testar_conexoes.py` (requer `pip install -e '.[nuvem]'`).

## Situação da Parte 1 (entregue)

O [notebook](notebooks/01_analise_exploratoria.ipynb) reúne as cinco perguntas de pesquisa, os campos observados, as consultas de volume e as funções de conversão, análise, tratamento, integração e gráficos. O script `src/coleta.py` permite refazer downloads pelo terminal, como pede o enunciado.

O [relatório](relatorio_etapa_1.pdf) apresenta as fontes, as consultas realizadas e a organização do processamento.

Ainda não foi coletada uma base completa. As duas camadas PRODES consultadas somam 3.191.027 feições globais, abaixo dos cinco milhões exigidos. DETER e PRODES têm unidades diferentes e não devem ser somados para atingir esse mínimo. As respostas da consulta de 03/11/2026 estão em `reports/metadata`; não são contagens atuais do serviço.

Antes de avançar, é preciso revisar a viabilidade do tema, confirmar pelo menos três anos comparáveis e completar o dicionário de dados e a verificação das licenças. Também faltam a integração com o IBGE, a análise dos dados reais, a base tratada, as oito visualizações e o relatório final de até dez páginas.

## Como executar

Python 3.10 ou superior. Na raiz do repositório:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[notebook,geo]'
jupyter execute notebooks/01_analise_exploratoria.ipynb --output ../reports/notebook_executado.ipynb
```

O comando executa as células na ordem e grava uma cópia com os resultados em `reports`, ignorada pelo Git. Também é possível abrir o notebook em um editor com suporte a Jupyter e selecionar o ambiente `.venv`. A execução lê os metadados locais e define as funções; não inicia downloads ou análises de uma base completa.

Para baixar um arquivo de uma URL oficial confirmada:

```bash
python src/coleta.py --url 'URL_OFICIAL' --destino data/bronze/arquivo.zip
```

O coletor repete tentativas em caso de falha e verifica URL e checksum antes de reutilizar um arquivo. A seleção dos arquivos do recorte e a paginação WFS ainda não estão implementadas.

As funções de conversão são usadas diretamente no notebook. `converter` aceita CSV com separador, encoding, tipos e partições configuráveis; `converter_geo` aceita Shapefile, ZIP com um Shapefile, GeoPackage ou GeoParquet. A conversão geoespacial preserva campos, geometrias e CRS, sem reprojetar, calcular áreas ou particionar por ano.

## Organização

- `data/bronze`: arquivos brutos e conversões fiéis para Parquet.
- `data/silver`: base tratada e integrada.
- `data/gold`: agregações para análise.
- `notebooks`: proposta, análise e funções do trabalho.
- `src/coleta.py`: script de download.
- `src/ingestao.py`: ingestão da Bronze no HDFS (Parte 2).
- `hdfs/`, `spark/`, `docker-compose.yml`: ambiente Hadoop + Spark (Parte 2).
- `reports`: metadados das consultas e resultados do trabalho.

Os dados e o ambiente virtual ficam fora do Git. As fontes e os resultados do levantamento estão no relatório. Os campos e tipos de cada camada estão no notebook.
