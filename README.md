# Desmatamento na Amazônia e no Cerrado

Projeto de análise de dados públicos do INPE/TerraBrasilis, com informações territoriais do IBGE. O recorte proposto é 2020–2025, nos biomas Amazônia e Cerrado.

O trabalho segue o [enunciado da Etapa 1](<Projeto - Descrição da Etapa 1 (2)-1.pdf>): coleta, análise exploratória, limpeza e visualização. A modelagem fica para a Parte 2.

## Situação do projeto

O [notebook](notebooks/01_analise_exploratoria.ipynb) reúne a proposta, as cinco perguntas de pesquisa, os campos observados, as consultas de volume e as funções de conversão, análise, tratamento, integração e gráficos. O script `src/coleta.py` permite refazer downloads pelo terminal, como pede o enunciado.

O [relatório em Word](Relatorio-BigData-FernandoBuligon.docx), também disponível em [PDF](reports/relatorio_etapa_1.pdf), apresenta as fontes, as consultas realizadas e a organização do processamento.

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
- `reports`: metadados das consultas e resultados do trabalho.

Os dados e o ambiente virtual ficam fora do Git. As fontes, os limites de comparação e as pendências do dicionário estão no notebook.
