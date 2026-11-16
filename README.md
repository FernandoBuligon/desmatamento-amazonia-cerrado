# Desmatamento na Amazônia e no Cerrado

Projeto de análise de dados públicos do INPE/TerraBrasilis, com informações territoriais do IBGE. O recorte proposto é 2020–2025, nos biomas Amazônia e Cerrado.

O trabalho segue o [enunciado da Etapa 1](<Projeto - Descrição da Etapa 1 (2)-1.pdf>): coleta, análise exploratória, limpeza e visualização. A modelagem fica para a Parte 2.

## Situação do projeto

Há funções de coleta HTTP, conversão para Parquet, diagnóstico, tratamento, integração e gráficos, além de testes. O [notebook](notebooks/01_analise_exploratoria.ipynb) reúne a proposta, as cinco perguntas de pesquisa, os campos observados e a consulta de volume de 03/11/2026.

Ainda não foi coletada uma base completa. As duas camadas PRODES consultadas somam 3.191.027 feições globais, abaixo dos cinco milhões exigidos. DETER e PRODES têm unidades diferentes e não devem ser somados para atingir esse mínimo. As respostas da consulta estão em `reports/metadata`; não são contagens atuais do serviço.

Antes de avançar, é preciso revisar a viabilidade do tema, confirmar pelo menos três anos comparáveis e completar o dicionário de dados e a verificação das licenças. Também faltam a integração com o IBGE, a análise dos dados reais, a base tratada, as oito visualizações e o relatório final de até dez páginas.

## Como executar

Python 3.10 ou superior. Na raiz do repositório:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev,geo]'
python -m pytest -q
python -m src.notebook
```

O último comando executa o notebook com os metadados locais e salva uma cópia em `reports/notebook_executado.ipynb`, ignorada pelo Git. Não realiza coleta completa.

Para baixar um arquivo de uma URL oficial confirmada:

```bash
python -m src.coleta --url 'URL_OFICIAL' --destino data/bronze/arquivo.zip
```

O coletor repete tentativas em caso de falha e verifica URL e checksum antes de reutilizar um arquivo. A seleção dos arquivos do recorte e a paginação WFS ainda não estão implementadas.

Para converter um CSV existente, com coluna `ano`:

```bash
python -m src.conversao data/bronze/entrada.csv data/bronze/parquet --particao ano
```

As opções `--separador` e `--encoding` ajustam o formato do CSV. Códigos com zeros à esquerda exigem tipos explícitos pela função `converter(..., tipos=...)`. A função `comparar` mede tamanho e tempo de leitura de CSV e Parquet; não há benchmark com a base real.

Para converter um Shapefile, ZIP com um Shapefile ou GeoPackage local:

```bash
python -m src.geoespacial CAMINHO_ORIGEM DIRETORIO_NOVO --camada NOME_DA_CAMADA
```

A conversão preserva campos, geometrias e CRS. Não reprojeta, calcula áreas ou particiona por ano. O manifesto registra a origem, os hashes e as contagens dos lotes.

## Organização

- `data/bronze`: arquivos brutos e conversões fiéis para Parquet.
- `data/silver`: base tratada e integrada.
- `data/gold`: agregações para análise.
- `notebooks`: proposta e análise exploratória.
- `src`: funções de coleta, conversão e análise.
- `reports`: metadados das consultas e resultados do trabalho.
- `tests`: testes com dados sintéticos, usados apenas para validar o código.

Os dados e o ambiente virtual ficam fora do Git. As fontes, os limites de comparação e as pendências do dicionário estão no notebook.
