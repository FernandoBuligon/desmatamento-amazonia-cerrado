# Testes de desempenho

Resultados brutos: [`resultados.csv`](resultados.csv), com uma linha por execução. A repetição 0 é o aquecimento
e fica fora das medianas. O detalhe de rede × servidor do E9 e do E10 está em
[`resultados_nuvem_detalhe.csv`](resultados_nuvem_detalhe.csv). A análise e os gráficos estão em
`notebooks/05_benchmarks.ipynb`.

```bash
docker compose exec -u dados -e HADOOP_USER_NAME=root -w /workspace client \
    spark-submit benchmarks/rodar_spark.py          # E1, E3, E5, E6, E9 (Spark)
python benchmarks/rodar_nuvem.py                     # E9 (Supabase, MongoDB), E10
```

## Ambiente

| Item | Valor |
|---|---|
| Máquina | 20 núcleos, 31 GiB de RAM, SSD NVMe (disco do host a ~93% de uso) |
| Cluster | Docker Compose: 2 workers (DataNode + NodeManager), cada um com 6 vcores e 8 GiB no YARN; HDFS com replicação 2 |
| Spark | 3.5.10 em YARN (modo client); 4 executores × 2 núcleos × 3 GiB; `spark.sql.shuffle.partitions = 32` |
| pandas | 2.3.3, processo único no contêiner `client` (mesma máquina) |
| Supabase | PostgreSQL 17.12, plano gratuito, região AWS us-east-2 (Ohio); latência de ida e volta de ~160 ms |
| MongoDB Atlas | M0 (gratuito), MongoDB 8.0; latência de ida e volta de ~145 ms |
| Data | 03/12/2026, à tarde (horário de Brasília) |

## Protocolo

1. **Aquecimento descartado:** cada medida começa com uma execução de aquecimento (`repeticao = 0`), que fica fora das estatísticas.
2. **5 repetições** por variante, com mediana e desvio padrão populacional.
3. **Ação forçada:** toda medida termina em `collect()`/`count()` no Spark ou na leitura completa do cursor nos bancos. A avaliação preguiçosa do Spark não fica de fora do tempo.
4. **Limpeza de cache:** `spark.catalog.clearCache()` antes de cada execução. Não foi possível limpar o cache de páginas do sistema operacional dentro dos contêineres. Por isso, as repetições medem leitura "quente", e o aquecimento mostra o efeito da primeira leitura.
5. **Rede separada do servidor (E9):** antes de cada consulta mede-se a ida e volta (`SELECT 1` ou `ping`). O tempo no servidor vem do `EXPLAIN ANALYZE` (planejamento + execução, no PostgreSQL) e do `executionTimeMillis` (MongoDB). Assim fica claro que boa parte do tempo nos bancos em nuvem é rede.
6. **Falhas são registradas**, não omitidas: a coluna `observacao` recebe `FALHA: …`. O limite por execução é de 30 min.
7. **O mesmo trabalho em todas as variantes:** mesma pergunta, mesmos dados e mesmo resultado (conferido em `reports/validacao_cruzada.csv` para o E9).

## Experimentos

O enunciado cita E1 e E9–E12, mas não define a lista (decisão D7). Esta é a interpretação adotada, reduzida pelo prazo:

| ID | Pergunta | Variantes | Dados |
|---|---|---|---|
| E1 | A partir de que volume o Spark compensa? | pandas × PySpark no YARN, frações 0,1 / 0,5 / 1,0 | Focos 2024–2025 em CSV (11,6 mi de linhas, 1,2 GB) |
| E3 | Quanto o formato pesa em disco e na leitura? | CSV × Parquet × Parquet particionado por ano | Focos 1998–2025 (58,9 mi); pergunta: focos de 2024 por bioma |
| E5 | Broadcast join ou sort-merge join? | `broadcast()` × `merge` com broadcast automático desligado | Focos (58,9 mi) × municípios (5,6 mil) |
| E6 | A Gold acelera as consultas? | Silver × Gold | Focos de referência por bioma e ano |
| E9 | Qual motor responde mais rápido às 10 consultas? | Spark SQL × Supabase × MongoDB | Recorte D6, igual nos três |
| E10 | Qual banco carrega mais rápido? | COPY (Supabase) × `insert_many` em lotes de 10 mil (MongoDB) | `fato_deter` (131.720 linhas) |

Ficaram fora desta versão: speedup por número de executores, schema explícito × inferência, poda de partição isolada, cache/persist, com × sem índices e visão materializada × fato. Eles estão registrados como limitação no relatório.
