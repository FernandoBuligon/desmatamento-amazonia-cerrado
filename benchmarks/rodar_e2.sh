#!/usr/bin/env bash
# E2: speedup por número de executores (1, 2, 4, 6; 1 núcleo e 1 GiB cada, o que cabe no YARN: 2 nós x 8 GiB),
# cada configuração em um spark-submit próprio.
# Executar no contêiner client a partir de /workspace:  bash benchmarks/rodar_e2.sh
set -euo pipefail
for n in 1 2 4 6; do
  spark-submit --num-executors "$n" --executor-cores 1 --executor-memory 1g \
    --conf spark.dynamicAllocation.enabled=false --conf spark.app.name="benchmark_e2_${n}" \
    benchmarks/rodar_spark.py E2
done
