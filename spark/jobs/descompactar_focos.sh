#!/usr/bin/env bash
# Descompacta os zips anuais dos focos de calor (Bronze, intocados) para CSV em
# hdfs:///datalake/bronze_csv/focos_calor/ano=AAAA/, que o Spark lê diretamente.
# Executar no contêiner client:  bash spark/jobs/descompactar_focos.sh
set -euo pipefail
ORIGEM=/datalake/bronze/focos_calor
DESTINO=/datalake/bronze_csv/focos_calor
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
for dir in $(hdfs dfs -ls -C "$ORIGEM"); do
  ano=${dir##*=}
  zipf=$(hdfs dfs -ls -C "$dir" | grep '\.zip$')
  hdfs dfs -get -f "$zipf" "$TMP/f.zip"
  hdfs dfs -mkdir -p "$DESTINO/ano=$ano"
  python3 -c "import sys,zipfile,shutil;z=zipfile.ZipFile(sys.argv[1]);shutil.copyfileobj(z.open(z.namelist()[0]),sys.stdout.buffer,1<<20)" "$TMP/f.zip" \
    | hdfs dfs -put -f - "$DESTINO/ano=$ano/focos_$ano.csv"
  echo "$ano ok"
done
hdfs dfs -du -s -h "$DESTINO"
