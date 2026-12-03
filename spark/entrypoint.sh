#!/usr/bin/env bash
# Papel do contêiner: namenode | worker | resourcemanager | history | client
set -euo pipefail
case "${1:-client}" in
  namenode)
    if [ ! -d /data/namenode/current ]; then
      hdfs namenode -format -nonInteractive -force -clusterId desmatamento
    fi
    exec hdfs namenode ;;
  worker)
    # DataNode e NodeManager no mesmo nó, para localidade de dados.
    hdfs --daemon start datanode
    exec yarn nodemanager ;;
  resourcemanager)
    exec yarn resourcemanager ;;
  history)
    until hdfs dfs -mkdir -p /spark-logs 2>/dev/null; do sleep 3; done
    exec /opt/spark/bin/spark-class org.apache.spark.deploy.history.HistoryServer ;;
  client)
    exec jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root \
      --ServerApp.token="${JUPYTER_TOKEN:-desmatamento}" --notebook-dir=/workspace ;;
  *) exec "$@" ;;
esac
