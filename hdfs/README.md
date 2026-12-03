# Ambiente: Hadoop (HDFS + YARN) e Spark em Docker Compose

Cluster local definido em [`docker-compose.yml`](../docker-compose.yml), com uma imagem única
([`spark/Dockerfile`](../spark/Dockerfile)) para todos os nós. As configurações do Hadoop ficam em
[`hdfs/conf`](conf) e as do Spark em [`spark/spark-defaults.conf`](../spark/spark-defaults.conf).

## Versões

| Componente | Versão |
|---|---|
| Hadoop (HDFS + YARN) | 3.4.2 (imagem `apache/hadoop:3.4.2-lean`) |
| Spark | 3.5.10, Scala 2.12.18 (imagem `spark:3.5.10-scala2.12-java11-python3-ubuntu`) |
| Java | OpenJDK 11.0.33 |
| Python | 3.10.12, pandas 2.3.3, pyarrow 21.0.0 |
| Sistema dos contêineres | Ubuntu 22.04.5 |
| Docker / Compose | 29.2.1 / v2.39.4 |

## Nós

| Contêiner | Papel | Memória e núcleos |
|---|---|---|
| `namenode` | HDFS NameNode (UI: http://localhost:9870) | sem limite explícito |
| `resourcemanager` | YARN ResourceManager (UI: http://localhost:8088) | sem limite explícito |
| `worker1`, `worker2` | HDFS DataNode + YARN NodeManager no mesmo nó (localidade de dados) | limite do contêiner: 10 GiB e 7 CPUs; oferecido ao YARN: 8 GiB e 6 vcores por nó |
| `history` | Spark History Server (UI: http://localhost:18080) | sem limite explícito |
| `client` | Driver Spark (`spark-submit`, JupyterLab em http://localhost:8888) | driver: 4 GiB |

Capacidade do YARN: 16 GiB e 12 vcores no total (2 × 8 GiB / 6 vcores).
Padrão dos jobs (`spark-defaults.conf`): YARN em modo client, 4 executores × 2 núcleos × 3 GiB,
`spark.sql.shuffle.partitions = 32`, event log em `hdfs:///spark-logs`.

HDFS: replicação 2 (uma cópia em cada DataNode), blocos de 128 MiB, permissões desativadas
(ambiente local de um usuário).

## Hardware

Máquina única: Intel Core i5-14600K (20 threads), 31 GiB de RAM, SSD NVMe, Linux Mint 22.1.

**Limitação:** os dois DataNodes e os dois NodeManagers são contêineres na mesma máquina e no mesmo disco.
A replicação distribui os blocos entre os nós lógicos, mas não protege contra falha física. Nos testes
de desempenho, os ganhos de "escalar" executores são limitados pelos mesmos núcleos e pelo mesmo disco.

## Operação

```bash
docker compose up -d --build          # sobe o cluster (formata o HDFS só na primeira vez)
docker compose ps                     # estado dos serviços
docker compose exec client hdfs dfsadmin -report
docker compose exec client yarn node -list
docker compose exec client spark-submit spark/jobs/teste_fumaca.py
docker compose down                   # para (os dados do HDFS ficam nos volumes)
docker compose down -v                # para e APAGA o HDFS
```

Para não criar arquivos de root no repositório, rode os scripts como o usuário `dados` (mesmo UID do
host, definido no build por `UID`/`GID`, padrão 1000):

```bash
docker compose exec -u dados -e HADOOP_USER_NAME=root client python3 src/ingestao.py ...
```

Evidências do ambiente em [`reports/ambiente`](../reports/ambiente).
