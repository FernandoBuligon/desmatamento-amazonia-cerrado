# Imagem única do cluster: Hadoop 3.4.2 (HDFS + YARN) + Spark 3.5.10 + Python 3, Java 11.
FROM apache/hadoop:3.4.2-lean AS hadoop

FROM spark:3.5.10-scala2.12-java11-python3-ubuntu
USER root
COPY --from=hadoop /opt/hadoop /opt/hadoop
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    HDFS_NAMENODE_USER=root HDFS_DATANODE_USER=root \
    YARN_RESOURCEMANAGER_USER=root YARN_NODEMANAGER_USER=root
ENV PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/spark/bin:$PATH \
    PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
# A imagem base já traz ps, curl e python3; sem apt-get (evita dependência de espelhos).
# Usuário com o mesmo UID do host, para os scripts não criarem arquivos de root no repositório.
ARG UID=1000
ARG GID=1000
RUN groupadd -o -g $GID dados && useradd -o -m -u $UID -g $GID dados
COPY spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY hdfs/conf/ /opt/hadoop/etc/hadoop/
COPY spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY spark/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh && echo "export JAVA_HOME=$JAVA_HOME" >> /opt/hadoop/etc/hadoop/hadoop-env.sh
WORKDIR /workspace
ENTRYPOINT ["/entrypoint.sh"]
