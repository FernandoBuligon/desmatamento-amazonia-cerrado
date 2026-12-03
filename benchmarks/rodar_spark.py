"""Experimentos executados no cluster (E1, E3, E5, E6 e a parte Spark do E9). Protocolo em benchmarks/README.md.

    spark-submit benchmarks/rodar_spark.py [E1 E3 E5 E6 E9]     (sem argumentos: todos)

Acrescenta linhas em benchmarks/resultados.csv (uma por execução, aquecimento marcado com repeticao = 0).
"""
from __future__ import annotations

import csv
import os
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "spark/jobs"))
from gold import sessao  # noqa: E402

import pandas as pd  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

REPETICOES = 5
RESULTADOS = RAIZ / "benchmarks/resultados.csv"
COLUNAS = ["experimento", "variante", "parametro", "repeticao", "segundos", "linhas_entrada", "bytes_entrada",
           "linhas_saida", "motor", "ambiente", "data_hora_utc", "app_id", "observacao"]
LOCAL = Path("/tmp/bench")
FRACOES = [0.1, 0.5, 1.0]
CSV_REF = ["hdfs:///datalake/bronze_csv/focos_calor/ano=2024/focos_2024.csv",
           "hdfs:///datalake/bronze_csv/focos_calor/ano=2025/focos_2025.csv"]


def hdfs(*args: str) -> str:
    return subprocess.run(["hdfs", "dfs", *args], check=True, capture_output=True, text=True).stdout


def bytes_hdfs(caminho: str) -> int:
    return int(hdfs("-du", "-s", caminho).split()[0])


def registrar(linhas: list[dict]) -> None:
    novo = not RESULTADOS.exists()
    # segue o cabeçalho do arquivo (benchmarks/padronizar.py acrescenta colunas); rode o padronizar depois
    campos = COLUNAS if novo else RESULTADOS.open(encoding="utf-8").readline().strip().split(",")
    with RESULTADOS.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=campos, restval="")
        if novo:
            w.writeheader()
        w.writerows(linhas)


def medir(spark, experimento: str, variante: str, parametro, func, linhas_entrada=None, bytes_entrada=None,
          motor="spark_yarn", obs="") -> float:
    """1 aquecimento (repeticao 0) + REPETICOES medições; func() executa uma ação e devolve nº de linhas de saída."""
    linhas, tempos = [], []
    for rep in range(REPETICOES + 1):
        spark.catalog.clearCache()
        t = time.perf_counter()
        try:
            saida, erro = func(), ""
        except Exception as e:  # falha registrada, não omitida
            saida, erro = None, f"FALHA: {type(e).__name__}: {str(e)[:150]}"
        seg = round(time.perf_counter() - t, 3)
        if rep:
            tempos.append(seg)
        linhas.append({"experimento": experimento, "variante": variante, "parametro": parametro, "repeticao": rep,
                       "segundos": seg, "linhas_entrada": linhas_entrada, "bytes_entrada": bytes_entrada,
                       "linhas_saida": saida, "motor": motor, "ambiente": "docker 2 workers x 6 vcores/8 GiB YARN",
                       "data_hora_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                       "app_id": spark.sparkContext.applicationId, "observacao": erro or obs})
        if erro:
            break
    registrar(linhas)
    med = statistics.median(tempos) if tempos else float("nan")
    print(f"{experimento} {variante:<28} {parametro!s:<12} mediana {med:8.2f} s "
          f"(desvio {statistics.pstdev(tempos) if len(tempos) > 1 else 0:.2f})", flush=True)
    return med


# ---------------------------------------------------------------- E1: pandas × PySpark no cluster
def e1(spark) -> None:
    LOCAL.mkdir(exist_ok=True)
    completo = LOCAL / "focos_2024_2025.csv"
    if not completo.exists():
        with completo.open("wb") as out:
            for i, c in enumerate(CSV_REF):
                dados = subprocess.run(["hdfs", "dfs", "-cat", c], check=True, capture_output=True).stdout
                out.write(dados if i == 0 else dados.split(b"\n", 1)[1])
    total = sum(1 for _ in completo.open("rb")) - 1
    for frac in FRACOES:
        n = int(total * frac)
        arq = LOCAL / f"focos_frac_{frac}.csv"
        if not arq.exists():
            with completo.open("rb") as src, arq.open("wb") as out:
                for i, linha in enumerate(src):
                    if i > n:
                        break
                    out.write(linha)
        destino = f"hdfs:///datalake/bench/e1/frac_{frac}"
        hdfs("-mkdir", "-p", destino)
        hdfs("-put", "-f", str(arq), f"{destino}/focos.csv")
        tam = arq.stat().st_size

        def com_pandas(a=arq):
            df = pd.read_csv(a, skipinitialspace=True, usecols=["data_pas", "estado", "bioma", "frp"])
            df["mes"] = df.data_pas.str[5:7]
            return len(df.groupby(["estado", "bioma", "mes"]).agg(focos=("frp", "size"), frp=("frp", "mean")))

        def com_spark(d=destino):
            df = (spark.read.option("header", True).option("ignoreLeadingWhiteSpace", True)
                  .option("ignoreTrailingWhiteSpace", True).csv(d))
            return (df.withColumn("mes", F.substring("data_pas", 6, 2))
                    .groupBy("estado", "bioma", "mes").agg(F.count("*"), F.avg(F.col("frp").cast("double")))
                    .count())

        medir(spark, "E1", "pandas", frac, com_pandas, n, tam, motor="pandas", obs="1 processo no contêiner client")
        medir(spark, "E1", "pyspark_cluster", frac, com_spark, n, tam)


# ---------------------------------------------------------------- E2: speedup por número de executores
def e2(spark) -> None:
    """Mesmo job com N executores (N vem do spark-submit --num-executors; ver benchmarks/rodar_e2.sh)."""
    n_exec = int(spark.conf.get("spark.executor.instances"))
    base = "hdfs:///datalake/bronze_csv/focos_calor"

    def job():
        df = (spark.read.option("header", True).option("ignoreLeadingWhiteSpace", True)
              .option("ignoreTrailingWhiteSpace", True).csv(base))
        return (df.groupBy("estado", "bioma", F.substring("data_pas", 1, 4).alias("ano"))
                .agg(F.count("*"), F.avg(F.col("frp").cast("double"))).count())

    job()  # sobe os executores antes de conferir quantos o YARN concedeu
    alocados = spark.sparkContext._jsc.sc().getExecutorMemoryStatus().size() - 1
    medir(spark, "E2", f"{n_exec}_executores", n_exec, job, 58856729, bytes_hdfs(base),
          obs=f"CSV completo dos focos (1998–2025); executores de 1 núcleo e 1 GiB; alocados pelo YARN: {alocados}")


# ---------------------------------------------------------------- E3: formatos
def e3(spark) -> None:
    plano = "hdfs:///datalake/bench/e3/focos_parquet_sem_particao"
    try:
        hdfs("-test", "-d", plano)
    except subprocess.CalledProcessError:
        spark.read.parquet("hdfs:///datalake/silver/focos").drop("ano").write.mode("overwrite").parquet(plano)
    csv_base = "hdfs:///datalake/bronze_csv/focos_calor"
    variantes = {
        # mesma pergunta: focos de 2024 por bioma
        "csv": (csv_base, lambda: (spark.read.option("header", True).csv(csv_base)
                                   .where(F.col("data_pas").startswith("2024")).groupBy("bioma").count().collect())),
        "parquet_sem_particao": (plano, lambda: (spark.read.parquet(plano).where(F.year("data_hora") == 2024)
                                                 .groupBy("bioma").count().collect())),
        "parquet_particionado_ano": ("hdfs:///datalake/silver/focos",
                                     lambda: (spark.read.parquet("hdfs:///datalake/silver/focos")
                                              .where(F.col("ano") == 2024).groupBy("bioma").count().collect())),
    }
    for nome, (caminho, func) in variantes.items():
        medir(spark, "E3", nome, "focos 2024 por bioma", lambda f=func: len(f()), None, bytes_hdfs(caminho),
              obs="bytes_entrada = tamanho do conjunto inteiro no HDFS (sem replicação)")


# ---------------------------------------------------------------- E5: broadcast × sort-merge
def e5(spark) -> None:
    focos = spark.read.parquet("hdfs:///datalake/silver/focos")
    mun = spark.read.parquet("hdfs:///datalake/silver/municipios")
    n = focos.count()

    def broadcast():
        return focos.join(F.broadcast(mun), "cod_municipio").groupBy("regiao").count().count()

    def sort_merge():
        return focos.join(mun.hint("merge"), "cod_municipio").groupBy("regiao").count().count()

    padrao = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    medir(spark, "E5", "broadcast_hash_join", "focos x municipios", broadcast, n)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    medir(spark, "E5", "sort_merge_join", "focos x municipios", sort_merge, n)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", padrao)


# ---------------------------------------------------------------- E6: Silver × Gold
def e6(spark) -> None:
    def silver():
        return (spark.read.parquet("hdfs:///datalake/silver/focos").where("satelite_referencia")
                .groupBy("ano", "bioma").count().count())

    def gold():
        return spark.sql("""SELECT t.ano, b.bioma, SUM(f.n_focos) FROM dw.fato_focos f
                            JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo JOIN dw.dim_bioma b ON b.sk_bioma = f.sk_bioma
                            JOIN dw.dim_satelite s ON s.sk_satelite = f.sk_satelite WHERE s.referencia
                            GROUP BY t.ano, b.bioma""").count()

    medir(spark, "E6", "silver", "focos ref. por bioma e ano", silver, 58850866,
          bytes_hdfs("hdfs:///datalake/silver/focos"))
    medir(spark, "E6", "gold", "focos ref. por bioma e ano", gold, 2868751,
          bytes_hdfs("hdfs:///datalake/gold/fato_focos"))


# ---------------------------------------------------------------- E9 (parte Spark): 10 consultas no recorte
def e9(spark) -> None:
    texto = (RAIZ / "warehouse/consultas.sql").read_text(encoding="utf-8")
    blocos = re.split(r"^-- (Q\d\d): .*$", texto, flags=re.M)[1:]
    for i in range(0, len(blocos), 2):
        q, sql = blocos[i], blocos[i + 1].strip().rstrip(";").replace("dw.", "dwn.")
        medir(spark, "E9", "spark_sql", q, lambda s=sql: len(spark.sql(s).collect()),
              obs="recorte D6 (banco dwn); tempo inclui coleta do resultado no driver")


def main() -> None:
    escolhidos = sys.argv[1:] or ["E1", "E3", "E5", "E6", "E9"]
    spark = sessao()
    for e in escolhidos:
        {"E1": e1, "E2": e2, "E3": e3, "E5": e5, "E6": e6, "E9": e9}[e](spark)
    spark.stop()


if __name__ == "__main__":
    os.environ.setdefault("HADOOP_USER_NAME", "root")
    main()
