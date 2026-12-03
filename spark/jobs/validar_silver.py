"""Validação da Silver contra a base tratada em pandas, no mesmo recorte.

Focos: só os arquivos de ANOS_REFERENCIA_FOCOS (coluna arquivo_ano); PRODES e DETER: completos.
Grava reports/validacao_silver_referencia.csv no formato de reports/contagens_referencia.csv.

    spark-submit spark/jobs/validar_silver.py
"""
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ))
sys.path.insert(0, str(RAIZ / "spark/jobs"))
from silver import SILVER, validacao  # noqa: E402
from src import regras as R  # noqa: E402

spark = SparkSession.builder.appName("validar_silver").getOrCreate()
focos = spark.read.parquet(f"{SILVER}/focos").where(F.col("arquivo_ano").isin(R.ANOS_REFERENCIA_FOCOS))
tabs = {"focos": focos, "prodes": spark.read.parquet(f"{SILVER}/prodes"),
        "deter": spark.read.parquet(f"{SILVER}/deter")}
val = None
for nome, df in tabs.items():
    v = validacao(df, nome)
    val = v if val is None else val.unionByName(v)
val = val.select("tabela", "ano", "linhas", "soma_area_km", "sem_municipio", "focos_referencia").toPandas()
val.sort_values(["tabela", "ano"]).to_csv(RAIZ / "reports/validacao_silver_referencia.csv", index=False)
print(val.groupby("tabela").linhas.sum().to_dict())
spark.stop()
