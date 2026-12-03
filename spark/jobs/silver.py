"""Silver: aplica em PySpark as regras de reports/log_limpeza.csv (definidas em src/regras.py) sobre a Bronze
no HDFS e grava /datalake/silver/<tabela>/ em Parquet particionado por ano.

    spark-submit spark/jobs/silver.py            (no contêiner client, a partir de /workspace)

Saídas em reports/: validacao_silver.csv (mesmo formato de contagens_referencia.csv), regras_spark.csv
(linhas afetadas por regra e ano do arquivo), silver_nulos.csv, silver_explain.txt e silver_tempos.csv.
"""
from __future__ import annotations

import contextlib
import io
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ))
from src import regras as R  # noqa: E402

BRONZE = "hdfs:///datalake/bronze"
BRONZE_CSV = "hdfs:///datalake/bronze_csv"
SILVER = "hdfs:///datalake/silver"
REPORTS = RAIZ / "reports"
tempos: list[tuple[str, float]] = []


@contextlib.contextmanager
def cronometro(etapa: str):
    t = time.perf_counter()
    yield
    tempos.append((etapa, round(time.perf_counter() - t, 1)))
    print(f"[silver] {etapa}: {tempos[-1][1]} s", flush=True)


def norm(c) -> F.Column:
    """Igual a src/parte1_pandas.norm: maiúsculas, sem acento, só [A-Z0-9] e espaços simples."""
    c = F.translate(F.upper(c), R.ACENTOS, R.SEM_ACENTO)
    return F.trim(F.regexp_replace(F.regexp_replace(c, "[^A-Z0-9]", " "), " +", " "))


def S(*campos: tuple[str, T.DataType]) -> T.StructType:
    return T.StructType([T.StructField(n, t, True) for n, t in campos])


s, d, i = T.StringType(), T.DoubleType(), T.IntegerType()
# Schemas explícitos (StructType), na ordem das colunas dos arquivos. O nome "FID" vira id_wfs.
SCHEMA_FOCOS = S(("latitude", d), ("longitude", d), ("data_pas", s), ("satelite", s), ("pais", s), ("estado", s),
                 ("municipio", s), ("bioma", s), ("numero_dias_sem_chuva", d), ("precipitacao", d),
                 ("risco_fogo", d), ("id_area_industrial", i), ("frp", d))
SCHEMA_PRODES_AMZ = S(("id_wfs", s), ("uuid", s), ("fid", s), ("state", s), ("path_row", s), ("main_class", s),
                      ("class_name", s), ("def_cloud", s), ("julian_day", s), ("image_date", s), ("year", i),
                      ("area_km", d), ("scene_id", s), ("publish_year", s), ("source", s), ("satellite", s),
                      ("sensor", s), ("geom", s))
SCHEMA_PRODES_CER = S(("id_wfs", s), ("fid", s), ("state", s), ("path_row", s), ("main_class", s),
                      ("class_name", s), ("def_cloud", s), ("julian_day", s), ("year", i), ("area_km", d),
                      ("scene_id", s), ("publish_year", s), ("source", s), ("satellite", s), ("sensor", s),
                      ("geom", s), ("image_date", s), ("uuid", s), ("update_at", s), ("pub_date", s))
SCHEMA_DETER_AMZ = S(("id_wfs", s), ("gid", s), ("classname", s), ("quadrant", s), ("path_row", s),
                     ("view_date", s), ("sensor", s), ("satellite", s), ("areauckm", d), ("uc", s),
                     ("areamunkm", d), ("municipality", s), ("mun_geocod", s), ("uf", s), ("publish_month", s),
                     ("geom", s))
SCHEMA_DETER_CER = S(("id_wfs", s), ("gid", s), ("classname", s), ("quadrant", s), ("path_row", s),
                     ("view_date", s), ("created_date", s), ("sensor", s), ("satellite", s), ("areatotalkm", d),
                     ("areauckm", d), ("uc", s), ("areamunkm", d), ("municipality", s), ("uf", s),
                     ("st_multi", s), ("publish_month", s))


def ler_csv(spark: SparkSession, caminho: str, schema: T.StructType) -> DataFrame:
    return (spark.read.schema(schema).option("header", True).option("ignoreLeadingWhiteSpace", True)  # R01
            .option("ignoreTrailingWhiteSpace", True).option("mode", "PERMISSIVE").csv(caminho))


# ---------------------------------------------------------------- IBGE
def ibge(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    m = spark.read.option("multiLine", True).json(f"{BRONZE}/ibge_municipios/ano=2026/municipios.json")
    uf = "`regiao-imediata`.`regiao-intermediaria`.UF"
    mun = m.select(F.col("id").cast("int").alias("cod_municipio"), F.col("nome").alias("municipio"),
                   F.col(f"{uf}.sigla").alias("uf"), F.col(f"{uf}.nome").alias("uf_nome"),
                   F.col(f"{uf}.regiao.nome").alias("regiao"))
    sidra = lambda p: (spark.read.option("multiLine", True).json(p)  # noqa: E731
                       .where(F.col("D1C").rlike("^[0-9]+$")))
    censo = sidra(f"{BRONZE}/ibge_censo/ano=2022/censo_2022.json")
    area = censo.where(F.col("D2N") == "Área da unidade territorial").select(
        F.col("D1C").cast("int").alias("cod_municipio"), F.col("V").cast("double").alias("area_km2"))
    mun = mun.join(area, "cod_municipio", "left")
    pop = sidra(f"{BRONZE}/ibge_populacao/ano=*/populacao_estimada_[0-9][0-9][0-9][0-9].json").select(
        F.col("D1C").cast("int").alias("cod_municipio"), F.col("D3C").cast("int").alias("ano"),
        F.col("V").cast("double").alias("populacao"))
    p22 = censo.where(F.col("D2N") == "População residente").select(
        F.col("D1C").cast("int").alias("cod_municipio"), F.lit(2022).alias("ano"),
        F.col("V").cast("double").alias("populacao"))
    pop.unionByName(p22).createOrReplaceTempView("pop_base")
    # Transformação em Spark SQL (regra I01): 2023 interpolado entre o Censo 2022 e a estimativa de 2024.
    pop = spark.sql("""
        SELECT cod_municipio, ano, CAST(populacao AS BIGINT) AS populacao FROM pop_base WHERE populacao IS NOT NULL
        UNION ALL
        SELECT a.cod_municipio, 2023 AS ano, CAST(bround((a.populacao + b.populacao) / 2, 0) AS BIGINT)
        FROM pop_base a JOIN pop_base b ON a.cod_municipio = b.cod_municipio AND a.ano = 2022 AND b.ano = 2024
        WHERE a.populacao IS NOT NULL AND b.populacao IS NOT NULL
    """)
    return mun, pop


def chaves(spark: SparkSession, mun: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Tabelas pequenas para broadcast: nome de UF -> sigla; 'MUNICIPIO|UF' (com de-para) -> código IBGE."""
    ufs = mun.select(norm(F.col("uf_nome")).alias("uf_norm"), "uf").distinct()
    ufs = ufs.unionByName(mun.select(F.col("uf").alias("uf_norm"), "uf").distinct())
    k = mun.select(F.concat_ws("|", norm(F.col("municipio")), F.col("uf")).alias("chave"), "cod_municipio")
    de_para = spark.createDataFrame(list(R.DE_PARA_MUNICIPIOS.items()), "chave_inpe string, chave string")
    k = k.unionByName(de_para.join(k, "chave").select(F.col("chave_inpe").alias("chave"), "cod_municipio"))
    return F.broadcast(ufs), F.broadcast(k)


# ---------------------------------------------------------------- Focos
def focos(spark: SparkSession, ufs: DataFrame, chave_mun: DataFrame) -> tuple[DataFrame, DataFrame]:
    df = ler_csv(spark, f"{BRONZE_CSV}/focos_calor", SCHEMA_FOCOS).withColumnRenamed("ano", "arquivo_ano")
    sent = {c: F.when(F.col(c) == R.SENTINELA, None).otherwise(F.col(c)) for c in R.COLUNAS_SENTINELA}
    df = df.withColumns(sent)  # R02
    dominio = {  # R03
        "risco_fogo": ~F.col("risco_fogo").between(0, 1),
        "numero_dias_sem_chuva": F.col("numero_dias_sem_chuva") < 0,
        "precipitacao": F.col("precipitacao") < 0,
        "frp": F.col("frp") < 0,
    }
    coord_ok = F.coalesce(F.col("latitude").between(R.LAT_MIN, R.LAT_MAX)
                          & F.col("longitude").between(R.LON_MIN, R.LON_MAX), F.lit(False))
    df = df.withColumn("data_hora", F.to_timestamp("data_pas", "yyyy-MM-dd HH:mm:ss"))
    conta = lambda cond: F.sum(F.when(cond, 1).otherwise(0))  # noqa: E731
    estat = df.groupBy("arquivo_ano").agg(
        F.count("*").alias("bruto"),
        conta(~coord_ok).alias("R04"),
        conta(coord_ok & F.col("data_hora").isNull()).alias("R05"),
        conta(coord_ok & F.col("data_hora").isNotNull()).alias("apos_R05"),
        sum(conta(c) for c in dominio.values()).alias("R03"),
    )
    df = df.withColumns({c: F.when(cond, None).otherwise(F.col(c)) for c, cond in dominio.items()})
    df = df.where(coord_ok & F.col("data_hora").isNotNull())  # R04, R05
    df = df.dropDuplicates(R.CHAVE_FOCO)  # R06 (DataFrame API; a janela é usada em PRODES e DETER)
    df = (df.withColumn("bioma", F.coalesce("bioma", F.lit("Não informado")))  # R07
          .join(ufs, norm(F.col("estado")) == ufs.uf_norm, "left").drop("uf_norm")  # R08
          .withColumn("chave", F.concat_ws("|", norm(F.col("municipio")), F.col("uf")))
          .join(chave_mun, "chave", "left")
          .withColumn("satelite_referencia", F.col("satelite") == R.SATELITE_REFERENCIA)  # R09
          .withColumn("area_industrial", F.col("id_area_industrial") > 0)  # R10
          .withColumn("ano", F.year("data_hora")).withColumn("mes", F.month("data_hora")))
    df = df.select("data_hora", "ano", "mes", "latitude", "longitude", "satelite", "satelite_referencia", "uf",
                   "cod_municipio", "bioma", "numero_dias_sem_chuva", "precipitacao", "risco_fogo", "frp",
                   "area_industrial", "arquivo_ano")
    return df, estat


def contar_sentinela(spark: SparkSession) -> DataFrame:
    """R02 contado na leitura bruta (mesma definição do pandas: células com -999 nas 4 colunas)."""
    df = ler_csv(spark, f"{BRONZE_CSV}/focos_calor", SCHEMA_FOCOS)
    return df.groupBy(F.col("ano").alias("arquivo_ano")).agg(
        sum(F.sum(F.when(F.col(c) == R.SENTINELA, 1).otherwise(0)) for c in R.COLUNAS_SENTINELA).alias("R02"))


# ---------------------------------------------------------------- PRODES e DETER
def primeiro_por(df: DataFrame, chave: list[str]) -> DataFrame:
    """Função de janela: mantém uma linha por chave (P04, D01)."""
    w = Window.partitionBy(*chave).orderBy(F.col("id_wfs"))
    return df.withColumn("_n", F.row_number().over(w)).where("_n = 1").drop("_n")


def prodes(spark: SparkSession, ufs: DataFrame) -> tuple[DataFrame, dict]:
    cols = ["id_wfs", "uuid", "state", "main_class", "year", "area_km", "image_date", "satellite"]
    a = ler_csv(spark, f"{BRONZE}/prodes_amazonia/ano=*/*.csv", SCHEMA_PRODES_AMZ).select(cols)
    c = ler_csv(spark, f"{BRONZE}/prodes_cerrado/ano=*/*.csv", SCHEMA_PRODES_CER).select(cols)
    df = a.withColumn("bioma", F.lit("Amazônia")).unionByName(c.withColumn("bioma", F.lit("Cerrado")))
    df = df.withColumn("main_class", F.lower("main_class")).cache()  # P01
    n = {"bruto": df.count()}
    df = df.where(F.col("main_class") == "desmatamento")
    n["P01"] = n["bruto"] - df.count()
    df = df.join(ufs, norm(F.col("state")) == ufs.uf_norm, "left").drop("uf_norm")  # P02
    n["P02"] = df.where(F.col("state") != F.col("uf")).count()
    n["P03"] = df.where(~F.coalesce(F.col("area_km") > 0, F.lit(False))).count()
    df = df.where(F.col("area_km") > 0)  # P03
    antes = df.count()
    df = primeiro_por(df, ["uuid"])  # P04
    df = df.select("uuid", F.col("year").alias("ano"), "bioma", "uf", "area_km",
                   F.to_date("image_date").alias("data_imagem"), F.upper("satellite").alias("satelite"))  # P05
    final = df.count()
    n["P04"], n["P05"] = antes - final, final
    return df, n


def deter(spark: SparkSession, chave_mun: DataFrame) -> tuple[DataFrame, dict]:
    cols = ["id_wfs", "classname", "view_date", "areamunkm", "municipality", "uf"]
    a = (ler_csv(spark, f"{BRONZE}/deter_amazonia/ano=*/*.csv", SCHEMA_DETER_AMZ)
         .select(*cols, F.col("mun_geocod").cast("int").alias("mun_geocod")))
    c = (ler_csv(spark, f"{BRONZE}/deter_cerrado/ano=*/*.csv", SCHEMA_DETER_CER)
         .select(*cols, F.lit(None).cast("int").alias("mun_geocod")))
    df = a.withColumn("bioma", F.lit("Amazônia")).unionByName(c.withColumn("bioma", F.lit("Cerrado"))).cache()
    n = {"bruto": df.count()}
    chave = {"FID": "id_wfs", "classname": "classname", "view_date": "view_date",
             "municipality": "municipality", "areamunkm": "areamunkm"}
    df = primeiro_por(df, [chave[c] for c in R.CHAVE_DETER])  # D01
    apos = df.count()
    n["D01"] = n["bruto"] - apos
    df = df.where(F.col("areamunkm") > 0)  # D02
    n["D02"] = apos - df.count()
    n["D03"] = df.where(F.col("mun_geocod").isNull()).count()
    df = (df.withColumn("chave", F.concat_ws("|", norm(F.col("municipality")), F.col("uf")))  # D03
          .join(chave_mun, "chave", "left")
          .withColumn("cod_municipio", F.coalesce("mun_geocod", "cod_municipio")))
    grupos = F.create_map(*[F.lit(x) for kv in R.GRUPO_DETER.items() for x in kv])
    df = (df.withColumn("grupo", F.coalesce(grupos[F.col("classname")], F.lit("outros")))  # D04
          .withColumn("data", F.to_date("view_date")))
    df = df.select(F.col("id_wfs").alias("id_alerta"), "data", F.year("data").alias("ano"),
                   F.month("data").alias("mes"), "bioma", "uf", "cod_municipio",
                   F.col("classname").alias("classe"), "grupo", F.col("areamunkm").alias("area_km"))  # D05
    n["D04"] = n["D05"] = df.count()
    return df, n


# ---------------------------------------------------------------- validação
def validacao(df: DataFrame, nome: str) -> DataFrame:
    aggs = [F.count("*").alias("linhas")]
    aggs.append(F.round(F.sum("area_km"), 4).alias("soma_area_km") if "area_km" in df.columns
                else F.lit(None).cast("double").alias("soma_area_km"))
    aggs.append(F.sum(F.col("cod_municipio").isNull().cast("int")).alias("sem_municipio")
                if "cod_municipio" in df.columns else F.lit(None).cast("long").alias("sem_municipio"))
    aggs.append(F.sum(F.col("satelite_referencia").cast("int")).alias("focos_referencia")
                if "satelite_referencia" in df.columns else F.lit(None).cast("long").alias("focos_referencia"))
    return df.groupBy("ano").agg(*aggs).withColumn("tabela", F.lit(nome))


def nulos(df: DataFrame, nome: str) -> list[dict]:
    linha = df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).first().asDict()
    return [{"tabela": nome, "coluna": c, "nulos": v} for c, v in linha.items()]


def main() -> None:
    import pandas as pd
    spark = (SparkSession.builder.appName("silver")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .getOrCreate())
    with cronometro("ibge"):
        mun, pop = ibge(spark)
        mun.write.mode("overwrite").parquet(f"{SILVER}/municipios")
        pop.write.mode("overwrite").partitionBy("ano").parquet(f"{SILVER}/populacao")
        mun = spark.read.parquet(f"{SILVER}/municipios")
        ufs, chave_mun = chaves(spark, mun)
    with cronometro("prodes"):
        p, n_p = prodes(spark, ufs)
        p.write.mode("overwrite").partitionBy("ano").parquet(f"{SILVER}/prodes")
    with cronometro("deter"):
        dt, n_d = deter(spark, chave_mun)
        dt.write.mode("overwrite").partitionBy("ano").parquet(f"{SILVER}/deter")
    with cronometro("focos"):
        f, estat = focos(spark, ufs, chave_mun)
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            f.explain(mode="formatted")
        (REPORTS / "silver_explain.txt").write_text(buf.getvalue(), encoding="utf-8")
        f.repartition("ano").write.mode("overwrite").partitionBy("ano").parquet(f"{SILVER}/focos")
    with cronometro("focos_regras"):
        estat = estat.join(contar_sentinela(spark), "arquivo_ano").toPandas()
        fs = spark.read.parquet(f"{SILVER}/focos")
        por_arq = fs.groupBy("arquivo_ano").agg(
            F.count("*").alias("final"),
            F.sum(F.when(F.col("bioma") == "Não informado", 1).otherwise(0)).alias("R07"),
            F.sum(F.col("cod_municipio").isNull().cast("int")).alias("R08"),
            F.sum((~F.col("satelite_referencia")).cast("int")).alias("R09"),
            F.sum(F.col("area_industrial").cast("int")).alias("R10")).toPandas()
        estat = estat.merge(por_arq, on="arquivo_ano")
        estat["R06"] = estat["apos_R05"] - estat["final"]
    with cronometro("validacao"):
        tabs = {"focos": fs, "prodes": spark.read.parquet(f"{SILVER}/prodes"),
                "deter": spark.read.parquet(f"{SILVER}/deter")}
        val = pd.concat([validacao(df, nome).toPandas() for nome, df in tabs.items()])
        val = val[["tabela", "ano", "linhas", "soma_area_km", "sem_municipio", "focos_referencia"]]
        val.sort_values(["tabela", "ano"]).to_csv(REPORTS / "validacao_silver.csv", index=False)
        pd.DataFrame([r for nome, df in tabs.items() for r in nulos(df, nome)]).to_csv(
            REPORTS / "silver_nulos.csv", index=False)
        linhas = []
        for _, r in estat.sort_values("arquivo_ano").iterrows():
            for regra in ["R02", "R03", "R04", "R05", "R06", "R07", "R08", "R09", "R10"]:
                linhas.append({"regra": regra, "arquivo_ano": int(r.arquivo_ano), "linhas_afetadas": int(r[regra])})
        for n in (n_p, n_d):
            linhas += [{"regra": k, "arquivo_ano": "todos", "linhas_afetadas": v} for k, v in n.items()
                       if k != "bruto"]
        pd.DataFrame(linhas).to_csv(REPORTS / "regras_spark.csv", index=False)
        estat.to_csv(REPORTS / "silver_focos_por_arquivo.csv", index=False)
    pd.DataFrame(tempos, columns=["etapa", "segundos"]).to_csv(REPORTS / "silver_tempos.csv", index=False)
    print(val.groupby("tabela").linhas.sum().to_dict())
    print("app:", spark.sparkContext.applicationId)
    spark.stop()


if __name__ == "__main__":
    main()
