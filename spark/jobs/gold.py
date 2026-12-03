"""Gold: data warehouse dimensional (constelação de fatos) a partir da Silver, registrado no catálogo (banco `dw`).

    spark-submit spark/jobs/gold.py

Dimensões: dim_tempo (mês), dim_municipio (geográfica), dim_uf, dim_bioma, dim_satelite, dim_classe_deter,
dim_faixa_area. Fatos: fato_focos, fato_deter, fato_prodes. Agregados: agg_uf_ano, agg_bioma_mes,
agg_municipio_ano. Grava em hdfs:///datalake/gold/<tabela> e registra cada tabela como externa no metastore.
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ))
from src import regras as R  # noqa: E402

SILVER = "hdfs:///datalake/silver"
GOLD = "hdfs:///datalake/gold"
FAIXAS = [("< 0,1 km²", 0.0, 0.1), ("0,1–0,5 km²", 0.1, 0.5), ("0,5–1 km²", 0.5, 1.0), ("1–5 km²", 1.0, 5.0),
          ("5–25 km²", 5.0, 25.0), ("≥ 25 km²", 25.0, 1e9)]
MESES = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho", "agosto", "setembro", "outubro",
         "novembro", "dezembro"]


def sessao() -> SparkSession:
    return (SparkSession.builder.appName("gold").enableHiveSupport()
            .config("spark.sql.warehouse.dir", "hdfs:///datalake/warehouse")
            .config("javax.jdo.option.ConnectionURL",
                    f"jdbc:derby:;databaseName={RAIZ}/.spark-metastore/metastore_db;create=true")
            .getOrCreate())


def sk(df: DataFrame, nome: str, ordem: list[str]) -> DataFrame:
    """Chave substituta sequencial (1..n) em ordem determinística."""
    return df.withColumn(nome, F.row_number().over(Window.orderBy(*ordem))).select(nome, *df.columns)


def faixa(col: str) -> F.Column:
    expr = None
    for i, (_, lo, hi) in enumerate(FAIXAS, start=1):
        cond = (F.col(col) >= lo) & (F.col(col) < hi)
        expr = F.when(cond, i) if expr is None else expr.when(cond, i)
    return expr


def gravar(spark: SparkSession, df: DataFrame, nome: str, particao: str | None = None) -> int:
    w = df.write.mode("overwrite")
    if particao:
        w = w.partitionBy(particao)
    w.parquet(f"{GOLD}/{nome}")
    spark.sql(f"DROP TABLE IF EXISTS dw.{nome}")
    spark.catalog.createTable(f"dw.{nome}", path=f"{GOLD}/{nome}", source="parquet")
    if particao:
        spark.sql(f"MSCK REPAIR TABLE dw.{nome}")
    n = spark.table(f"dw.{nome}").count()
    print(f"[gold] {nome}: {n} linhas", flush=True)
    return n


def main() -> None:
    t0 = time.perf_counter()
    spark = sessao()
    spark.sql("CREATE DATABASE IF NOT EXISTS dw LOCATION 'hdfs:///datalake/gold'")
    focos = spark.read.parquet(f"{SILVER}/focos")
    deter = spark.read.parquet(f"{SILVER}/deter")
    prodes = spark.read.parquet(f"{SILVER}/prodes")
    mun = spark.read.parquet(f"{SILVER}/municipios")
    pop = spark.read.parquet(f"{SILVER}/populacao")

    # ------------------------------------------------------------ dimensões
    anos = focos.select(F.min("ano"), F.max("ano")).first()
    meses = spark.createDataFrame([(a, m) for a in range(anos[0], anos[1] + 1) for m in range(1, 13)],
                                  "ano int, mes int")
    nome_mes = F.create_map(*[x for i, n in enumerate(MESES, 1) for x in (F.lit(i), F.lit(n))])
    dim_tempo = meses.select((F.col("ano") * 100 + F.col("mes")).alias("sk_tempo"), "ano", "mes",
                             nome_mes[F.col("mes")].alias("nome_mes"),
                             F.ceil(F.col("mes") / 3).cast("int").alias("trimestre"),
                             F.when(F.col("mes") <= 6, 1).otherwise(2).alias("semestre"),
                             # ano PRODES: agosto a julho (ex.: ago/2019–jul/2020 = 2020)
                             F.when(F.col("mes") >= 8, F.col("ano") + 1).otherwise(F.col("ano")).alias("ano_prodes"))
    dim_municipio = sk(mun, "sk_municipio", ["cod_municipio"])
    nao_id = spark.createDataFrame([(-1, -1, "Não identificado", "NI", "Não identificado", "Não identificado", None)],
                                   dim_municipio.schema)
    dim_municipio = dim_municipio.unionByName(nao_id)
    dim_uf = sk(mun.groupBy("uf", "uf_nome", "regiao").agg(F.round(F.sum("area_km2"), 3).alias("area_km2")),
                "sk_uf", ["uf"])
    biomas = (focos.select("bioma").union(deter.select("bioma")).union(prodes.select("bioma")).distinct())
    dim_bioma = sk(biomas, "sk_bioma", ["bioma"])
    dim_satelite = sk(focos.select("satelite").distinct()
                      .withColumn("referencia", F.col("satelite") == R.SATELITE_REFERENCIA), "sk_satelite",
                      ["satelite"])
    dim_classe = sk(deter.select("classe", "grupo").distinct(), "sk_classe", ["classe"])
    dim_faixa = spark.createDataFrame([(i, n, lo, hi) for i, (n, lo, hi) in enumerate(FAIXAS, 1)],
                                      "sk_faixa int, faixa string, min_km2 double, max_km2 double")

    # ------------------------------------------------------------ fatos
    mk = F.broadcast(dim_municipio.select("sk_municipio", "cod_municipio"))
    bk = F.broadcast(dim_bioma)
    fato_focos = (focos.join(mk, "cod_municipio", "left").join(bk, "bioma")
                  .join(F.broadcast(dim_satelite.select("sk_satelite", "satelite")), "satelite")
                  .withColumn("sk_municipio", F.coalesce("sk_municipio", F.lit(-1)))
                  .groupBy((F.col("ano") * 100 + F.col("mes")).alias("sk_tempo"), "sk_municipio", "sk_bioma",
                           "sk_satelite", "ano")
                  .agg(F.count("*").alias("n_focos"),
                       F.round(F.sum("frp"), 3).alias("soma_frp"), F.count("frp").alias("n_frp"),
                       F.max("frp").alias("frp_max"),
                       F.round(F.sum("risco_fogo"), 3).alias("soma_risco_fogo"),
                       F.count("risco_fogo").alias("n_risco_fogo"),
                       F.sum("numero_dias_sem_chuva").alias("soma_dias_sem_chuva"),
                       F.count("numero_dias_sem_chuva").alias("n_dias_sem_chuva")))
    fato_deter = (deter.join(mk, "cod_municipio", "left").join(bk, "bioma")
                  .join(F.broadcast(dim_classe.select("sk_classe", "classe")), "classe")
                  .withColumn("sk_municipio", F.coalesce("sk_municipio", F.lit(-1)))
                  .withColumn("sk_faixa", faixa("area_km"))
                  .groupBy((F.col("ano") * 100 + F.col("mes")).alias("sk_tempo"), "sk_municipio", "sk_bioma",
                           "sk_classe", "sk_faixa", "ano")
                  .agg(F.count("*").alias("n_alertas"), F.round(F.sum("area_km"), 4).alias("area_km2"),
                       F.max("area_km").alias("area_max_km2")))
    fato_prodes = (prodes.join(F.broadcast(dim_uf.select("sk_uf", "uf")), "uf").join(bk, "bioma")
                   .withColumn("sk_faixa", faixa("area_km"))
                   .groupBy("ano", "sk_uf", "sk_bioma", "sk_faixa")
                   .agg(F.count("*").alias("n_poligonos"), F.round(F.sum("area_km"), 4).alias("area_km2"),
                        F.max("area_km").alias("area_max_km2")))

    n = {}
    for nome, df, part in [("dim_tempo", dim_tempo, None), ("dim_municipio", dim_municipio, None),
                           ("dim_uf", dim_uf, None), ("dim_bioma", dim_bioma, None),
                           ("dim_satelite", dim_satelite, None), ("dim_classe_deter", dim_classe, None),
                           ("dim_faixa_area", dim_faixa, None), ("fato_focos", fato_focos, "ano"),
                           ("fato_deter", fato_deter, None), ("fato_prodes", fato_prodes, None)]:
        n[nome] = gravar(spark, df, nome, part)

    # ------------------------------------------------------------ agregados (Spark SQL sobre o catálogo)
    pop.createOrReplaceTempView("populacao")
    agg_uf_ano = spark.sql("""
        WITH f AS (SELECT t.ano, m.uf, SUM(f.n_focos) AS focos_total,
                          SUM(CASE WHEN s.referencia THEN f.n_focos ELSE 0 END) AS focos_referencia
                   FROM dw.fato_focos f JOIN dw.dim_tempo t USING (sk_tempo)
                   JOIN dw.dim_municipio m USING (sk_municipio) JOIN dw.dim_satelite s USING (sk_satelite)
                   GROUP BY t.ano, m.uf),
             d AS (SELECT t.ano, m.uf, SUM(d.n_alertas) AS alertas_deter,
                          SUM(CASE WHEN c.grupo = 'desmatamento' THEN d.area_km2 ELSE 0 END) AS area_deter_desmat_km2,
                          SUM(CASE WHEN c.grupo = 'degradacao' THEN d.area_km2 ELSE 0 END) AS area_deter_degrad_km2
                   FROM dw.fato_deter d JOIN dw.dim_tempo t USING (sk_tempo)
                   JOIN dw.dim_municipio m USING (sk_municipio) JOIN dw.dim_classe_deter c USING (sk_classe)
                   GROUP BY t.ano, m.uf),
             p AS (SELECT p.ano, u.uf, SUM(p.area_km2) AS area_prodes_km2
                   FROM dw.fato_prodes p JOIN dw.dim_uf u USING (sk_uf) GROUP BY p.ano, u.uf),
             h AS (SELECT p.ano, m.uf, SUM(p.populacao) AS populacao
                   FROM populacao p JOIN dw.dim_municipio m USING (cod_municipio) GROUP BY p.ano, m.uf)
        SELECT u.uf, u.uf_nome, u.regiao, f.ano, f.focos_total, f.focos_referencia,
               COALESCE(d.alertas_deter, 0) AS alertas_deter,
               ROUND(COALESCE(d.area_deter_desmat_km2, 0), 4) AS area_deter_desmat_km2,
               ROUND(COALESCE(d.area_deter_degrad_km2, 0), 4) AS area_deter_degrad_km2,
               ROUND(COALESCE(p.area_prodes_km2, 0), 4) AS area_prodes_km2,
               h.populacao, u.area_km2 AS area_uf_km2,
               ROUND(f.focos_referencia * 100000.0 / h.populacao, 3) AS focos_ref_por_100mil_hab,
               ROUND(100 * COALESCE(p.area_prodes_km2, 0) / u.area_km2, 4) AS pct_territorio_prodes
        FROM f JOIN dw.dim_uf u ON u.uf = f.uf
        LEFT JOIN d ON d.uf = f.uf AND d.ano = f.ano
        LEFT JOIN p ON p.uf = f.uf AND p.ano = f.ano
        LEFT JOIN h ON h.uf = f.uf AND h.ano = f.ano
    """)
    agg_bioma_mes = spark.sql("""
        WITH f AS (SELECT f.sk_tempo, b.bioma, SUM(f.n_focos) AS focos_total,
                          SUM(CASE WHEN s.referencia THEN f.n_focos ELSE 0 END) AS focos_referencia
                   FROM dw.fato_focos f JOIN dw.dim_bioma b USING (sk_bioma)
                   JOIN dw.dim_satelite s USING (sk_satelite) GROUP BY f.sk_tempo, b.bioma),
             d AS (SELECT d.sk_tempo, b.bioma, SUM(d.n_alertas) AS alertas_deter, SUM(d.area_km2) AS area_deter_km2
                   FROM dw.fato_deter d JOIN dw.dim_bioma b USING (sk_bioma) GROUP BY d.sk_tempo, b.bioma)
        SELECT COALESCE(f.bioma, d.bioma) AS bioma, t.ano, t.mes, t.nome_mes,
               COALESCE(f.focos_total, 0) AS focos_total, COALESCE(f.focos_referencia, 0) AS focos_referencia,
               COALESCE(d.alertas_deter, 0) AS alertas_deter, ROUND(COALESCE(d.area_deter_km2, 0), 4) AS area_deter_km2
        FROM f FULL OUTER JOIN d ON f.sk_tempo = d.sk_tempo AND f.bioma = d.bioma
        JOIN dw.dim_tempo t ON t.sk_tempo = COALESCE(f.sk_tempo, d.sk_tempo)
    """)
    # DataFrame API + funções de janela: ranking de municípios por ano.
    fm = (spark.table("dw.fato_focos").join(spark.table("dw.dim_satelite"), "sk_satelite")
          .where("referencia").groupBy("sk_municipio", "ano").agg(F.sum("n_focos").alias("focos_referencia")))
    dm = (spark.table("dw.fato_deter").join(spark.table("dw.dim_classe_deter"), "sk_classe")
          .where(F.col("grupo") == "desmatamento").groupBy("sk_municipio", "ano")
          .agg(F.round(F.sum("area_km2"), 4).alias("area_deter_desmat_km2")))
    w_uf = Window.partitionBy("uf", "ano").orderBy(F.desc("area_deter_desmat_km2"))
    w_br = Window.partitionBy("ano").orderBy(F.desc("focos_referencia"))
    agg_mun = (fm.join(dm, ["sk_municipio", "ano"], "full")
               .join(spark.table("dw.dim_municipio"), "sk_municipio").where("sk_municipio > 0")
               .join(pop, ["cod_municipio", "ano"], "left")
               .fillna(0, ["focos_referencia", "area_deter_desmat_km2"])
               .withColumn("pct_area_municipio", F.round(100 * F.col("area_deter_desmat_km2") / F.col("area_km2"), 4))
               .withColumn("focos_ref_por_100mil_hab",
                           F.round(F.col("focos_referencia") * 100000.0 / F.col("populacao"), 3))
               .withColumn("rank_area_deter_uf", F.rank().over(w_uf))
               .withColumn("rank_focos_brasil", F.rank().over(w_br))
               .select("cod_municipio", "municipio", "uf", "regiao", "ano", "focos_referencia",
                       "area_deter_desmat_km2", "pct_area_municipio", "populacao", "focos_ref_por_100mil_hab",
                       "rank_area_deter_uf", "rank_focos_brasil"))
    for nome, df in [("agg_uf_ano", agg_uf_ano), ("agg_bioma_mes", agg_bioma_mes), ("agg_municipio_ano", agg_mun)]:
        n[nome] = gravar(spark, df, nome)

    import pandas as pd
    pd.DataFrame(list(n.items()), columns=["tabela", "linhas"]).to_csv(RAIZ / "reports/gold_tabelas.csv", index=False)
    # Conferência: totais da Gold = totais da Silver.
    conf = spark.sql("""
        SELECT 'focos' AS tabela, (SELECT SUM(n_focos) FROM dw.fato_focos) AS gold,
               (SELECT COUNT(*) FROM parquet.`hdfs:///datalake/silver/focos`) AS silver
        UNION ALL SELECT 'deter_area', (SELECT ROUND(SUM(area_km2), 2) FROM dw.fato_deter),
               (SELECT ROUND(SUM(area_km), 2) FROM parquet.`hdfs:///datalake/silver/deter`)
        UNION ALL SELECT 'prodes_area', (SELECT ROUND(SUM(area_km2), 2) FROM dw.fato_prodes),
               (SELECT ROUND(SUM(area_km), 2) FROM parquet.`hdfs:///datalake/silver/prodes`)
    """).toPandas()
    conf.to_csv(RAIZ / "reports/gold_conferencia.csv", index=False)
    print(conf.to_string(index=False))
    print(f"[gold] total {time.perf_counter() - t0:.0f} s; app {spark.sparkContext.applicationId}")
    spark.stop()


if __name__ == "__main__":
    main()
