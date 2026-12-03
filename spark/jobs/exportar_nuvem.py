"""Exporta da Gold o recorte D6 (2016–2025; focos só nos biomas Amazônia e Cerrado) para:
  - data/nuvem/<tabela>.parquet (carga no Supabase e no MongoDB, feita fora do cluster);
  - banco `dwn` no catálogo do Spark (mesmo recorte, para validação cruzada e para o experimento E9).

    spark-submit spark/jobs/exportar_nuvem.py
"""
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "spark/jobs"))
from gold import sessao  # noqa: E402

import pandas as pd  # noqa: E402

RECORTE = {
    "dim_tempo": "SELECT * FROM dw.dim_tempo WHERE ano BETWEEN 2016 AND 2025",
    "dim_municipio": "SELECT * FROM dw.dim_municipio",
    "dim_uf": "SELECT * FROM dw.dim_uf",
    "dim_bioma": "SELECT * FROM dw.dim_bioma",
    "dim_satelite": "SELECT * FROM dw.dim_satelite",
    "dim_classe_deter": "SELECT * FROM dw.dim_classe_deter",
    "dim_faixa_area": "SELECT * FROM dw.dim_faixa_area",
    "fato_focos": """SELECT f.sk_tempo, f.sk_municipio, f.sk_bioma, f.sk_satelite, f.n_focos, f.soma_frp, f.n_frp,
                            f.frp_max, f.soma_risco_fogo, f.n_risco_fogo, f.soma_dias_sem_chuva, f.n_dias_sem_chuva
                     FROM dw.fato_focos f JOIN dw.dim_bioma b ON b.sk_bioma = f.sk_bioma
                     WHERE f.ano BETWEEN 2016 AND 2025 AND b.bioma IN ('Amazônia', 'Cerrado')""",
    "fato_deter": """SELECT sk_tempo, sk_municipio, sk_bioma, sk_classe, sk_faixa, n_alertas, area_km2, area_max_km2
                     FROM dw.fato_deter WHERE ano BETWEEN 2016 AND 2025""",
    "fato_prodes": "SELECT * FROM dw.fato_prodes WHERE ano BETWEEN 2016 AND 2025",
    "agg_uf_ano": "SELECT * FROM dw.agg_uf_ano WHERE ano BETWEEN 2016 AND 2025",
    "agg_bioma_mes": """SELECT * FROM dw.agg_bioma_mes
                        WHERE ano BETWEEN 2016 AND 2025 AND bioma IN ('Amazônia', 'Cerrado')""",
    "agg_municipio_ano": "SELECT * FROM dw.agg_municipio_ano WHERE ano BETWEEN 2016 AND 2025",
}


def main() -> None:
    spark = sessao()
    spark.sql("CREATE DATABASE IF NOT EXISTS dwn LOCATION 'hdfs:///datalake/gold_nuvem'")
    destino = RAIZ / "data/nuvem"
    destino.mkdir(parents=True, exist_ok=True)
    linhas = []
    for nome, sql in RECORTE.items():
        df = spark.sql(sql)
        df.write.mode("overwrite").parquet(f"hdfs:///datalake/gold_nuvem/{nome}")
        spark.sql(f"DROP TABLE IF EXISTS dwn.{nome}")
        spark.catalog.createTable(f"dwn.{nome}", path=f"hdfs:///datalake/gold_nuvem/{nome}", source="parquet")
        pdf = df.toPandas()
        pdf.to_parquet(destino / f"{nome}.parquet", index=False)
        linhas.append({"tabela": nome, "linhas": len(pdf),
                       "mb_parquet": round((destino / f"{nome}.parquet").stat().st_size / 2**20, 2)})
        print(linhas[-1], flush=True)
    pd.DataFrame(linhas).to_csv(RAIZ / "reports/nuvem_recorte.csv", index=False)
    spark.stop()


if __name__ == "__main__":
    main()
