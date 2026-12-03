"""Executa warehouse/consultas.sql no catálogo `dw` e grava cada resultado em reports/consultas_gold/qNN.csv,
com o tempo de cada consulta em reports/consultas_gold/tempos.csv.

    spark-submit spark/jobs/consultas_gold.py
"""
import re
import sys
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RAIZ / "spark/jobs"))
from gold import sessao  # noqa: E402

import pandas as pd  # noqa: E402


def consultas(caminho: Path) -> dict[str, tuple[str, str]]:
    """{'Q01': (título, sql)} a partir dos blocos '-- QNN: título'."""
    texto = caminho.read_text(encoding="utf-8")
    blocos = re.split(r"^-- (Q\d\d): (.*)$", texto, flags=re.M)[1:]
    return {blocos[i]: (blocos[i + 1].strip(), blocos[i + 2].strip().rstrip(";"))
            for i in range(0, len(blocos), 3)}


def main() -> None:
    # Uso: consultas_gold.py [banco] — "dw" (Gold completa) ou "dwn" (recorte D6, igual ao carregado na nuvem)
    banco = sys.argv[1] if len(sys.argv) > 1 else "dw"
    spark = sessao()
    saida = RAIZ / ("reports/consultas_gold" if banco == "dw" else "reports/consultas_spark_recorte")
    saida.mkdir(parents=True, exist_ok=True)
    tempos = []
    for q, (titulo, sql) in consultas(RAIZ / "warehouse/consultas.sql").items():
        t = time.perf_counter()
        df = spark.sql(sql.replace("dw.", f"{banco}.")).toPandas()
        seg = round(time.perf_counter() - t, 3)
        df.to_csv(saida / f"{q.lower()}.csv", index=False)
        tempos.append({"consulta": q, "titulo": titulo, "linhas": len(df), "segundos": seg})
        print(f"{q} {len(df):>5} linhas {seg:>6.2f} s  {titulo}", flush=True)
    pd.DataFrame(tempos).to_csv(saida / "tempos.csv", index=False)
    spark.stop()


if __name__ == "__main__":
    main()
