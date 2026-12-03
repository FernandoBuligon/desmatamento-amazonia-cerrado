"""Validação cruzada: compara, consulta a consulta, os resultados do Spark SQL (recorte D6), do Supabase e do
MongoDB. Grava reports/validacao_cruzada.csv (uma linha por consulta e motor).

    python src/comparar_consultas.py

Duas tabelas são iguais quando têm as mesmas linhas (ordenadas pelas colunas de texto e inteiras) e as colunas
numéricas diferem no máximo uma unidade na última casa decimal (efeito de arredondamento).
"""
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parent.parent
MOTORES = {"spark": "reports/consultas_spark_recorte", "supabase": "reports/consultas_supabase",
           "mongodb": "reports/consultas_mongodb"}


def normalizar(df: pd.DataFrame) -> pd.DataFrame:
    chave = [c for c in df.columns if df[c].dtype == object or pd.api.types.is_integer_dtype(df[c])]
    return df.sort_values(chave).reset_index(drop=True) if chave else df


def casas(s: pd.Series) -> int:
    """Casas decimais usadas na coluna (para a tolerância de arredondamento)."""
    v = s.dropna().astype(float)
    for n in range(0, 7):
        if np.allclose(v, v.round(n)):
            return n
    return 6


def comparar(a: pd.DataFrame, b: pd.DataFrame) -> tuple[bool, str]:
    if list(a.columns) != list(b.columns):
        return False, f"colunas diferentes: {list(a.columns)} × {list(b.columns)}"
    if len(a) != len(b):
        return False, f"linhas: {len(a)} × {len(b)}"
    a, b = normalizar(a), normalizar(b)
    maior = 0.0
    for c in a.columns:
        if pd.api.types.is_numeric_dtype(a[c]) and pd.api.types.is_numeric_dtype(b[c]):
            if not (a[c].isna() == b[c].isna()).all():
                return False, f"coluna {c}: nulos em posições diferentes"
            d = float(np.nanmax(np.abs(a[c].astype(float) - b[c].astype(float)))) if a[c].notna().any() else 0.0
            tol = 1.01 * 10 ** -casas(a[c])  # uma unidade na última casa (arredondamento metade-par × metade-cima)
            if d > tol:
                return False, f"coluna {c}: diferença máx. {d:.4g} > {tol:.3g}"
            maior = max(maior, d)
        elif not (a[c].astype(str) == b[c].astype(str)).all():
            return False, f"coluna {c}: textos diferentes"
    return True, f"iguais (maior diferença numérica {maior:.4g})"


def main() -> None:
    linhas = []
    for n in range(1, 11):
        base = RAIZ / MOTORES["spark"] / f"q{n:02d}.csv"
        ref = pd.read_csv(base)
        for motor in ["supabase", "mongodb"]:
            arq = RAIZ / MOTORES[motor] / f"q{n:02d}.csv"
            if not arq.exists():
                linhas.append({"consulta": f"Q{n:02d}", "motor": motor, "igual_ao_spark": None, "detalhe": "sem resultado"})
                continue
            ok, det = comparar(ref, pd.read_csv(arq))
            linhas.append({"consulta": f"Q{n:02d}", "motor": motor, "igual_ao_spark": ok, "detalhe": det})
    df = pd.DataFrame(linhas)
    df.to_csv(RAIZ / "reports/validacao_cruzada.csv", index=False)
    print(df.to_string(index=False))


if __name__ == "__main__":
    main()
