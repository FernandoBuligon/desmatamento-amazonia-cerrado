"""Acrescenta a benchmarks/resultados.csv as colunas mínimas do enunciado (tecnologia, formato, fracao_dados,
executores, tempo_s) e registra a falha da primeira carga do MongoDB (cota do M0). Idempotente.

    python benchmarks/padronizar.py
"""
from pathlib import Path

import pandas as pd

ARQ = Path(__file__).with_name("resultados.csv")
FALHA = {"experimento": "E10", "variante": "mongodb_insert_many", "parametro": "carga completa do recorte D6",
         "repeticao": 1, "segundos": None, "linhas_entrada": 949768, "bytes_entrada": None, "linhas_saida": None,
         "motor": "mongodb", "ambiente": "cliente local; Atlas M0", "data_hora_utc": "2026-12-03T15:20:00+00:00",
         "app_id": "", "observacao": "FALHA: cota de armazenamento excedida (512 MB do M0) na 1ª versão do modelo "
                                     "de documentos; escritas bloqueadas pelo Atlas. Modelo enxugado e recarregado."}


def formato(r) -> str:
    if r.experimento == "E3":
        return {"csv": "csv", "parquet_sem_particao": "parquet", "parquet_particionado_ano": "parquet_particionado"}[r.variante]
    if r.experimento in ("E1", "E2"):
        return "csv"
    if r.experimento in ("E5", "E6"):
        return "parquet"
    if r.experimento == "E9":
        return {"spark_sql": "parquet", "supabase": "postgres", "mongodb": "documento"}[r.variante]
    if r.experimento == "E10":
        return "postgres" if r.motor == "postgresql" else "documento"
    return ""


def main() -> None:
    r = pd.read_csv(ARQ)
    if not (r.observacao.fillna("").str.contains("cota de armazenamento")).any():
        r = pd.concat([r, pd.DataFrame([FALHA])], ignore_index=True)
    r["tecnologia"] = r.variante
    r["formato"] = r.apply(formato, axis=1)
    r["fracao_dados"] = [p if e == "E1" else ("recorte" if e in ("E9", "E10") else "1.0")
                         for e, p in zip(r.experimento, r.parametro)]
    exec_padrao = {"spark_yarn": 4, "pandas": 1}
    r["executores"] = [int(p) if e == "E2" else exec_padrao.get(m, "–")
                       for e, p, m in zip(r.experimento, r.parametro, r.motor)]
    r["tempo_s"] = r.segundos.where(r.segundos.notna(), "falha")
    base = ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "repeticao", "tempo_s"]
    r = r[base + [c for c in r.columns if c not in base]]
    r.to_csv(ARQ, index=False)
    print(r.groupby("experimento").size().to_dict(), "| falhas:", r.observacao.fillna("").str.startswith("FALHA").sum())


if __name__ == "__main__":
    main()
