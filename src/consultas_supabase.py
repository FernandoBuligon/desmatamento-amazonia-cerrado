"""Executa supabase/consultas.sql com o usuário somente leitura e grava os resultados em
reports/consultas_supabase/qNN.csv; grava EXPLAIN ANALYZE de Q03, Q05 e Q06 em reports/consultas_supabase/.

    python src/consultas_supabase.py
"""
import os
import re
import sys
import time
from pathlib import Path

import pandas as pd
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.testar_conexoes import RAIZ, carregar_env  # noqa: E402

EXPLAIN = ["Q03", "Q05", "Q06"]


def consultas(caminho: Path) -> dict[str, tuple[str, str]]:
    texto = caminho.read_text(encoding="utf-8")
    blocos = re.split(r"^-- (Q\d\d): (.*)$", texto, flags=re.M)[1:]
    return {blocos[i]: (blocos[i + 1].strip(), blocos[i + 2].strip().rstrip(";"))
            for i in range(0, len(blocos), 3)}


def main() -> None:
    carregar_env()
    saida = RAIZ / "reports/consultas_supabase"
    saida.mkdir(parents=True, exist_ok=True)
    tempos = []
    with psycopg.connect(os.environ["SUPABASE_LEITOR_URL"], connect_timeout=20) as con:
        usuario, ro = con.execute("SELECT current_user, current_setting('default_transaction_read_only')").fetchone()
        print("usuário:", usuario, "| somente leitura:", ro)
        for q, (titulo, sql) in consultas(RAIZ / "supabase/consultas.sql").items():
            t = time.perf_counter()
            cur = con.execute(sql)
            df = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
            seg = round(time.perf_counter() - t, 3)
            df.to_csv(saida / f"{q.lower()}.csv", index=False)
            tempos.append({"consulta": q, "titulo": titulo, "linhas": len(df), "segundos": seg})
            print(f"{q} {len(df):>5} linhas {seg:>6.2f} s", flush=True)
            if q in EXPLAIN:
                plano = con.execute(f"EXPLAIN (ANALYZE, BUFFERS) {sql}").fetchall()
                (saida / f"explain_{q.lower()}.txt").write_text("\n".join(r[0] for r in plano), encoding="utf-8")
        try:  # o usuário de leitura não pode escrever
            con.execute("CREATE TABLE dw.teste_escrita (x int)")
            escrita = "PERMITIDA (erro de configuração)"
        except psycopg.Error as e:
            escrita = f"bloqueada: {type(e).__name__}"
            con.rollback()
        print("tentativa de escrita:", escrita)
    pd.DataFrame(tempos).to_csv(saida / "tempos.csv", index=False)
    (saida / "usuario_leitura.txt").write_text(
        f"usuário: {usuario}\ndefault_transaction_read_only: {ro}\ntentativa de CREATE TABLE: {escrita}\n",
        encoding="utf-8")


if __name__ == "__main__":
    main()
