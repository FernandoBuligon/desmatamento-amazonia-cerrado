"""Testa o acesso ao Supabase (PostgreSQL) e ao MongoDB Atlas com as credenciais do .env.

    python src/testar_conexoes.py

Mede a latência de uma consulta trivial (SELECT 1 / ping) e grava o resultado em
reports/metadata/conexoes_nuvem.json, sem credenciais.
"""
import json
import os
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent


def carregar_env(caminho=RAIZ / ".env"):
    if not caminho.exists():
        raise SystemExit("Crie o arquivo .env a partir de .env.example")
    for linha in caminho.read_text(encoding="utf-8").splitlines():
        if linha.strip() and not linha.startswith("#") and "=" in linha:
            chave, valor = linha.split("=", 1)
            os.environ.setdefault(chave.strip(), valor.strip())


def latencias(func, n=5):
    tempos = []
    for _ in range(n):
        t = time.perf_counter()
        func()
        tempos.append((time.perf_counter() - t) * 1000)
    return dict(primeira_ms=round(tempos[0], 1), mediana_ms=round(statistics.median(tempos[1:]), 1))


def supabase():
    import psycopg
    with psycopg.connect(os.environ["SUPABASE_DB_URL"], connect_timeout=15) as con:
        versao = con.execute("select version()").fetchone()[0]
        return dict(ok=True, versao=versao.split(",")[0], **latencias(lambda: con.execute("select 1").fetchone()))


def mongodb():
    from pymongo import MongoClient
    cli = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=15000)
    try:
        versao = cli.server_info()["version"]
        return dict(ok=True, versao=versao, **latencias(lambda: cli.admin.command("ping")))
    finally:
        cli.close()


def main():
    carregar_env()
    resultado = dict(data=datetime.now(timezone.utc).isoformat())
    for nome, teste in [("supabase", supabase), ("mongodb_atlas", mongodb)]:
        try:
            resultado[nome] = teste()
        except Exception as e:  # registra a falha como resultado
            resultado[nome] = dict(ok=False, erro=f"{type(e).__name__}: {str(e)[:200]}")
        print(nome, resultado[nome])
    destino = RAIZ / "reports/metadata/conexoes_nuvem.json"
    destino.write_text(json.dumps(resultado, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
