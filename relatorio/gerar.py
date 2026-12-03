"""Gera relatorio/relatorio.pdf a partir de relatorio/relatorio.html, preenchendo os números do E10 com
benchmarks/resultados.csv.   python relatorio/gerar.py"""
from pathlib import Path

import pandas as pd
from weasyprint import HTML

AQUI = Path(__file__).parent
r = pd.read_csv(AQUI.parent / "benchmarks/resultados.csv")
e10 = r[(r.experimento == "E10") & (r.repeticao > 0)].groupby("variante").segundos.median()
sup, mongo = e10["supabase_copy"], e10["mongodb_insert_many"]
br = lambda x, d: f"{x:.{d}f}".replace(".", ",")  # noqa: E731
html = (AQUI / "relatorio.html").read_text(encoding="utf-8")
for k, v in {"E10_SUP": br(sup, 1), "E10_MONGO": br(mongo, 0), "E10_RAZAO": br(mongo / sup, 0)}.items():
    html = html.replace(f"%%{k}%%", v)
assert "%%" not in html
doc = HTML(string=html, base_url=str(AQUI)).render()
doc.write_pdf(AQUI / "relatorio.pdf")
print(f"relatorio.pdf: {len(doc.pages)} páginas; E10 supabase {sup:.2f} s, mongodb {mongo:.1f} s")
