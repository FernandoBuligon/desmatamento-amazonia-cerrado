"""Ingestão da camada Bronze no HDFS.

Baixa os arquivos oficiais do recorte, sem alterá-los, para data/bronze/<tema>/ano=AAAA/ e os copia para
hdfs:///datalake/bronze/<tema>/ano=AAAA/. Cada partição recebe um _ingestao.json com data de ingestão,
URL, arquivo de origem, sha256, bytes e número de registros.

Execução (dentro do contêiner client, que tem o cliente HDFS):
    docker compose exec client python3 src/ingestao.py --temas focos_calor --anos 2003-2025
    docker compose exec client python3 src/ingestao.py --temas prodes_cerrado deter_amazonia --anos 2020-2025
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import subprocess
import sys
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.coleta import checksum, download, save_json  # noqa: E402

LOG = logging.getLogger("ingestao")
RAIZ = Path(__file__).resolve().parent.parent
LOCAL = RAIZ / "data" / "bronze"
HDFS = "/datalake/bronze"
WFS = "https://terrabrasilis.dpi.inpe.br/geoserver/ows"
FOCOS = "https://dataserver-coids.inpe.br/queimadas/queimadas/focos/csv/anual/Brasil_todos_sats/focos_br_todos-sats_{ano}.zip"
PAGINA_WFS = 20000
csv.field_size_limit(sys.maxsize)  # geometrias WKT longas

# tema -> (camada WFS, campo de ordenação estável, filtro CQL do ano)
CAMADAS_WFS = {
    "prodes_amazonia": ("prodes-amazon-nb:yearly_deforestation_biome", "fid", "year={ano}"),
    "prodes_cerrado": ("prodes-cerrado-nb:yearly_deforestation", "fid", "year={ano}"),
    "deter_amazonia": ("deter-amz:deter_amz", "gid",
                       "view_date DURING {ano}-01-01T00:00:00Z/{ano}-12-31T23:59:59Z"),
    "deter_cerrado": ("deter-cerrado-nb:deter_cerrado", "gid",
                      "view_date DURING {ano}-01-01T00:00:00Z/{ano}-12-31T23:59:59Z"),
}
# Segunda fonte (IBGE): tema -> (URL por ano, nome do arquivo, anos disponíveis)
SIDRA = "https://apisidra.ibge.gov.br/values"
FONTES_IBGE = {
    # Divisão territorial vigente na data do acesso (código, nome, microrregião, UF, região).
    "ibge_municipios": ("https://servicodados.ibge.gov.br/api/v1/localidades/municipios",
                        "municipios.json", None),
    # Estimativas de população residente por município (tabela SIDRA 6579, variável 9324).
    "ibge_populacao": (SIDRA + "/t/6579/n6/all/v/9324/p/{ano}", "populacao_estimada_{ano}.json",
                       set(range(2001, 2022)) | {2024, 2025}),
    # Censo 2022: população residente, área territorial e densidade (tabela SIDRA 4714).
    "ibge_censo": (SIDRA + "/t/4714/n6/all/v/all/p/{ano}", "censo_{ano}.json", {2022}),
}
TEMAS = ["focos_calor", *CAMADAS_WFS, *FONTES_IBGE]


def contar_registros(arquivo: Path) -> int:
    """Registros de dados (sem cabeçalho) de um CSV ou do único CSV de um ZIP."""
    if arquivo.suffix.lower() == ".zip":
        with zipfile.ZipFile(arquivo) as z:
            nomes = [n for n in z.namelist() if n.lower().endswith(".csv")]
            if len(nomes) != 1:
                raise ValueError(f"{arquivo}: esperado 1 CSV, encontrados {nomes}")
            with z.open(nomes[0]) as f:
                return _contar(io.TextIOWrapper(f, encoding="utf-8", errors="replace", newline=""))
    if arquivo.suffix.lower() == ".json":
        dados = json.loads(arquivo.read_text(encoding="utf-8"))
        # A API SIDRA devolve o cabeçalho como primeiro elemento da lista.
        return len(dados) - 1 if dados and dados[0].get("NN") == "Nível Territorial" else len(dados)
    with arquivo.open(encoding="utf-8", errors="replace", newline="") as f:
        return _contar(f)


def _contar(texto) -> int:
    leitor = csv.reader(texto)
    next(leitor, None)
    return sum(1 for _ in leitor)


def wfs_hits(camada: str, filtro: str, session: requests.Session) -> int:
    params = dict(service="WFS", version="2.0.0", request="GetFeature", typeNames=camada,
                  resultType="hits", CQL_FILTER=filtro)
    r = session.get(WFS, params=params, timeout=(10, 120))
    r.raise_for_status()
    marcador = 'numberMatched="'
    if marcador not in r.text:
        raise ValueError(f"Resposta WFS sem numberMatched: {r.text[:300]}")
    return int(r.text.split(marcador, 1)[1].split('"', 1)[0])


def arquivos_wfs(tema: str, ano: int, session: requests.Session) -> list[tuple[str, str]]:
    """(url, nome) das páginas CSV de uma camada WFS em um ano."""
    camada, ordem, filtro = CAMADAS_WFS[tema]
    filtro = filtro.format(ano=ano)
    total = wfs_hits(camada, filtro, session)
    paginas = []
    for i, inicio in enumerate(range(0, total, PAGINA_WFS)):
        params = dict(service="WFS", version="2.0.0", request="GetFeature", typeNames=camada,
                      outputFormat="csv", sortBy=ordem, count=PAGINA_WFS, startIndex=inicio,
                      CQL_FILTER=filtro)
        paginas.append((f"{WFS}?{urlencode(params)}", f"{tema}_{ano}_p{i:03d}.csv"))
    return paginas


def hdfs(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["hdfs", "dfs", *args], check=check, capture_output=True, text=True)


def ingerir(tema: str, ano: int, session: requests.Session, enviar: bool = True) -> dict:
    particao = f"{tema}/ano={ano}"
    pasta = LOCAL / particao
    if tema == "focos_calor":
        url = FOCOS.format(ano=ano)
        alvos = [(url, Path(url).name)]
    elif tema in FONTES_IBGE:
        url, nome, anos = FONTES_IBGE[tema]
        if anos is not None and ano not in anos:
            raise ValueError(f"{tema} não tem o ano {ano}; disponíveis: {sorted(anos)}")
        alvos = [(url.format(ano=ano), nome.format(ano=ano))]
    else:
        alvos = arquivos_wfs(tema, ano, session)
    arquivos = []
    for url, nome in alvos:
        info = download(url, pasta / nome, session=session)
        registros = contar_registros(pasta / nome)
        arquivos.append(dict(arquivo_origem=nome, url=url, data_download=info["data"],
                             bytes=info["bytes"], sha256=info["sha256"], registros=registros))
        LOG.info("%s: %s registros", nome, registros)
    manifesto = dict(tema=tema, ano=ano, data_ingestao=datetime.now(timezone.utc).isoformat(),
                     caminho_hdfs=f"{HDFS}/{particao}", arquivos=arquivos,
                     registros=sum(a["registros"] for a in arquivos),
                     bytes=sum(a["bytes"] for a in arquivos))
    save_json(pasta / "_ingestao.json", manifesto)
    if enviar:
        destino = f"{HDFS}/{particao}"
        hdfs("-mkdir", "-p", destino)
        for a in arquivos:
            hdfs("-put", "-f", str(pasta / a["arquivo_origem"]), destino)
        hdfs("-put", "-f", str(pasta / "_ingestao.json"), destino)
    return manifesto


def intervalo(texto: str) -> list[int]:
    if "-" in texto:
        a, b = map(int, texto.split("-"))
        return list(range(a, b + 1))
    return [int(x) for x in texto.split(",")]


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--temas", nargs="+", choices=TEMAS, required=True)
    p.add_argument("--anos", type=intervalo, required=True, help="ex.: 2003-2025 ou 2020,2021")
    p.add_argument("--sem-hdfs", action="store_true", help="só baixa e conta, sem copiar para o HDFS")
    a = p.parse_args()
    session = requests.Session()
    resumo = []
    for tema in a.temas:
        for ano in a.anos:
            m = ingerir(tema, ano, session, enviar=not a.sem_hdfs)
            resumo.append(dict(tema=tema, ano=ano, registros=m["registros"], bytes=m["bytes"],
                               arquivos=len(m["arquivos"])))
    print(json.dumps(resumo, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
