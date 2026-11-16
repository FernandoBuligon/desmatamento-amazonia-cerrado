from pathlib import Path
import hashlib, json

def checksum(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda: f.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()

def save_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

"""HTTP com reinício seguro por arquivo; não retoma intervalos de bytes."""
from pathlib import Path
import argparse, json, time, logging
from datetime import datetime, timezone
import requests
LOG = logging.getLogger(__name__)

def download(url: str, destino: Path, tentativas: int=3, session=None):
    destino = Path(destino)
    destino.parent.mkdir(parents=True, exist_ok=True)
    meta = destino.with_suffix(destino.suffix + '.json')
    if destino.exists():
        if not meta.exists():
            raise ValueError('Arquivo existente sem metadados')
        old = json.loads(meta.read_text(encoding="utf-8"))
        if old['url'] != url or old['sha256'] != checksum(destino):
            raise ValueError('Integridade ou URL divergente')
        return old
    session = session or requests.Session()
    temp = destino.with_suffix(destino.suffix + '.part')
    for attempt in range(tentativas):
        try:
            with session.get(url, stream=True, timeout=(10, 60), headers={'Accept-Encoding': 'identity'}) as response:
                response.raise_for_status()
                with temp.open('wb') as f:
                    for block in response.iter_content(1024 * 1024):
                        f.write(block)
                expected = response.headers.get('Content-Length')
                if expected and temp.stat().st_size != int(expected):
                    raise IOError('Download incompleto')
            info = dict(url=url, data=datetime.now(timezone.utc).isoformat(), bytes=temp.stat().st_size, sha256=checksum(temp))
            temp.replace(destino)
            save_json(meta, info)
            return info
        except (requests.RequestException, OSError):
            temp.unlink(missing_ok=True)
            LOG.warning('Falha na tentativa %s', attempt + 1)
            if attempt + 1 == tentativas:
                raise
            time.sleep(2 ** attempt)
    raise ValueError('tentativas deve ser positivo')

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--url', required=True)
    p.add_argument('--destino', type=Path, required=True)
    a = p.parse_args()
    download(a.url, a.destino)

if __name__ == '__main__':
    main()
