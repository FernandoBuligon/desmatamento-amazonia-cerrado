from pathlib import Path
import pyarrow.dataset as ds
import pyarrow.parquet as pq
def esquema(frame, obrigatorias):
    for coluna, tipo in obrigatorias.items():
        if coluna not in frame or str(frame[coluna].dtype)!=tipo: raise ValueError(f'Esquema inválido: {coluna}')
def parquet(path, esperado=None):
    files=list(Path(path).rglob('*.parquet'))
    if not files: raise FileNotFoundError(path)
    n=0
    for f in files:
        reader=pq.ParquetFile(f)
        for batch in reader.iter_batches(): n+=batch.num_rows
    if esperado is not None and n!=esperado: raise ValueError('Contagens divergentes')
    return n
def conformidade(n, anos):
    anos=set(anos)
    return {'volume':n>=5000000,'cobertura':any({a,a+1,a+2}<=anos for a in anos if a+2<2026)}
