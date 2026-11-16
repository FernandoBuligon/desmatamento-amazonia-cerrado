"""CSV em lotes; vetores via extra geo, preservando CRS em GeoParquet."""
from pathlib import Path
import argparse, time
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
from .utils import save_json
def converter(origem, destino, particoes=(), separador=',', encoding='utf-8', tipos=None, lote=50000):
    origem, destino = Path(origem), Path(destino)
    if destino.exists(): raise FileExistsError(destino)
    total=0
    if origem.suffix.lower() != '.csv':
        if particoes: raise ValueError('Particionamento geoespacial por atributo ainda não suportado')
        from .geoespacial import converter_geo
        return converter_geo(origem, destino, lote=lote)['linhas']
    destino.mkdir(parents=True)
    for i, frame in enumerate(pd.read_csv(origem, sep=separador, encoding=encoding, dtype=tipos, chunksize=lote)):
        table=pa.Table.from_pandas(frame,preserve_index=False)
        ds.write_dataset(table,destino,format='parquet',partitioning=list(particoes) or None,partitioning_flavor='hive' if particoes else None,basename_template=f'lote-{i}-{{i}}.parquet',existing_data_behavior='overwrite_or_ignore')
        total+=len(frame)
    save_json(destino/'manifest.json',dict(origem=str(origem),linhas=total,particoes=particoes))
    return total
def comparar(csv, parquet):
    result={}
    for nome, leitura in [('csv',lambda:pd.read_csv(csv)),('parquet',lambda:ds.dataset(parquet,format='parquet',exclude_invalid_files=True).to_table())]:
        start=time.perf_counter(); obj=leitura(); result[nome]={'segundos':time.perf_counter()-start,'linhas':len(obj)}
    result['csv']['bytes']=Path(csv).stat().st_size
    result['parquet']['bytes']=sum(p.stat().st_size for p in Path(parquet).rglob('*.parquet'))
    return result
if __name__ == '__main__':
    p=argparse.ArgumentParser(); p.add_argument('origem'); p.add_argument('destino'); p.add_argument('--particao',action='append',default=[]); p.add_argument('--separador',default=','); p.add_argument('--encoding',default='utf-8'); a=p.parse_args()
    converter(a.origem,a.destino,a.particao,a.separador,a.encoding)
