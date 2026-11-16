"""Conversão local por lotes, sem reprojeção e com publicação atômica."""
from pathlib import Path
import json
import shutil
import tempfile
import zipfile
import pandas as pd
import pyarrow.parquet as pq
from .utils import checksum, save_json

def converter_geo(origem, destino, camada=None, lote=10000, campo_ano=None):
    import geopandas as gpd
    import pyogrio
    origem, destino = Path(origem).resolve(), Path(destino)
    if not origem.is_file(): raise FileNotFoundError(origem)
    if destino.exists(): raise FileExistsError(destino)
    if lote <= 0: raise ValueError('Lote deve ser positivo')
    suffix = origem.suffix.lower()
    entrada = str(origem)
    hashes = {origem.name: checksum(origem)}
    if suffix == '.zip':
        with zipfile.ZipFile(origem) as z:
            shapes = [n for n in z.namelist() if n.lower().endswith('.shp')]
        if len(shapes) != 1: raise ValueError('ZIP deve conter exatamente um Shapefile')
        entrada = '/vsizip/' + str(origem) + '/' + shapes[0]
    elif suffix == '.shp':
        hashes = {p.name: checksum(p) for p in origem.parent.glob(origem.stem + '.*') if p.is_file()}
    if suffix not in {'.zip', '.shp', '.gpkg', '.parquet'}: raise ValueError('Formato não suportado')
    if suffix == '.parquet':
        reader = pq.ParquetFile(origem)
        metadata = reader.schema_arrow.metadata or {}
        if b'geo' not in metadata: raise ValueError('Parquet sem metadados geo')
        def frames():
            # Arquivo temporário por lote permite usar a API pública GeoPandas.
            with tempfile.TemporaryDirectory() as d:
                for batch in reader.iter_batches(batch_size=lote):
                    import pyarrow as pa
                    path=Path(d)/'batch.parquet'
                    table=pa.Table.from_batches([batch]).replace_schema_metadata(metadata)
                    pq.write_table(table,path)
                    yield gpd.read_parquet(path)
    else:
        layers = pyogrio.list_layers(entrada)[:, 0].tolist()
        if camada is None:
            if len(layers) != 1: raise ValueError('Selecione explicitamente uma camada')
            camada = layers[0]
        if camada not in layers: raise ValueError('Camada inexistente')
        def frames():
            offset=0
            while True:
                frame=pyogrio.read_dataframe(entrada,layer=camada,skip_features=offset,max_features=lote)
                if frame.empty: break
                yield frame
                offset+=len(frame)
    destino.parent.mkdir(parents=True,exist_ok=True)
    stage=Path(tempfile.mkdtemp(prefix='.geo-',dir=destino.parent))
    total=0; anos=set(); parts=[]; crs=None; campos=None
    try:
        for i, frame in enumerate(frames()):
            if frame.crs is None: raise ValueError('CRS ausente; não inferir')
            current=frame.crs.to_wkt()
            if crs is not None and (crs!=current or campos!=list(frame.columns)): raise ValueError('Esquema ou CRS variável')
            crs=current; campos=list(frame.columns)
            if campo_ano:
                if campo_ano not in frame: raise ValueError('Campo de ano ausente')
                values=pd.to_numeric(frame[campo_ano],errors='raise').dropna()
                if (values % 1 != 0).any(): raise ValueError('Ano não inteiro')
                anos.update(int(v) for v in values)
            name=f'lote-{i:06d}.parquet'; frame.to_parquet(stage/name,index=False)
            parts.append({'arquivo':name,'inicio_ordinal':total,'linhas':len(frame),'sha256':checksum(stage/name)})
            total+=len(frame)
        if not parts: raise ValueError('Camada vazia')
        manifest=dict(origem=str(origem),hashes=hashes,camada=camada,crs_wkt=crs,campos=campos,linhas=total,anos=sorted(anos),partes=parts)
        save_json(stage/'manifest.json',manifest); stage.rename(destino)
        return manifest
    except Exception:
        shutil.rmtree(stage); raise

if __name__ == '__main__':
    import argparse
    p=argparse.ArgumentParser();p.add_argument('origem');p.add_argument('destino');p.add_argument('--camada');p.add_argument('--lote',type=int,default=10000);p.add_argument('--campo-ano')
    a=p.parse_args();converter_geo(a.origem,a.destino,a.camada,a.lote,a.campo_ano)
