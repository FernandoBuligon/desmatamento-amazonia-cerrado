import json
import zipfile
import geopandas as gpd
import pytest
from shapely.geometry import Point
from src.geoespacial import converter_geo
from src.auditoria import interpretar

@pytest.mark.parametrize('ext',['shp','gpkg','parquet','zip'])
def test_geo(tmp_path,ext):
    frame=gpd.GeoDataFrame({'codigo':['001','002','003'],'ano':[2020,2021,2025]},geometry=[Point(1,2),Point(3,4),None],crs='EPSG:4674')
    source=tmp_path/('input.'+ext)
    if ext=='parquet': frame.to_parquet(source)
    elif ext=='zip':
        shp=tmp_path/'shape';shp.mkdir();frame.to_file(shp/'input.shp')
        with zipfile.ZipFile(source,'w') as z:
            for p in shp.iterdir():z.write(p,p.name)
    else:frame.to_file(source)
    out=tmp_path/'out';m=converter_geo(source,out,lote=2,campo_ano='ano')
    assert m['linhas']==3 and m['anos']==[2020,2021,2025]
    parts=[gpd.read_parquet(out/p['arquivo']) for p in m['partes']]
    assert parts[0].codigo.tolist()==['001','002']
    assert parts[0].geometry.iloc[0].equals(frame.geometry.iloc[0])
    assert parts[0].crs==frame.crs and parts[-1].geometry.iloc[-1] is None
    assert m['campos']==list(frame.columns)

def test_http400():
    r=interpretar('<ExceptionReport><Exception><ExceptionText>Unknown type</ExceptionText></Exception></ExceptionReport>',400)
    assert r['http']==400 and r['erros']==['Unknown type'] and r['contagem'] is None

def test_capabilities_hits():
    assert interpretar('<WFS_Capabilities><FeatureTypeList><FeatureType><Name>a:b</Name></FeatureType></FeatureTypeList></WFS_Capabilities>')['camadas']==['a:b']
    assert interpretar('<FeatureCollection numberMatched="12"/>')['contagem']==12
    assert interpretar('<FeatureCollection numberMatched="unknown"/>')['contagem'] is None
