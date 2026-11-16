import pandas as pd
import pytest
from src.conversao import converter
from src.validacao import parquet

def test_roundtrip(tmp_path):
    p=tmp_path/'a.csv'; pd.DataFrame({'ano':[2020,2021,2020],'codigo':['001','002','003']}).to_csv(p,index=False)
    dest=tmp_path/'out'; assert converter(p,dest,['ano'],tipos={'codigo':'string'},lote=2)==3
    assert parquet(dest,3)==3
    assert len(list(dest.glob('ano=*')))==2
    assert pd.read_parquet(next(dest.rglob('*.parquet')))['codigo'].str.len().eq(3).all()
    with pytest.raises(ValueError): parquet(dest,4)
