import pandas as pd
import pytest
from src.validacao import esquema, conformidade
from src.integracao import integrar
from src.limpeza import padronizar

def test_esquema():
    with pytest.raises(ValueError): esquema(pd.DataFrame({'a':[1]}),{'b':'int64'})
def test_volume():
    assert not conformidade(10,[2020,2021,2022])['volume']
def test_integracao():
    f=pd.DataFrame({'codigo_municipio':['1234567','7654321']})
    _,audit=integrar(f,f.iloc[:1]); assert audit['sem_correspondencia']==1
    with pytest.raises(ValueError): integrar(f,pd.concat([f,f]))
def test_limpeza():
    f,log=padronizar(pd.DataFrame({'Data Evento':['invalida']}),{'data_evento':'datetime'},'Marcar data inválida como ausente')
    assert f.data_evento.isna().all() and log[-1]['afetadas']==1
