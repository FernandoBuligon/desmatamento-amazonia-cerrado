from unittest.mock import Mock, patch
import requests
import pytest
from src.coleta import download

def response(blocks, length):
    r=Mock(); r.__enter__=Mock(return_value=r); r.__exit__=Mock(return_value=False)
    r.headers={'Content-Length':str(length)}; r.iter_content.return_value=blocks
    return r

def test_retry_existing(tmp_path):
    s=Mock(); s.get.side_effect=[requests.ConnectionError(),response([b'abc'],3)]
    with patch('src.coleta.time.sleep'): info=download('https://example.org',tmp_path/'a',session=s)
    assert s.get.call_count==2
    assert download('https://example.org',tmp_path/'a',session=s)==info
    assert s.get.call_count==2

def test_interrompido(tmp_path):
    s=Mock(); s.get.return_value=response([b'a'],3)
    with pytest.raises(IOError): download('https://example.org',tmp_path/'a',tentativas=1,session=s)
    assert not (tmp_path/'a').exists() and not (tmp_path/'a.part').exists()
