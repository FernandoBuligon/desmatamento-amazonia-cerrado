import re, unicodedata
import pandas as pd
def padronizar(df, tipos, justificativa):
    if not justificativa: raise ValueError('Justificativa obrigatória')
    out=df.copy(); nomes=[re.sub(r'[^a-z0-9]+','_',unicodedata.normalize('NFKD',str(c)).encode('ascii','ignore').decode().lower()).strip('_') for c in df.columns]
    if len(set(nomes))!=len(nomes): raise ValueError('Colisão de nomes')
    out.columns=nomes; log=[]
    log.append(dict(problema='nomes',decisao='snake_case',justificativa=justificativa,antes=len(df),depois=len(df),afetadas=len(df) if nomes!=list(df.columns) else 0))
    for c,t in tipos.items():
        old=out[c].copy(); out[c]=pd.to_datetime(old,errors='coerce') if t=='datetime' else old.astype(t)
        affected=int((old.astype('string').fillna('<NA>')!=out[c].astype('string').fillna('<NA>')).sum())
        log.append(dict(problema=c,decisao=f'converter {t}',justificativa=justificativa,antes=len(df),depois=len(out),afetadas=affected))
    return out,log
