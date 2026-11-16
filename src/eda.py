"""Diagnóstico de amostras explícitas, antes da limpeza."""
import pandas as pd
def diagnostico(df, ano=None):
    num=df.select_dtypes('number'); q1=num.quantile(.25); q3=num.quantile(.75); iqr=q3-q1
    return {'linhas':len(df),'tipos':df.dtypes.astype(str).to_dict(),'memoria':df.memory_usage(deep=True).to_dict(),'ausentes':df.isna().sum().to_dict(),'duplicatas':int(df.duplicated().sum()),'cardinalidade':df.nunique().to_dict(),'estatisticas':num.describe().to_dict() if len(num.columns) else {},'iqr':((num<q1-1.5*iqr)|(num>q3+1.5*iqr)).sum().to_dict(),'z_score':((num-num.mean()).abs()/num.std()>3).sum().to_dict(),'ausentes_por_ano':df.isna().groupby(df[ano]).sum().to_dict() if ano else {}}
