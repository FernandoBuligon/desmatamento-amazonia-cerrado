"""Gráficos sobre tabelas previamente agregadas e revisadas."""
import matplotlib.pyplot as plt
def grafico(df, tipo, x, y, pergunta):
    if df.empty or not pergunta: raise ValueError('Dados e pergunta obrigatórios')
    if tipo not in {'line','bar','hist','box','scatter'}: raise ValueError(tipo)
    ax=df.plot(kind=tipo,x=x,y=y,title=pergunta); return ax
# Mapa exige GeoDataFrame e denominador territorial explicitamente compatível.
def mapa(gdf, numerador, denominador, pergunta):
    if (gdf[denominador]<=0).any() or gdf[denominador].isna().any(): raise ValueError('Denominador inválido')
    out=gdf.copy(); out['percentual']=100*out[numerador]/out[denominador]
    ax=out.plot(column='percentual',legend=True); ax.set_title(pergunta); return ax
