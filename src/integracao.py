def integrar(fatos, municipios, chave='codigo_municipio'):
    for df in (fatos,municipios):
        if not df[chave].astype('string').str.fullmatch(r'[0-9]{7}').fillna(False).all(): raise ValueError('Código municipal inválido')
    if municipios[chave].duplicated().any(): raise ValueError('Dimensão não única')
    result=fatos.merge(municipios,on=chave,how='left',validate='many_to_one',indicator=True)
    return result, {'sem_correspondencia':int((result['_merge']=='left_only').sum()),'antes':len(fatos),'depois':len(result)}
