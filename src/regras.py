"""Regras de limpeza compartilhadas entre a base tratada em pandas (Parte 1 revisada) e a Silver em PySpark.

Cada regra tem um identificador que aparece em reports/log_limpeza.csv. As duas implementações usam as mesmas
constantes daqui, para que os totais possam ser comparados linha a linha.
"""

# Normalização de nomes (municípios, UFs): maiúsculas, sem acento, só letras/dígitos separados por um espaço.
ACENTOS = "ÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇÑ"
SEM_ACENTO = "AAAAAEEEEIIIIOOOOOUUUUCN"

# R02: valor sentinela do INPE para "sem informação".
SENTINELA = -999.0
COLUNAS_SENTINELA = ["numero_dias_sem_chuva", "precipitacao", "risco_fogo", "frp"]

# R04: retângulo envolvente do território brasileiro (graus decimais, com folga de ~0,5°).
LAT_MIN, LAT_MAX = -34.0, 5.5
LON_MIN, LON_MAX = -74.5, -28.5

# R06: chave de duplicidade de um foco (mesmo ponto, mesmo horário, mesmo satélite).
CHAVE_FOCO = ["latitude", "longitude", "data_pas", "satelite"]

# D01: o FID do WFS não é único (o mesmo alerta aparece uma vez por município e há FIDs repetidos entre
# a série histórica e a atual); duplicata é a linha idêntica nestes campos.
CHAVE_DETER = ["FID", "view_date", "classname", "municipality", "areamunkm"]

# R09: satélite de referência do INPE para séries temporais comparáveis entre anos.
SATELITE_REFERENCIA = "AQUA_M-T"

# R08 / D03: nomes de municípios dos arquivos do INPE que mudaram ou têm grafia diferente no IBGE.
# Chave e valor normalizados ("NOME|UF"). Conferidos na lista de municípios do IBGE em 03/12/2026
# (Governador Edison Lobão = código 2104552, hoje Ribeirãozinho do Maranhão).
DE_PARA_MUNICIPIOS = {
    "SANTO ANTONIO DO LEVERGER|MT": "SANTO ANTONIO DE LEVERGER|MT",
    "FORTALEZA DO TABOCAO|TO": "TABOCAO|TO",
    "GOVERNADOR EDISON LOBAO|MA": "RIBEIRAOZINHO DO MARANHAO|MA",
    "SAO LUIZ|RR": "SAO LUIZ DO ANAUA|RR",
    "ACU|RN": "ASSU|RN",
    "ARES|RN": "AREZ|RN",
    "AUGUSTO SEVERO|RN": "CAMPO GRANDE|RN",
    "GRACHO CARDOSO|SE": "GRACCHO CARDOSO|SE",
    "SAO THOME DAS LETRAS|MG": "SAO TOME DAS LETRAS|MG",
    "DONA EUSEBIA|MG": "DONA EUZEBIA|MG",
    "BARAO DE MONTE ALTO|MG": "BARAO DO MONTE ALTO|MG",
    "AMPARO DE SAO FRANCISCO|SE": "AMPARO DO SAO FRANCISCO|SE",
}

# D04: agrupamento das classes do DETER.
GRUPO_DETER = {
    "DESMATAMENTO_CR": "desmatamento",
    "DESMATAMENTO_VEG": "desmatamento",
    "MINERACAO": "desmatamento",
    "DEGRADACAO": "degradacao",
    "CICATRIZ_DE_QUEIMADA": "degradacao",
    "CS_DESORDENADO": "degradacao",
    "CS_GEOMETRICO": "degradacao",
}

# Recorte de referência da comparação pandas × Spark para os focos (anos inteiros).
ANOS_REFERENCIA_FOCOS = [2024, 2025]

# Descrição das regras, usada para montar o log de limpeza.
REGRAS = {
    "R01": ("focos", "Espaços antes/depois dos números (ex.: ' 5 ')", "Remover espaços na leitura",
            "Sem isso os campos numéricos viram texto"),
    "R02": ("focos", "Valor -999 em dias sem chuva, precipitação, risco de fogo e FRP",
            "Substituir por nulo", "É o código do INPE para 'sem informação'; distorce médias"),
    "R03": ("focos", "Risco de fogo fora de [0, 1] ou dias sem chuva, precipitação e FRP negativos",
            "Substituir por nulo", "Fora do domínio documentado pelo INPE"),
    "R04": ("focos", "Coordenadas fora do retângulo do Brasil", "Remover a linha",
            "Ponto sem localização válida no país"),
    "R05": ("focos", "Data/hora da passagem ausente ou inválida", "Remover a linha",
            "Sem data o foco não entra em nenhuma análise temporal"),
    "R06": ("focos", "Duplicata exata (latitude, longitude, data/hora, satélite)", "Manter uma ocorrência",
            "Mesmo foco registrado duas vezes pelo mesmo satélite"),
    "R07": ("focos", "Bioma ausente", "Preencher com 'Não informado'", "Mantém o foco nas contagens totais"),
    "R08": ("focos", "Município sem código IBGE (nome e UF por extenso)",
            "Normalizar nome e UF, aplicar de-para de 12 nomes antigos e associar ao código IBGE; sem "
            "correspondência fica nulo", "Permite integrar com população e área do IBGE"),
    "R09": ("focos", "Vários satélites detectam o mesmo fogo",
            "Marcar satelite_referencia (AQUA_M-T); manter todos", "Séries comparáveis entre anos usam só o "
            "satélite de referência; o total de detecções continua disponível"),
    "R10": ("focos", "Foco em área industrial (id_area_industrial > 0)", "Marcar area_industrial; manter",
            "Pode ser fonte de calor que não é queimada"),
    "P01": ("prodes", "Classe principal com grafias diferentes (desmatamento/DESMATAMENTO)",
            "Padronizar em minúsculas e manter só 'desmatamento'", "Unifica as duas fontes"),
    "P02": ("prodes", "UF por extenso no Cerrado e por sigla na Amazônia", "Converter para sigla",
            "Chave comum com o IBGE"),
    "P03": ("prodes", "Área nula ou ≤ 0 km²", "Remover a linha", "Polígono sem área não é desmatamento"),
    "P04": ("prodes", "Polígono repetido (mesmo uuid)", "Manter uma ocorrência", "Evita somar área duas vezes"),
    "P05": ("prodes", "Geometria WKT ocupa ~90% do arquivo", "Remover da Silver (fica na Bronze)",
            "Análises são por UF e ano"),
    "D01": ("deter", "Linha repetida (mesmo FID, data, classe, município e área); o FID sozinho não é único",
            "Manter uma ocorrência", "Evita somar área duas vezes sem descartar alertas distintos"),
    "D02": ("deter", "Área no município nula ou ≤ 0 km²", "Remover a linha", "Alerta sem área"),
    "D03": ("deter", "Cerrado sem código IBGE do município", "Associar por nome normalizado + UF",
            "Chave comum com o IBGE"),
    "D04": ("deter", "Sete classes de alerta", "Agrupar em desmatamento e degradação",
            "Separar perda total de vegetação de degradação"),
    "D05": ("deter", "Geometria WKT", "Remover da Silver (fica na Bronze)", "Análises são por município e mês"),
    "I01": ("ibge", "Estimativa de população ausente em 2022 e 2023",
            "2022 = Censo; 2023 = interpolação linear entre 2022 e 2024", "Taxas por habitante em todos os anos"),
}
