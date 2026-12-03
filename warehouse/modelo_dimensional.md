# Modelo dimensional da Gold (banco `dw`)

**Processo de negócio:** monitoramento da perda de vegetação nativa e do fogo no Brasil. Três eventos medidos por
produtos diferentes do INPE — focos de calor (BDQueimadas), alertas de desmatamento e degradação (DETER) e
desmatamento anual consolidado (PRODES) — integrados ao território e à população do IBGE.

O modelo é uma **constelação de fatos**: três tabelas de fatos compartilham as dimensões de bioma e faixa de área,
e as de tempo e município quando o grão permite. O PRODES não traz município (só UF e geometria), por isso o seu
grão é UF × ano.

| Fato | Grão (uma linha por…) | Linhas | Período |
|---|---|---|---|
| `fato_focos` | mês × município × bioma × satélite | 2.868.751 | 1998–2025 |
| `fato_deter` | mês × município × bioma × classe do alerta × faixa de área | 131.720 | 2016–2025 |
| `fato_prodes` | ano PRODES × UF × bioma × faixa de área | 989 | 2016–2025 |

```mermaid
erDiagram
    dim_tempo ||--o{ fato_focos : sk_tempo
    dim_municipio ||--o{ fato_focos : sk_municipio
    dim_bioma ||--o{ fato_focos : sk_bioma
    dim_satelite ||--o{ fato_focos : sk_satelite
    dim_tempo ||--o{ fato_deter : sk_tempo
    dim_municipio ||--o{ fato_deter : sk_municipio
    dim_bioma ||--o{ fato_deter : sk_bioma
    dim_classe_deter ||--o{ fato_deter : sk_classe
    dim_faixa_area ||--o{ fato_deter : sk_faixa
    dim_uf ||--o{ fato_prodes : sk_uf
    dim_bioma ||--o{ fato_prodes : sk_bioma
    dim_faixa_area ||--o{ fato_prodes : sk_faixa

    fato_focos {
        int sk_tempo FK
        int sk_municipio FK
        int sk_bioma FK
        int sk_satelite FK
        long n_focos "aditiva"
        double soma_frp "aditiva"
        long n_frp "aditiva"
        double frp_max "não aditiva"
        double soma_risco_fogo "aditiva"
        long n_risco_fogo "aditiva"
        double soma_dias_sem_chuva "aditiva"
        long n_dias_sem_chuva "aditiva"
    }
    fato_deter {
        int sk_tempo FK
        int sk_municipio FK
        int sk_bioma FK
        int sk_classe FK
        int sk_faixa FK
        long n_alertas "aditiva"
        double area_km2 "aditiva"
        double area_max_km2 "não aditiva"
    }
    fato_prodes {
        int ano "degenerada (ano PRODES ago-jul)"
        int sk_uf FK
        int sk_bioma FK
        int sk_faixa FK
        long n_poligonos "aditiva"
        double area_km2 "aditiva"
        double area_max_km2 "não aditiva"
    }
    dim_tempo {
        int sk_tempo PK "AAAAMM"
        int ano
        int mes
        string nome_mes
        int trimestre
        int semestre
        int ano_prodes
    }
    dim_municipio {
        int sk_municipio PK "-1 = não identificado"
        int cod_municipio "código IBGE"
        string municipio
        string uf
        string uf_nome
        string regiao
        double area_km2
    }
    dim_uf {
        int sk_uf PK
        string uf
        string uf_nome
        string regiao
        double area_km2
    }
    dim_bioma {
        int sk_bioma PK
        string bioma
    }
    dim_satelite {
        int sk_satelite PK
        string satelite
        boolean referencia "AQUA_M-T"
    }
    dim_classe_deter {
        int sk_classe PK
        string classe
        string grupo "desmatamento ou degradacao"
    }
    dim_faixa_area {
        int sk_faixa PK
        string faixa
        double min_km2
        double max_km2
    }
```

## Chaves e medidas

- **Chaves substitutas** inteiras e sequenciais (`row_number()` em ordem determinística) em todas as dimensões;
  `dim_tempo` usa `AAAAMM`, que também é sequencial e ordenável. `dim_municipio` tem o membro `-1` (“Não
  identificado”) para os poucos focos e alertas sem correspondência no IBGE, de modo que nenhum fato é descartado.
- **Medidas aditivas** (somam em qualquer dimensão): contagens (`n_focos`, `n_alertas`, `n_poligonos`), áreas e
  as somas auxiliares (`soma_frp`, `n_frp`, …).
- **Medidas não aditivas**: máximos (`frp_max`, `area_max_km2`), médias (FRP médio = `SUM(soma_frp)/SUM(n_frp)`,
  calculado na consulta a partir das somas) e taxas (focos por 100 mil habitantes, % do território), que só
  existem nos agregados.
- **Satélite de referência**: séries comparáveis entre anos filtram `dim_satelite.referencia = true`; somar todos
  os satélites conta o mesmo fogo várias vezes.

## Tabelas agregadas

| Tabela | Grão | Para quê |
|---|---|---|
| `agg_uf_ano` | UF × ano | focos, DETER por grupo, PRODES, população, focos por 100 mil hab., % do território |
| `agg_bioma_mes` | bioma × mês | séries mensais e sazonalidade de focos e alertas |
| `agg_municipio_ano` | município × ano | ranking (função de janela) de área DETER na UF e de focos no país, taxas por habitante |

## Decisão D4: DW na Gold × Hive sobre a Silver

O DW fica na Gold, em Parquet no HDFS, registrado como tabelas externas no metastore (Hive embutido, banco `dw`).
Consultar a Silver diretamente exigiria varrer 58,9 mi de focos a cada pergunta; a Gold resume os mesmos totais
(conferidos em `reports/gold_conferencia.csv`) em 2,9 mi de linhas e 40 MB, e o mesmo esquema estrela é levado
sem mudança ao Supabase.

## Dicionário da Gold

| Tabela.coluna | Tipo | Descrição |
|---|---|---|
| `dim_tempo.sk_tempo` | int | Chave do mês, AAAAMM |
| `dim_tempo.ano_prodes` | int | Ano PRODES do mês (agosto a julho; ago/2019 → 2020) |
| `dim_municipio.cod_municipio` | int | Código IBGE de 7 dígitos (divisão territorial vigente em 2026) |
| `dim_municipio.area_km2` | double | Área territorial do município, Censo 2022 (km²) |
| `dim_uf.area_km2` | double | Soma das áreas municipais da UF (km²) |
| `dim_bioma.bioma` | string | Bioma informado pelo INPE (focos) ou produto (PRODES/DETER Amazônia e Cerrado) |
| `dim_satelite.referencia` | boolean | Verdadeiro para AQUA_M-T, satélite de referência do INPE |
| `dim_classe_deter.grupo` | string | `desmatamento` (corte raso, vegetação, mineração) ou `degradacao` (degradação, cicatriz de queimada, corte seletivo) |
| `dim_faixa_area.faixa` | string | Faixa de área do polígono: < 0,1; 0,1–0,5; 0,5–1; 1–5; 5–25; ≥ 25 km² |
| `fato_focos.n_focos` | long | Número de detecções de focos de calor |
| `fato_focos.soma_frp` / `n_frp` | double / long | Soma e quantidade de valores de potência radiativa do fogo (MW) válidos |
| `fato_focos.frp_max` | double | Maior FRP do grupo (MW) |
| `fato_focos.soma_risco_fogo` / `n_risco_fogo` | double / long | Soma e quantidade de valores de risco de fogo (0–1) válidos |
| `fato_focos.soma_dias_sem_chuva` / `n_dias_sem_chuva` | double / long | Soma e quantidade de valores de dias sem chuva válidos |
| `fato_deter.n_alertas` | long | Número de linhas de alerta (um alerta tem uma linha por município) |
| `fato_deter.area_km2` | double | Área do alerta dentro do município (km²) |
| `fato_prodes.n_poligonos` / `area_km2` | long / double | Polígonos e área de desmatamento anual (km²) |
| `agg_uf_ano.focos_ref_por_100mil_hab` | double | Focos do satélite de referência por 100 mil habitantes |
| `agg_uf_ano.pct_territorio_prodes` | double | Área PRODES do ano como % da área da UF |
| `agg_municipio_ano.pct_area_municipio` | double | Área DETER de desmatamento do ano como % da área do município |
| `agg_municipio_ano.rank_area_deter_uf` | int | Posição do município na UF por área DETER de desmatamento no ano |
| `agg_municipio_ano.rank_focos_brasil` | int | Posição do município no país por focos do satélite de referência no ano |
