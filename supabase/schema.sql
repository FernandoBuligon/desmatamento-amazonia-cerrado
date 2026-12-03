-- Esquema do DW no Supabase (PostgreSQL 17): mesmo modelo da Gold, recorte D6 (2016–2025; focos nos biomas
-- Amazônia e Cerrado). Executado por src/carga_supabase.py antes da carga. Os índices secundários, a visão
-- materializada e o usuário somente leitura são criados depois da carga (ver o fim deste arquivo e o script).
-- Medidas decimais em NUMERIC: valores exatos e ROUND(x, n) funciona igual ao Spark SQL nas consultas.

DROP SCHEMA IF EXISTS dw CASCADE;
CREATE SCHEMA dw;

CREATE TABLE dw.dim_tempo (
    sk_tempo    INTEGER PRIMARY KEY,           -- AAAAMM
    ano         SMALLINT NOT NULL,
    mes         SMALLINT NOT NULL CHECK (mes BETWEEN 1 AND 12),
    nome_mes    TEXT NOT NULL,
    trimestre   SMALLINT NOT NULL,
    semestre    SMALLINT NOT NULL,
    ano_prodes  SMALLINT NOT NULL
);

CREATE TABLE dw.dim_municipio (
    sk_municipio  INTEGER PRIMARY KEY,         -- -1 = não identificado
    cod_municipio INTEGER NOT NULL UNIQUE,      -- código IBGE
    municipio     TEXT NOT NULL,
    uf            CHAR(2) NOT NULL,
    uf_nome       TEXT NOT NULL,
    regiao        TEXT NOT NULL,
    area_km2      NUMERIC(12, 3)
);

CREATE TABLE dw.dim_uf (
    sk_uf    INTEGER PRIMARY KEY,
    uf       CHAR(2) NOT NULL UNIQUE,
    uf_nome  TEXT NOT NULL,
    regiao   TEXT NOT NULL,
    area_km2 NUMERIC(12, 3) NOT NULL
);

CREATE TABLE dw.dim_bioma (
    sk_bioma INTEGER PRIMARY KEY,
    bioma    TEXT NOT NULL UNIQUE
);

CREATE TABLE dw.dim_satelite (
    sk_satelite INTEGER PRIMARY KEY,
    satelite    TEXT NOT NULL UNIQUE,
    referencia  BOOLEAN NOT NULL
);

CREATE TABLE dw.dim_classe_deter (
    sk_classe INTEGER PRIMARY KEY,
    classe    TEXT NOT NULL UNIQUE,
    grupo     TEXT NOT NULL
);

CREATE TABLE dw.dim_faixa_area (
    sk_faixa INTEGER PRIMARY KEY,
    faixa    TEXT NOT NULL,
    min_km2  NUMERIC NOT NULL,
    max_km2  NUMERIC NOT NULL
);

CREATE TABLE dw.fato_focos (
    sk_tempo            INTEGER NOT NULL REFERENCES dw.dim_tempo,
    sk_municipio        INTEGER NOT NULL REFERENCES dw.dim_municipio,
    sk_bioma            INTEGER NOT NULL REFERENCES dw.dim_bioma,
    sk_satelite         INTEGER NOT NULL REFERENCES dw.dim_satelite,
    n_focos             INTEGER NOT NULL,
    soma_frp            NUMERIC(14, 3),
    n_frp               INTEGER NOT NULL,
    frp_max             NUMERIC(10, 1),
    soma_risco_fogo     NUMERIC(12, 3),
    n_risco_fogo        INTEGER NOT NULL,
    soma_dias_sem_chuva NUMERIC(12, 1),
    n_dias_sem_chuva    INTEGER NOT NULL,
    PRIMARY KEY (sk_tempo, sk_municipio, sk_bioma, sk_satelite)
);

CREATE TABLE dw.fato_deter (
    sk_tempo     INTEGER NOT NULL REFERENCES dw.dim_tempo,
    sk_municipio INTEGER NOT NULL REFERENCES dw.dim_municipio,
    sk_bioma     INTEGER NOT NULL REFERENCES dw.dim_bioma,
    sk_classe    INTEGER NOT NULL REFERENCES dw.dim_classe_deter,
    sk_faixa     INTEGER NOT NULL REFERENCES dw.dim_faixa_area,
    n_alertas    INTEGER NOT NULL,
    area_km2     NUMERIC(14, 4) NOT NULL,
    area_max_km2 NUMERIC(12, 4) NOT NULL,
    PRIMARY KEY (sk_tempo, sk_municipio, sk_bioma, sk_classe, sk_faixa)
);

CREATE TABLE dw.fato_prodes (
    ano          SMALLINT NOT NULL,             -- ano PRODES (dimensão degenerada)
    sk_uf        INTEGER NOT NULL REFERENCES dw.dim_uf,
    sk_bioma     INTEGER NOT NULL REFERENCES dw.dim_bioma,
    sk_faixa     INTEGER NOT NULL REFERENCES dw.dim_faixa_area,
    n_poligonos  INTEGER NOT NULL,
    area_km2     NUMERIC(14, 4) NOT NULL,
    area_max_km2 NUMERIC(12, 4) NOT NULL,
    PRIMARY KEY (ano, sk_uf, sk_bioma, sk_faixa)
);

CREATE TABLE dw.agg_uf_ano (
    uf                       CHAR(2) NOT NULL,
    uf_nome                  TEXT NOT NULL,
    regiao                   TEXT NOT NULL,
    ano                      SMALLINT NOT NULL,
    focos_total              INTEGER NOT NULL,
    focos_referencia         INTEGER NOT NULL,
    alertas_deter            INTEGER NOT NULL,
    area_deter_desmat_km2    NUMERIC(14, 4) NOT NULL,
    area_deter_degrad_km2    NUMERIC(14, 4) NOT NULL,
    area_prodes_km2          NUMERIC(14, 4) NOT NULL,
    populacao                BIGINT,
    area_uf_km2              NUMERIC(12, 3),
    focos_ref_por_100mil_hab NUMERIC(12, 3),
    pct_territorio_prodes    NUMERIC(10, 4),
    PRIMARY KEY (uf, ano)
);

CREATE TABLE dw.agg_bioma_mes (
    bioma            TEXT NOT NULL,
    ano              SMALLINT NOT NULL,
    mes              SMALLINT NOT NULL,
    nome_mes         TEXT NOT NULL,
    focos_total      INTEGER NOT NULL,
    focos_referencia INTEGER NOT NULL,
    alertas_deter    INTEGER NOT NULL,
    area_deter_km2   NUMERIC(14, 4) NOT NULL,
    PRIMARY KEY (bioma, ano, mes)
);

CREATE TABLE dw.agg_municipio_ano (
    cod_municipio            INTEGER NOT NULL,
    municipio                TEXT NOT NULL,
    uf                       CHAR(2) NOT NULL,
    regiao                   TEXT NOT NULL,
    ano                      SMALLINT NOT NULL,
    focos_referencia         INTEGER NOT NULL,
    area_deter_desmat_km2    NUMERIC(14, 4) NOT NULL,
    pct_area_municipio       NUMERIC(10, 4),
    populacao                BIGINT,
    focos_ref_por_100mil_hab NUMERIC(12, 3),
    rank_area_deter_uf       INTEGER NOT NULL,
    rank_focos_brasil        INTEGER NOT NULL,
    PRIMARY KEY (cod_municipio, ano)
);

-- ----------------------------------------------------------------- pós-carga (executado pelo script)
-- @POS_CARGA
CREATE INDEX ix_focos_municipio ON dw.fato_focos (sk_municipio);
CREATE INDEX ix_focos_satelite_tempo ON dw.fato_focos (sk_satelite, sk_tempo);
CREATE INDEX ix_focos_bioma ON dw.fato_focos (sk_bioma);
CREATE INDEX ix_deter_municipio ON dw.fato_deter (sk_municipio);
CREATE INDEX ix_deter_classe_tempo ON dw.fato_deter (sk_classe, sk_tempo);
CREATE INDEX ix_agg_mun_ano ON dw.agg_municipio_ano (ano, uf);

-- Visão materializada: focos do satélite de referência por bioma e ano (base da Q06 e do painel).
CREATE MATERIALIZED VIEW dw.mv_focos_bioma_ano AS
SELECT t.ano, b.bioma, SUM(f.n_focos) AS focos_referencia
FROM dw.fato_focos f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
JOIN dw.dim_bioma b ON b.sk_bioma = f.sk_bioma
JOIN dw.dim_satelite s ON s.sk_satelite = f.sk_satelite
WHERE s.referencia
GROUP BY t.ano, b.bioma;
CREATE UNIQUE INDEX ix_mv_focos_bioma_ano ON dw.mv_focos_bioma_ano (bioma, ano);

ANALYZE;
