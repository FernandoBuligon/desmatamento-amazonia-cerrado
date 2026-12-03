-- As 10 consultas de warehouse/consultas.sql portadas para o PostgreSQL do Supabase (esquema dw, recorte D6).
-- Executar com: python src/consultas_supabase.py  (resultados em reports/consultas_supabase/qNN.csv)
-- Diferença em relação ao Spark SQL: CORR devolve double precision e o ROUND(x, n) do PostgreSQL só aceita
-- numeric, por isso a Q09 converte com ::numeric. As demais rodam sem alteração (medidas em NUMERIC).

-- Q01: [P1] Área anual desmatada (PRODES) por bioma, 2016–2025
SELECT p.ano, b.bioma, ROUND(SUM(p.area_km2), 1) AS area_km2, SUM(p.n_poligonos) AS poligonos
FROM dw.fato_prodes p JOIN dw.dim_bioma b ON b.sk_bioma = p.sk_bioma
GROUP BY p.ano, b.bioma
ORDER BY b.bioma, p.ano;

-- Q02: [P2] UFs com maior área PRODES acumulada e proporção do território da UF
SELECT u.uf, u.uf_nome, ROUND(SUM(p.area_km2), 1) AS area_km2,
       ROUND(100 * SUM(p.area_km2) / MAX(u.area_km2), 3) AS pct_territorio_uf
FROM dw.fato_prodes p JOIN dw.dim_uf u ON u.sk_uf = p.sk_uf
GROUP BY u.uf, u.uf_nome
ORDER BY area_km2 DESC
LIMIT 10;

-- Q03: [P3] Alertas DETER por mês, bioma e grupo de classe, 2016–2025
SELECT t.ano, t.mes, b.bioma, c.grupo, SUM(d.n_alertas) AS alertas, ROUND(SUM(d.area_km2), 2) AS area_km2
FROM dw.fato_deter d
JOIN dw.dim_tempo t ON t.sk_tempo = d.sk_tempo
JOIN dw.dim_bioma b ON b.sk_bioma = d.sk_bioma
JOIN dw.dim_classe_deter c ON c.sk_classe = d.sk_classe
GROUP BY t.ano, t.mes, b.bioma, c.grupo
ORDER BY t.ano, t.mes, b.bioma, c.grupo;

-- Q04: [P4] Distribuição do tamanho dos polígonos por produto, bioma e faixa de área
SELECT 'PRODES' AS produto, b.bioma, f.sk_faixa, f.faixa, SUM(p.n_poligonos) AS poligonos,
       ROUND(SUM(p.area_km2), 1) AS area_km2
FROM dw.fato_prodes p JOIN dw.dim_bioma b ON b.sk_bioma = p.sk_bioma JOIN dw.dim_faixa_area f ON f.sk_faixa = p.sk_faixa
GROUP BY b.bioma, f.sk_faixa, f.faixa
UNION ALL
SELECT 'DETER' AS produto, b.bioma, f.sk_faixa, f.faixa, SUM(d.n_alertas) AS poligonos,
       ROUND(SUM(d.area_km2), 1) AS area_km2
FROM dw.fato_deter d JOIN dw.dim_bioma b ON b.sk_bioma = d.sk_bioma JOIN dw.dim_faixa_area f ON f.sk_faixa = d.sk_faixa
GROUP BY b.bioma, f.sk_faixa, f.faixa
ORDER BY produto, bioma, sk_faixa;

-- Q05: [P5] Municípios com maior área de desmatamento DETER (absoluta e relativa à área do município), 2016–2025
SELECT m.municipio, m.uf, ROUND(SUM(d.area_km2), 1) AS area_km2,
       ROUND(100 * SUM(d.area_km2) / MAX(m.area_km2), 2) AS pct_area_municipio
FROM dw.fato_deter d
JOIN dw.dim_municipio m ON m.sk_municipio = d.sk_municipio
JOIN dw.dim_classe_deter c ON c.sk_classe = d.sk_classe
WHERE c.grupo = 'desmatamento' AND m.sk_municipio > 0
GROUP BY m.municipio, m.uf
ORDER BY area_km2 DESC
LIMIT 20;

-- Q06: [nova] Focos de calor por bioma e ano, só o satélite de referência (série comparável), 1998–2025
SELECT t.ano, b.bioma, SUM(f.n_focos) AS focos_referencia
FROM dw.fato_focos f
JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
JOIN dw.dim_bioma b ON b.sk_bioma = f.sk_bioma
JOIN dw.dim_satelite s ON s.sk_satelite = f.sk_satelite
WHERE s.referencia
GROUP BY t.ano, b.bioma
ORDER BY b.bioma, t.ano;

-- Q07: [nova] Sazonalidade: média mensal de focos (satélite de referência) por bioma, 2016–2025
SELECT bioma, mes, nome_mes, ROUND(AVG(focos_referencia), 1) AS media_focos
FROM dw.agg_bioma_mes
WHERE ano BETWEEN 2016 AND 2025 AND bioma IN ('Amazônia', 'Cerrado')
GROUP BY bioma, mes, nome_mes
ORDER BY bioma, mes;

-- Q08: [nova] Focos (satélite de referência) por 100 mil habitantes, por UF, 2024 × 2025
SELECT uf, uf_nome,
       MAX(CASE WHEN ano = 2024 THEN focos_ref_por_100mil_hab END) AS taxa_2024,
       MAX(CASE WHEN ano = 2025 THEN focos_ref_por_100mil_hab END) AS taxa_2025
FROM dw.agg_uf_ano
WHERE ano IN (2024, 2025)
GROUP BY uf, uf_nome
ORDER BY taxa_2024 DESC;

-- Q09: [nova] Fogo acompanha o desmatamento? Correlação município-ano entre focos e área DETER, por região
SELECT m.regiao, COUNT(*) AS municipios_ano,
       ROUND(CORR(a.focos_referencia, a.area_deter_desmat_km2)::numeric, 3) AS correlacao
FROM dw.agg_municipio_ano a JOIN dw.dim_municipio m ON m.cod_municipio = a.cod_municipio
WHERE a.ano BETWEEN 2016 AND 2025
GROUP BY m.regiao
ORDER BY correlacao DESC;

-- Q10: [P1] Variação anual da área PRODES por bioma (função de janela LAG)
SELECT bioma, ano, area_km2,
       ROUND(100 * (area_km2 - LAG(area_km2) OVER (PARTITION BY bioma ORDER BY ano))
             / LAG(area_km2) OVER (PARTITION BY bioma ORDER BY ano), 1) AS variacao_pct
FROM (SELECT b.bioma, p.ano, ROUND(SUM(p.area_km2), 1) AS area_km2
      FROM dw.fato_prodes p JOIN dw.dim_bioma b ON b.sk_bioma = p.sk_bioma
      GROUP BY b.bioma, p.ano) x
ORDER BY bioma, ano;
