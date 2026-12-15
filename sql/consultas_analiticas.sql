-- ============================================================================
-- PROYECTO FINAL CC531 - BIG DATA & ANALYTICS
-- Base de Datos Lógica: covid_pnda_2026 (Hive Metastore sobre HDFS)
-- Dataset: Fallecidos por COVID-19 - Ministerio de Salud (MINSA - PNDA)
-- ============================================================================

CREATE DATABASE IF NOT EXISTS covid_pnda_2026;
USE covid_pnda_2026;

-- Tabla Staging (Parquet crudo ingerido desde HDFS)
CREATE TABLE IF NOT EXISTS stg_fallecidos_covid
USING PARQUET
LOCATION 'hdfs:///user/hadoop/covid_warehouse/raw_parquet';

-- Tabla Analítica Limpia (220,918 registros validados)
CREATE TABLE IF NOT EXISTS fact_fallecidos_covid
USING PARQUET
AS
SELECT
  UUID AS uuid,
  CAST(SUBSTRING(FECHA_FALLECIMIENTO, 1, 4) AS INT) AS anio_fall,
  CAST(SUBSTRING(FECHA_FALLECIMIENTO, 5, 2) AS INT) AS mes_fall,
  CAST(SUBSTRING(FECHA_FALLECIMIENTO, 7, 2) AS INT) AS dia_fall,
  CASE
    WHEN CAST(SUBSTRING(FECHA_FALLECIMIENTO, 1, 4) AS INT) = 2020 THEN 1
    WHEN CAST(SUBSTRING(FECHA_FALLECIMIENTO, 1, 4) AS INT) = 2021 AND CAST(SUBSTRING(FECHA_FALLECIMIENTO, 5, 2) AS INT) <= 7 THEN 2
    WHEN CAST(SUBSTRING(FECHA_FALLECIMIENTO, 1, 4) AS INT) = 2021 AND CAST(SUBSTRING(FECHA_FALLECIMIENTO, 5, 2) AS INT) > 7 THEN 3
    WHEN CAST(SUBSTRING(FECHA_FALLECIMIENTO, 1, 4) AS INT) = 2022 THEN 4
    ELSE 5
  END AS ola_pandemica,
  CAST(EDAD_DECLARADA AS INT) AS edad,
  CASE
    WHEN CAST(EDAD_DECLARADA AS INT) < 18 THEN '01_MENOR_18'
    WHEN CAST(EDAD_DECLARADA AS INT) < 30 THEN '02_JOVEN_18_29'
    WHEN CAST(EDAD_DECLARADA AS INT) < 60 THEN '03_ADULTO_30_59'
    WHEN CAST(EDAD_DECLARADA AS INT) < 80 THEN '04_ADULTO_MAYOR_60_79'
    ELSE '05_LONGEVO_80_MAS'
  END AS grupo_etario,
  UPPER(TRIM(SEXO)) AS sexo,
  TRIM(CLASIFICACION_DEF) AS criterio_def,
  UPPER(TRIM(DEPARTAMENTO)) AS departamento,
  UPPER(TRIM(PROVINCIA)) AS provincia,
  UPPER(TRIM(DISTRITO)) AS distrito,
  COALESCE(CAST(UBIGEO AS INT), 0) AS ubigeo_num,
  FLOOR(COALESCE(CAST(UBIGEO AS INT), 0) / 10000) AS cod_departamento,
  CASE WHEN CAST(EDAD_DECLARADA AS INT) >= 60 THEN 1.0 ELSE 0.0 END AS label_adulto_mayor,
  CASE WHEN LOWER(TRIM(CLASIFICACION_DEF)) LIKE '%virol%' THEN 1.0 ELSE 0.0 END AS label_criterio_virologico
FROM stg_fallecidos_covid
WHERE EDAD_DECLARADA IS NOT NULL
  AND FECHA_FALLECIMIENTO IS NOT NULL
  AND DEPARTAMENTO IS NOT NULL
  AND CAST(EDAD_DECLARADA AS INT) BETWEEN 0 AND 115
  AND UPPER(TRIM(SEXO)) IN ('MASCULINO', 'FEMENINO')
  AND CAST(SUBSTRING(FECHA_FALLECIMIENTO, 1, 4) AS INT) BETWEEN 2020 AND 2026;

-- CONSULTA ANALÍTICA 1: Mortalidad por Departamento y Sexo
SELECT
  departamento,
  sexo,
  COUNT(*) AS total_fallecidos,
  ROUND(AVG(edad), 2) AS edad_promedio,
  SUM(CAST(label_adulto_mayor AS INT)) AS total_adultos_mayores
FROM fact_fallecidos_covid
GROUP BY departamento, sexo
ORDER BY total_fallecidos DESC;

-- CONSULTA ANALÍTICA 2: Evolución Temporal por Año, Mes y Ola Pandémica
SELECT
  anio_fall,
  mes_fall,
  ola_pandemica,
  COUNT(*) AS fallecidos_mes,
  ROUND(AVG(edad), 2) AS edad_media
FROM fact_fallecidos_covid
GROUP BY anio_fall, mes_fall, ola_pandemica
ORDER BY anio_fall ASC, mes_fall ASC;

-- CONSULTA ANALÍTICA 3: Distribución por Criterio Técnico de Clasificación y Grupo Etario
SELECT
  criterio_def,
  grupo_etario,
  COUNT(*) AS total_casos,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS porcentaje_nacional
FROM fact_fallecidos_covid
GROUP BY criterio_def, grupo_etario
ORDER BY total_casos DESC;
