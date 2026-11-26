-- DQL — Festivos rechazados
-- Captura las filas de bronze.festivos_colombia que NO cumplen las reglas de silver.dim_calendario.
-- Reglas (las mismas del silver):
--   1. la fecha debe ser válida                   -> 'fecha_festivo_invalida'
--   2. el nombre del festivo no puede estar vacío -> 'nombre_festivo_vacio'

CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.dql.festivos_rechazados
COMMENT 'DQL: festivos rechazados por las reglas de calidad de Silver, con el motivo'
AS
SELECT
  date                                   AS fecha_original,
  localName                              AS nombre_original,
  name                                   AS nombre_ingles,
  filter(array(
    CASE WHEN to_date(date) IS NULL                     THEN 'fecha_festivo_invalida' END,
    CASE WHEN NULLIF(TRIM(localName), '') IS NULL       THEN 'nombre_festivo_vacio' END
  ), x -> x IS NOT NULL)                 AS error_reasons,
  _ingested_at,
  current_timestamp()                    AS _rejected_at
FROM contratacion_publica.bronze.festivos_colombia
WHERE to_date(date) IS NULL                          -- incumple regla 1
   OR NULLIF(TRIM(localName), '') IS NULL            -- incumple regla 2
