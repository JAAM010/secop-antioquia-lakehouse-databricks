-- Silver — Dimensión Calendario
-- Vista materializada que genera un día por fila entre 2017 y 2026 (el rango de los
-- contratos) y marca los festivos de Colombia que están en Bronze.
-- La secuencia de fechas es generada; la lista de festivos viene de Bronze y pasa por 2 reglas de calidad.

CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.silver.dim_calendario
COMMENT 'Silver: dimensión calendario 2017-2026 con festivos de Colombia'
AS
WITH fechas AS (
  -- Un día por fila
  SELECT explode(sequence(DATE '2017-01-01', DATE '2026-12-31', INTERVAL 1 DAY)) AS fecha
),
festivos AS (
  -- Reglas de calidad sobre la lista de festivos de Bronze (lo que no cumple va a dql.festivos_rechazados):
  --   1. la fecha debe ser válida
  --   2. el nombre del festivo no puede estar vacío
  -- Dos festivos pueden caer el mismo día (1-jul-2019 y 30-jun-2025):
  -- se agrupa por fecha para que el JOIN no duplique filas
  SELECT to_date(date)                              AS fecha,
         array_join(collect_list(localName), ' / ') AS nombre_festivo
  FROM contratacion_publica.bronze.festivos_colombia
  WHERE to_date(date) IS NOT NULL                 -- Regla 1
    AND NULLIF(TRIM(localName), '') IS NOT NULL   -- Regla 2
  GROUP BY to_date(date)
)
SELECT
  f.fecha,
  YEAR(f.fecha)                          AS anio,
  MONTH(f.fecha)                         AS mes,
  date_format(f.fecha, 'yyyy-MM')        AS anio_mes,
  DAY(f.fecha)                           AS dia,
  DAYOFWEEK(f.fecha)                     AS dia_semana_num,     -- 1 = domingo ... 7 = sábado
  date_format(f.fecha, 'EEEE')           AS nombre_dia,
  DAYOFWEEK(f.fecha) IN (1, 7)           AS es_fin_de_semana,
  h.fecha IS NOT NULL                    AS es_festivo,
  COALESCE(h.nombre_festivo, 'No festivo') AS nombre_festivo,
  NOT (DAYOFWEEK(f.fecha) IN (1, 7) OR h.fecha IS NOT NULL) AS es_dia_habil
FROM fechas f
LEFT JOIN festivos h ON f.fecha = h.fecha
