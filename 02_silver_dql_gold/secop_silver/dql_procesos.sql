-- DQL — Procesos rechazados
-- Captura los procesos que NO cumplen las reglas de calidad de silver.procesos.
-- Es la MISMA consulta de Silver con el filtro invertido, más dos columnas:
--   error_reasons : lista de las reglas que incumplió la fila
--   _rejected_at  : cuándo se rechazó
-- Reglas (las mismas de silver.procesos):
--   1. precio_base debe ser un número mayor que 0        -> 'precio_base_invalido'
--   2. fecha_de_publicacion_del debe ser una fecha válida -> 'fecha_publicacion_invalida'

CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.dql.procesos_rechazados
COMMENT 'DQL: procesos rechazados por las reglas de calidad de Silver, con el motivo'
AS
WITH ultima_version AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY id_del_proceso ORDER BY _ingested_at DESC) AS rn
  FROM contratacion_publica.bronze.secop_procesos
)
SELECT
  id_del_proceso,
  id_del_portafolio,
  referencia_del_proceso,
  nombre_del_procedimiento,
  TRIM(entidad)                                        AS entidad,
  nit_entidad,
  INITCAP(TRIM(estado_del_procedimiento))              AS estado_del_procedimiento,
  INITCAP(TRIM(modalidad_de_contratacion))             AS modalidad_de_contratacion,
  -- Se conservan los valores ORIGINALES de los campos que fallaron, para poder corregirlos
  precio_base                                          AS precio_base_original,
  fecha_de_publicacion_del                             AS fecha_publicacion_original,
  -- Motivo del rechazo: una lista con cada regla incumplida
  filter(array(
    CASE WHEN NOT (TRY_CAST(precio_base AS DECIMAL(20,2)) > 0)       THEN 'precio_base_invalido' END,
    CASE WHEN try_to_timestamp(fecha_de_publicacion_del) IS NULL     THEN 'fecha_publicacion_invalida' END
  ), x -> x IS NOT NULL)                               AS error_reasons,
  _ingested_at,
  current_timestamp()                                  AS _rejected_at
FROM ultima_version
WHERE rn = 1
  AND (
       NOT (TRY_CAST(precio_base AS DECIMAL(20,2)) > 0)        -- incumple regla 1
    OR try_to_timestamp(fecha_de_publicacion_del) IS NULL      -- incumple regla 2
  )
