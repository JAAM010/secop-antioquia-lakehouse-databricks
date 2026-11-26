-- DQL — Contratos rechazados
-- Captura los contratos que NO cumplen las reglas de calidad de silver.contratos.
-- Misma consulta de Silver con el filtro invertido, más:
--   error_reasons : lista de las reglas que incumplió la fila
--   _rejected_at  : cuándo se rechazó
-- Reglas (las mismas de silver.contratos):
--   1. valor_del_contrato debe ser un número mayor que 0   -> 'valor_contrato_invalido'
--   2. fecha de fin no anterior a la de inicio             -> 'fecha_fin_antes_de_inicio'
--   3. valor_pagado no mayor que valor_del_contrato        -> 'pagado_mayor_que_contratado'
--   4. valor_del_contrato no puede superar 1 billón           -> 'valor_contrato_desproporcionado'

CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.dql.contratos_rechazados
COMMENT 'DQL: contratos rechazados por las reglas de calidad de Silver, con el motivo'
AS
WITH ultima_version AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY id_contrato ORDER BY _ingested_at DESC) AS rn
  FROM contratacion_publica.bronze.secop_contratos
),
tipada AS (
  SELECT
    id_contrato,
    proceso_de_compra,
    referencia_del_contrato,
    TRIM(nombre_entidad)                                 AS entidad,
    nit_entidad,
    INITCAP(TRIM(estado_contrato))                       AS estado_contrato,
    -- Columnas convertidas, para evaluar las reglas
    CAST(try_to_timestamp(fecha_de_inicio_del_contrato) AS DATE) AS fecha_inicio,
    CAST(try_to_timestamp(fecha_de_fin_del_contrato) AS DATE)    AS fecha_fin,
    TRY_CAST(valor_del_contrato AS DECIMAL(20,2))        AS valor_contrato,
    TRY_CAST(valor_pagado AS DECIMAL(20,2))              AS valor_pagado,
    -- Valores ORIGINALES de los campos que pueden fallar, para poder corregirlos
    valor_del_contrato                                   AS valor_contrato_original,
    valor_pagado                                         AS valor_pagado_original,
    fecha_de_inicio_del_contrato                         AS fecha_inicio_original,
    fecha_de_fin_del_contrato                            AS fecha_fin_original,
    _ingested_at
  FROM ultima_version
  WHERE rn = 1
)
SELECT
  id_contrato,
  proceso_de_compra,
  referencia_del_contrato,
  entidad,
  nit_entidad,
  estado_contrato,
  valor_contrato_original,
  valor_pagado_original,
  fecha_inicio_original,
  fecha_fin_original,
  -- Motivo del rechazo: una lista con cada regla incumplida
  filter(array(
    CASE WHEN valor_contrato IS NULL OR valor_contrato <= 0 THEN 'valor_contrato_invalido' END,
    CASE WHEN fecha_fin < fecha_inicio                      THEN 'fecha_fin_antes_de_inicio' END,
    CASE WHEN valor_pagado > valor_contrato                 THEN 'pagado_mayor_que_contratado' END,
    CASE WHEN valor_contrato > 1000000000000                THEN 'valor_contrato_desproporcionado' END
  ), x -> x IS NOT NULL)                                 AS error_reasons,
  _ingested_at,
  current_timestamp()                                    AS _rejected_at
FROM tipada
WHERE (valor_contrato IS NULL OR valor_contrato <= 0)        -- incumple regla 1
   OR COALESCE(fecha_fin < fecha_inicio, FALSE)              -- incumple regla 2
   OR COALESCE(valor_pagado > valor_contrato, FALSE)         -- incumple regla 3
   OR valor_contrato > 1000000000000                         -- incumple regla 4
