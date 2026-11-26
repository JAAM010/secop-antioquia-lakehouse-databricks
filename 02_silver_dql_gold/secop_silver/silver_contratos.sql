-- Silver — Contratos SECOP II (Antioquia)
-- Vista materializada que toma la ÚLTIMA versión de cada contrato en Bronze,
-- convierte los textos a tipos de dato correctos y aplica las reglas de calidad.
-- Reglas de calidad (lo que NO cumple va a dql.contratos_rechazados):
--   1. valor_del_contrato debe ser un número mayor que 0
--   2. la fecha de fin no puede ser anterior a la fecha de inicio
--   3. valor_pagado no puede superar valor_del_contrato (regla de negocio)
--   4. valor_del_contrato no puede superar 1 billón de pesos (valor fuera de rango)


CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.silver.contratos
COMMENT 'Silver: contratos SECOP II de Antioquia, última versión por id, tipados y validados'
AS
WITH ultima_version AS (
  -- Bronze guarda cada cambio como una fila nueva; nos quedamos con la más reciente
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY id_contrato ORDER BY _ingested_at DESC) AS rn
  FROM contratacion_publica.bronze.secop_contratos
),
tipada AS (
  -- Primero convertimos los tipos, para que las reglas se escriban sobre columnas limpias
  SELECT
    id_contrato,
    proceso_de_compra,
    referencia_del_contrato,
    TRIM(nombre_entidad)                                 AS entidad,
    nit_entidad,
    INITCAP(TRIM(ciudad))                                AS ciudad,
    INITCAP(TRIM(estado_contrato))                       AS estado_contrato,
    INITCAP(TRIM(tipo_de_contrato))                      AS tipo_de_contrato,
    INITCAP(TRIM(modalidad_de_contratacion))             AS modalidad_de_contratacion,
    CAST(try_to_timestamp(fecha_de_firma) AS DATE)               AS fecha_firma,
    CAST(try_to_timestamp(fecha_de_inicio_del_contrato) AS DATE) AS fecha_inicio,
    CAST(try_to_timestamp(fecha_de_fin_del_contrato) AS DATE)    AS fecha_fin,
    TRY_CAST(valor_del_contrato AS DECIMAL(20,2))        AS valor_contrato,
    TRY_CAST(valor_pagado AS DECIMAL(20,2))              AS valor_pagado,
    TRY_CAST(valor_pendiente_de_pago AS DECIMAL(20,2))   AS valor_pendiente_pago,
    TRIM(proveedor_adjudicado)                           AS proveedor,
    documento_proveedor,
    (es_pyme = 'Si')                                     AS es_pyme,
    objeto_del_contrato,
    _ingested_at
  FROM ultima_version
  WHERE rn = 1
)
SELECT
  *,
  current_timestamp() AS _processed_at
FROM tipada
WHERE valor_contrato > 0                                      -- Regla 1 (NULL tampoco pasa)
  AND NOT COALESCE(fecha_fin < fecha_inicio, FALSE)           -- Regla 2
  AND NOT COALESCE(valor_pagado > valor_contrato, FALSE)      -- Regla 3
  AND valor_contrato <= 1000000000000                         -- Regla 4: máximo 1 billón