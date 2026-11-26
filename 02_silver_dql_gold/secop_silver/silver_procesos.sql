-- Silver — Procesos SECOP II (Antioquia)
-- Vista materializada que toma la ÚLTIMA versión de cada proceso en Bronze,
-- convierte los textos a tipos de dato correctos y aplica las reglas de calidad.
-- Reglas de calidad (lo que NO cumple va a dql.procesos_rechazados):
--   1. precio_base debe ser un número mayor que 0
--   2. fecha_de_publicacion_del debe ser una fecha válida

CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.silver.procesos
COMMENT 'Silver: procesos SECOP II de Antioquia, última versión por id, tipados y validados'
AS
WITH ultima_version AS (
  -- Bronze guarda cada cambio como una fila nueva; nos quedamos con la más reciente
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
  INITCAP(TRIM(ciudad_entidad))                        AS ciudad_entidad,
  INITCAP(TRIM(modalidad_de_contratacion))             AS modalidad_de_contratacion,
  INITCAP(TRIM(tipo_de_contrato))                      AS tipo_de_contrato,
  INITCAP(TRIM(estado_del_procedimiento))              AS estado_del_procedimiento,
  INITCAP(TRIM(fase))                                  AS fase,
  CAST(try_to_timestamp(fecha_de_publicacion_del) AS DATE) AS fecha_publicacion,
  CAST(try_to_timestamp(fecha_adjudicacion) AS DATE)       AS fecha_adjudicacion,
  TRY_CAST(precio_base AS DECIMAL(20,2))               AS precio_base,
  TRY_CAST(valor_total_adjudicacion AS DECIMAL(20,2))  AS valor_total_adjudicacion,
  TRY_CAST(duracion AS INT)                            AS duracion,
  unidad_de_duracion,
  TRY_CAST(proveedores_invitados AS INT)               AS proveedores_invitados,
  TRY_CAST(respuestas_al_procedimiento AS INT)         AS respuestas_al_procedimiento,
  (adjudicado = 'Si')                                  AS adjudicado,
  nombre_del_proveedor,
  nit_del_proveedor_adjudicado,
  _ingested_at,
  current_timestamp()                                  AS _processed_at
FROM ultima_version
WHERE rn = 1
  -- Regla 1: precio base numérico y mayor que 0
  AND TRY_CAST(precio_base AS DECIMAL(20,2)) > 0
  -- Regla 2: fecha de publicación válida
  AND try_to_timestamp(fecha_de_publicacion_del) IS NOT NULL
