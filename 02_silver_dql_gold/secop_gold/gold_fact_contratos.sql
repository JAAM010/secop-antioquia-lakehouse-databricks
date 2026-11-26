-- Gold — Tabla de hechos: contratos
-- Un contrato por fila, enriquecido con su proceso de origen y con el calendario
-- de la fecha de firma. Se construye SOLO a partir de Silver.

CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.gold.fact_contratos
COMMENT 'Gold: un contrato por fila, con su proceso de contratación y el calendario de la firma'
CLUSTER BY (fecha_firma, entidad)
AS
WITH proceso_por_portafolio AS (
  -- Un portafolio puede tener varios procesos; elegimos UNO para no duplicar contratos:
  -- el adjudicado, y entre esos el publicado más recientemente
  SELECT
    id_del_portafolio,
    id_del_proceso,
    modalidad_de_contratacion   AS modalidad_proceso,
    precio_base                 AS precio_base_proceso,
    proveedores_invitados,
    respuestas_al_procedimiento,
    fecha_publicacion           AS fecha_publicacion_proceso,
    ROW_NUMBER() OVER (PARTITION BY id_del_portafolio
                       ORDER BY adjudicado DESC, fecha_publicacion DESC) AS rn
  FROM contratacion_publica.silver.procesos
)
SELECT
  -- Identificación
  c.id_contrato,
  c.referencia_del_contrato,
  c.proceso_de_compra,
  p.id_del_proceso,
  -- Quién
  c.entidad,
  c.nit_entidad,
  c.ciudad,
  c.proveedor,
  c.documento_proveedor,
  c.es_pyme,
  -- Qué
  c.estado_contrato,
  c.tipo_de_contrato,
  c.modalidad_de_contratacion,
  -- Cuándo
  c.fecha_firma,
  c.fecha_inicio,
  c.fecha_fin,
  DATEDIFF(c.fecha_fin, c.fecha_inicio)              AS duracion_dias,
  -- Cuánto
  c.valor_contrato,
  c.valor_pagado,
  c.valor_pendiente_pago,
  ROUND(c.valor_pagado / c.valor_contrato * 100, 1)  AS pct_pagado,
  -- Del proceso de origen
  p.precio_base_proceso,
  p.proveedores_invitados,
  p.respuestas_al_procedimiento,
  p.fecha_publicacion_proceso,
  DATEDIFF(c.fecha_firma, p.fecha_publicacion_proceso) AS dias_publicacion_a_firma,
  -- Del calendario (fecha de firma)
  k.anio,
  k.mes,
  k.anio_mes,
  k.nombre_dia,
  k.es_festivo,
  k.es_dia_habil,
  current_timestamp()                                AS _processed_at
FROM contratacion_publica.silver.contratos c
LEFT JOIN proceso_por_portafolio p
       ON c.proceso_de_compra = p.id_del_portafolio AND p.rn = 1
LEFT JOIN contratacion_publica.silver.dim_calendario k
       ON c.fecha_firma = k.fecha
