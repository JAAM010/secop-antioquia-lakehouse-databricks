-- Gold — Resumen mensual de contratación por entidad
-- Una fila por entidad y mes de firma. Tabla agregada para análisis y tableros.
-- Se construye desde gold.fact_contratos (que viene de Silver).

CREATE OR REFRESH MATERIALIZED VIEW contratacion_publica.gold.contratacion_mensual_entidad
COMMENT 'Gold: resumen mensual por entidad: contratos firmados, valor, pagos, pymes y días de firma'
AS
SELECT
  entidad,
  nit_entidad,
  anio,
  mes,
  anio_mes,
  -- Volumen
  COUNT(*)                                                 AS contratos,
  SUM(valor_contrato)                                      AS valor_contratado,
  ROUND(AVG(valor_contrato), 0)                            AS valor_promedio,
  MAX(valor_contrato)                                      AS valor_maximo,
  -- Ejecución del pago
  SUM(valor_pagado)                                        AS valor_pagado,
  ROUND(SUM(valor_pagado) / SUM(valor_contrato) * 100, 1)  AS pct_pagado,
  -- Participación de pymes
  SUM(CASE WHEN es_pyme THEN 1 ELSE 0 END)                 AS contratos_pyme,
  -- Comportamiento de la firma (gracias a dim_calendario)
  SUM(CASE WHEN es_festivo THEN 1 ELSE 0 END)              AS firmados_en_festivo,
  SUM(CASE WHEN NOT es_dia_habil THEN 1 ELSE 0 END)        AS firmados_en_dia_no_habil,
  ROUND(AVG(dias_publicacion_a_firma), 1)                  AS prom_dias_publicacion_a_firma,
  current_timestamp()                                      AS _processed_at
FROM contratacion_publica.gold.fact_contratos
WHERE fecha_firma IS NOT NULL          -- sin fecha de firma no hay mes al que asignarlo
GROUP BY entidad, nit_entidad, anio, mes, anio_mes
