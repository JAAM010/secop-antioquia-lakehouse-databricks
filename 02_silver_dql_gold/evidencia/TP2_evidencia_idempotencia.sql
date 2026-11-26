-- Databricks notebook source
-- MAGIC %md
-- MAGIC # TP2 — Evidencia de idempotencia del pipeline `secop_end_to_end`
-- MAGIC
-- MAGIC **Idempotente** = ejecutar el pipeline 1 o N veces sobre los mismos datos deja el **mismo resultado**: sin duplicados, sin acumulación de rechazados.
-- MAGIC
-- MAGIC ## Estrategia de escritura por capa
-- MAGIC
-- MAGIC | Capa | Tablas | Estrategia | Por qué es idempotente |
-- MAGIC |---|---|---|---|
-- MAGIC | Bronze | `secop_procesos`, `secop_contratos` | `APPEND` **solo** de filas nuevas o modificadas (anti-join por hash) | una fila que ya existe no se vuelve a insertar |
-- MAGIC | Silver | `procesos`, `contratos`, `dim_calendario` | `CREATE OR REFRESH MATERIALIZED VIEW` | cada refresh **recalcula completo** desde Bronze (sobrescritura controlada, patrón 1 de clase) |
-- MAGIC | DQL | `procesos_rechazados`, `contratos_rechazados` | `CREATE OR REFRESH MATERIALIZED VIEW` | los rechazados **no se acumulan**: se recalculan |
-- MAGIC | Gold | `fact_contratos`, `contratacion_mensual_entidad` | `CREATE OR REFRESH MATERIALIZED VIEW` | igual que Silver |
-- MAGIC
-- MAGIC ## Cómo se demuestra
-- MAGIC
-- MAGIC 1. Se toma una **foto** (conteo de filas e ids únicos de cada tabla) y se guarda con una etiqueta.
-- MAGIC 2. Se corre el Job `secop_end_to_end` → foto `corrida_1`.
-- MAGIC 3. Se vuelve a correr el Job → foto `corrida_2`.
-- MAGIC 4. Se comparan: `corrida_1` = `corrida_2` y, en todas las tablas, `filas` = `ids_unicos`.
-- MAGIC
-- MAGIC Además se muestra el patrón 2 de clase (`MERGE`) sobre una tabla de demostración.

-- COMMAND ----------

-- DBTITLE 1,1. Tabla donde se guardan las fotos
-- Se crea una sola vez. Cada foto es una fila por tabla, con su etiqueta.
CREATE TABLE IF NOT EXISTS contratacion_publica.default.evidencia_idempotencia (
  corrida     STRING,      -- etiqueta: 'antes', 'corrida_1', 'corrida_2'
  tabla       STRING,
  filas       BIGINT,
  ids_unicos  BIGINT,
  tomada_en   TIMESTAMP
);

-- COMMAND ----------

-- DBTITLE 1,2. Tomar una foto  (cambiar la etiqueta antes de ejecutar)
-- 2. Tomar una foto. Ejecutar TRES veces en total cambiando la etiqueta: 'antes' -> 'corrida_1' -> 'corrida_2'
-- Etiqueta actual: 'corrida_2'
INSERT INTO contratacion_publica.default.evidencia_idempotencia
SELECT 'corrida_2' AS corrida, 'bronze.secop_procesos' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT id_del_proceso) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.bronze.secop_procesos
UNION ALL SELECT 'corrida_2' AS corrida, 'bronze.secop_contratos' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT id_contrato) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.bronze.secop_contratos
UNION ALL SELECT 'corrida_2' AS corrida, 'silver.procesos' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT id_del_proceso) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.silver.procesos
UNION ALL SELECT 'corrida_2' AS corrida, 'silver.contratos' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT id_contrato) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.silver.contratos
UNION ALL SELECT 'corrida_2' AS corrida, 'silver.dim_calendario' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT fecha) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.silver.dim_calendario
UNION ALL SELECT 'corrida_2' AS corrida, 'dql.procesos_rechazados' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT id_del_proceso) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.dql.procesos_rechazados
UNION ALL SELECT 'corrida_2' AS corrida, 'dql.contratos_rechazados' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT id_contrato) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.dql.contratos_rechazados
UNION ALL SELECT 'corrida_2' AS corrida, 'gold.fact_contratos' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT id_contrato) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.gold.fact_contratos
UNION ALL SELECT 'corrida_2' AS corrida, 'gold.contratacion_mensual_entidad' AS tabla, COUNT(*) AS filas, COUNT(DISTINCT CONCAT(entidad, '|', nit_entidad, '|', anio_mes)) AS ids_unicos, current_timestamp() AS tomada_en FROM contratacion_publica.gold.contratacion_mensual_entidad;


-- COMMAND ----------

-- DBTITLE 1,3. Comparar las fotos
-- Lo que debe verse:
--   · corrida_1 = corrida_2 en Silver, DQL y Gold  (diferencia = 0)
--   · sin_duplicados = true en todas (filas = ids únicos)
--   · Bronze puede crecer entre corridas SOLO si la fuente publicó datos nuevos o modificados;
--     en Bronze filas > ids_unicos es normal: guarda el historial de cambios de cada id.
SELECT
  tabla,
  MAX(CASE WHEN corrida = 'antes'     THEN filas END)                       AS antes,
  MAX(CASE WHEN corrida = 'corrida_1' THEN filas END)                       AS corrida_1,
  MAX(CASE WHEN corrida = 'corrida_2' THEN filas END)                       AS corrida_2,
  MAX(CASE WHEN corrida = 'corrida_2' THEN filas END)
    - MAX(CASE WHEN corrida = 'corrida_1' THEN filas END)                   AS diferencia_1_vs_2,
  MAX(CASE WHEN corrida = 'corrida_2' THEN filas END)
    = MAX(CASE WHEN corrida = 'corrida_2' THEN ids_unicos END)              AS sin_duplicados
FROM contratacion_publica.default.evidencia_idempotencia
GROUP BY tabla
ORDER BY tabla;

-- COMMAND ----------

-- DBTITLE 1,4. Aceptados + rechazados = total  (en cualquier momento)
-- Si Silver + DQL = ids únicos de Bronze, ninguna fila se perdió ni se duplicó entre capas.
SELECT 'procesos' AS tabla,
       (SELECT COUNT(*) FROM contratacion_publica.silver.procesos)                         AS silver,
       (SELECT COUNT(*) FROM contratacion_publica.dql.procesos_rechazados)                 AS dql,
       (SELECT COUNT(DISTINCT id_del_proceso) FROM contratacion_publica.bronze.secop_procesos) AS bronze_ids
UNION ALL
SELECT 'contratos',
       (SELECT COUNT(*) FROM contratacion_publica.silver.contratos),
       (SELECT COUNT(*) FROM contratacion_publica.dql.contratos_rechazados),
       (SELECT COUNT(DISTINCT id_contrato) FROM contratacion_publica.bronze.secop_contratos);

-- COMMAND ----------

-- DBTITLE 1,5. Historial Delta de Bronze (Time Travel)
-- Bronze sí es una tabla Delta: cada corrida del Job deja una operación WRITE.
-- En operationMetrics → numOutputRows se ve cuántas filas agregó cada corrida.
-- Una segunda corrida sin cambios en la fuente agrega 0 filas.
DESCRIBE HISTORY contratacion_publica.bronze.secop_contratos;

-- COMMAND ----------

-- DBTITLE 1,6. Patrón 2 de clase: MERGE (upsert idempotente)
-- Tabla de demostración con 1.000 contratos de Gold
CREATE OR REPLACE TABLE contratacion_publica.default.demo_merge AS
SELECT id_contrato, entidad, estado_contrato, valor_contrato
FROM contratacion_publica.gold.fact_contratos
LIMIT 1000;

-- Mismo MERGE ejecutado DOS veces: la primera inserta, la segunda actualiza. Nunca duplica.
MERGE INTO contratacion_publica.default.demo_merge AS t
USING (SELECT 'PRUEBA-001' AS id_contrato, 'ENTIDAD DE PRUEBA' AS entidad, 'En Ejecución' AS estado_contrato, 1000000.00 AS valor_contrato) AS s
ON t.id_contrato = s.id_contrato
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

MERGE INTO contratacion_publica.default.demo_merge AS t
USING (SELECT 'PRUEBA-001' AS id_contrato, 'ENTIDAD DE PRUEBA' AS entidad, 'En Ejecución' AS estado_contrato, 1000000.00 AS valor_contrato) AS s
ON t.id_contrato = s.id_contrato
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Debe dar: total 1001 y prueba_001 = 1 (no 2)
SELECT COUNT(*) AS total,
       SUM(CASE WHEN id_contrato = 'PRUEBA-001' THEN 1 ELSE 0 END) AS prueba_001
FROM contratacion_publica.default.demo_merge;