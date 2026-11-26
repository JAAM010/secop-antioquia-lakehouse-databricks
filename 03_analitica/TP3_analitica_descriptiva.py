# Databricks notebook source
# MAGIC %md
# MAGIC # TP3 — Analítica descriptiva sobre la capa Gold (SECOP II, Antioquia)
# MAGIC
# MAGIC **Equipo:** Jaime Alzate · Jhon Cortés
# MAGIC
# MAGIC ## Pregunta de negocio
# MAGIC > ¿Qué entidades de Antioquia contratan más, por cuánto, a qué tipo de proveedor y cuánto de eso se ha pagado?
# MAGIC
# MAGIC Usamos las dos tablas Gold del proyecto:
# MAGIC - `contratacion_publica.gold.fact_contratos` → un contrato por fila
# MAGIC - `contratacion_publica.gold.contratacion_mensual_entidad` → resumen por entidad y mes
# MAGIC
# MAGIC Cómputo: **Serverless** (hay celdas de Python).

# COMMAND ----------

# DBTITLE 1,Cargar las tablas Gold
from pyspark.sql import functions as F
import matplotlib.pyplot as plt

fact = spark.table("contratacion_publica.gold.fact_contratos")
agg  = spark.table("contratacion_publica.gold.contratacion_mensual_entidad")

print("Contratos:", fact.count())
print("Filas de la tabla resumen (entidad x mes):", agg.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Exploración: ¿cómo son los datos?

# COMMAND ----------

# DBTITLE 1,Resumen estadístico
display(fact.describe("valor_contrato", "duracion_dias", "pct_pagado"))

# COMMAND ----------

# DBTITLE 1,Muestra de contratos
display(fact.select("entidad", "proveedor", "fecha_firma", "valor_contrato", "valor_pagado", "estado_contrato").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC **Lo que vemos:** el promedio del valor es mucho más alto que el valor típico, porque hay pocos contratos muy grandes.
# MAGIC Por eso en el análisis usamos sumas y conteos, no promedios.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. ¿Cómo ha cambiado la contratación por año?

# COMMAND ----------

# DBTITLE 1,Contratos y valor por año
por_anio = (fact.where(F.col("anio").isNotNull())   # 25.629 contratos no tienen fecha de firma
                .groupBy("anio")
                .agg(F.count("*").alias("contratos"),
                     F.round(F.sum("valor_contrato") / 1e12, 2).alias("valor_billones"))
                .orderBy("anio"))
display(por_anio)

# COMMAND ----------

# DBTITLE 1,Gráfico: contratos por año
pdf = por_anio.toPandas()
plt.figure(figsize=(8, 4))
plt.bar(pdf["anio"].astype(str), pdf["contratos"])
plt.title("Contratos firmados por año en Antioquia")
plt.xlabel("Año"); plt.ylabel("Contratos")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Hallazgo:** la contratación crece desde 2021. 2026 está incompleto (datos hasta octubre).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. ¿Qué entidades contratan más y cuánto han pagado?

# COMMAND ----------

# DBTITLE 1,Top 10 entidades por valor contratado
top10 = (agg.groupBy("entidad")
            .agg(F.sum("contratos").alias("contratos"),
                 F.round(F.sum("valor_contratado") / 1e12, 2).alias("valor_billones"),
                 F.round(F.sum("valor_pagado") / F.sum("valor_contratado") * 100, 1).alias("pct_pagado"))
            .orderBy(F.desc("valor_billones"))
            .limit(10))
display(top10)

# COMMAND ----------

# DBTITLE 1,Gráfico: top 10 entidades
pdf = top10.toPandas()
plt.figure(figsize=(8, 5))
plt.barh(pdf["entidad"].str[:40], pdf["valor_billones"])
plt.gca().invert_yaxis()
plt.title("Top 10 entidades por valor contratado (billones COP)")
plt.xlabel("Billones COP")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Hallazgo:** pocas entidades (Distrito de Medellín, Gobernación de Antioquia…) concentran la mayor parte del valor.
# MAGIC El **% pagado** es muy distinto entre entidades: Envigado 69 %, Medellín 61 %, Gobernación 9 %, ICBF 1 %.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. ¿A quién se contrata? Pymes vs grandes

# COMMAND ----------

# DBTITLE 1,Contratos y valor según si el proveedor es pyme
pyme = (fact.groupBy("es_pyme")
            .agg(F.count("*").alias("contratos"),
                 F.round(F.sum("valor_contrato") / 1e12, 2).alias("valor_billones")))
display(pyme)

# COMMAND ----------

# DBTITLE 1,Gráfico: participación de las pymes
pdf = pyme.toPandas()
etiquetas = ["Pyme" if x else "Grande / sin dato" for x in pdf["es_pyme"]]
fig, (a, b) = plt.subplots(1, 2, figsize=(9, 4))
a.pie(pdf["contratos"], labels=etiquetas, autopct="%1.1f%%"); a.set_title("% de contratos")
b.pie(pdf["valor_billones"], labels=etiquetas, autopct="%1.1f%%"); b.set_title("% del valor")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC **Hallazgo:** las pymes tienen el 13,5 % de los contratos y el 17,7 % del valor: pocos contratos, pero algo
# MAGIC más grandes que el promedio. La mayor parte de la contratación (82 % del valor) va a empresas grandes o sin dato de tamaño.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. ¿Cuánto tarda y cuándo se firma?
# MAGIC Aquí se usa el cruce que Gold hace con la dimensión calendario.

# COMMAND ----------

# DBTITLE 1,Días desde que se publica el proceso hasta que se firma, por modalidad
display(fact.where(F.col("dias_publicacion_a_firma").between(0, 365))
            .groupBy("modalidad_de_contratacion")
            .agg(F.count("*").alias("contratos"),
                 F.round(F.avg("dias_publicacion_a_firma"), 1).alias("dias_promedio"))
            .orderBy(F.desc("contratos"))
            .limit(6))

# COMMAND ----------

# DBTITLE 1,Firmas en festivo y en día no hábil
display(fact.where(F.col("fecha_firma").isNotNull())
            .groupBy("es_festivo", "es_dia_habil")
            .agg(F.count("*").alias("contratos"))
            .orderBy(F.desc("contratos")))

# COMMAND ----------

# MAGIC %md
# MAGIC **Hallazgo:** la contratación directa se firma en pocos días; las licitaciones tardan semanas.
# MAGIC Casi todo se firma en día hábil; las firmas en festivo son muy pocas, pero existen.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Anomalías: lo que las reglas de calidad rechazaron
# MAGIC Lo que **no** llegó a Gold también cuenta la historia.

# COMMAND ----------

# DBTITLE 1,Motivos de rechazo en contratos
# MAGIC %sql
# MAGIC SELECT array_join(error_reasons, ' + ') AS motivo, COUNT(*) AS contratos
# MAGIC FROM contratacion_publica.dql.contratos_rechazados
# MAGIC GROUP BY 1 ORDER BY 2 DESC

# COMMAND ----------

# DBTITLE 1,Los contratos "imposibles" (más de 1 billón de pesos)
# MAGIC %sql
# MAGIC SELECT entidad, estado_contrato, valor_contrato_original
# MAGIC FROM contratacion_publica.dql.contratos_rechazados
# MAGIC WHERE array_contains(error_reasons, 'valor_contrato_desproporcionado')
# MAGIC ORDER BY TRY_CAST(valor_contrato_original AS DECIMAL(38,2)) DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC **Hallazgo:** hay contratos registrados por cientos de miles de billones de pesos (errores de digitación).
# MAGIC Si no se hubieran rechazado, el valor total por año saldría miles de veces inflado y el análisis sería falso.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Respuesta a la pregunta de negocio
# MAGIC
# MAGIC | pregunta | respuesta |
# MAGIC |---|---|
# MAGIC | ¿Qué entidades contratan más? | Pocas entidades concentran la mayor parte del valor (sección 3) |
# MAGIC | ¿Por cuánto? | La contratación crece cada año desde 2021 (sección 2) |
# MAGIC | ¿A qué tipo de proveedor? | 82 % del valor a empresas grandes; las pymes tienen 13,5 % de los contratos y 17,7 % del valor (sección 4) |
# MAGIC | ¿Cuánto se ha pagado? | Muy distinto por entidad: del 1 % (ICBF) al 69 % (Envigado) (sección 3) |
# MAGIC | ¿Qué anomalías hay? | Valores imposibles, fechas al revés, pagos mayores al contrato: todos en DQL (sección 6) |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Políticas de seguridad aplicadas
# MAGIC
# MAGIC 1. **Mínimo privilegio:** el compañero de equipo solo puede **leer** (`USE CATALOG`, `USE SCHEMA`, `SELECT`); no puede modificar tablas ni correr pipelines. El profesor solo puede **ver**.
# MAGIC 2. **Permisos por catálogo:** se dan una vez en `contratacion_publica` y se heredan a todos los esquemas.
# MAGIC 3. **Datos personales fuera:** Bronze trae nombre, documento y género del representante legal y datos bancarios; **Silver no los lleva**.
# MAGIC 4. **Trazabilidad:** cada fila tiene `_processed_at` o `_rejected_at`, y Bronze guarda historial (`DESCRIBE HISTORY`).
# MAGIC
# MAGIC Las dos celdas siguientes son la evidencia.

# COMMAND ----------

# DBTITLE 1,Evidencia 1: quién tiene qué permiso sobre el catálogo
# MAGIC %sql
# MAGIC SHOW GRANTS ON CATALOG contratacion_publica

# COMMAND ----------

# DBTITLE 1,Evidencia 2: columnas con datos personales que están en Bronze y NO en Silver
# MAGIC %sql
# MAGIC SELECT column_name
# MAGIC FROM contratacion_publica.information_schema.columns
# MAGIC WHERE table_schema = 'bronze' AND table_name = 'secop_contratos'
# MAGIC   AND (column_name LIKE '%representante%' OR column_name LIKE '%cuenta%' OR column_name LIKE '%banco%')

# COMMAND ----------

# MAGIC %md
# MAGIC **Evidencia 3 — mínimo privilegio por capa.** El grupo de analistas puede leer `silver`, `dql` y `gold`, pero **no** `bronze`, que es donde están los datos personales. El grupo de lectores (evaluador) lee todas las capas.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON SCHEMA contratacion_publica.bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON SCHEMA contratacion_publica.silver