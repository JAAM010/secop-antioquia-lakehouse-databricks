# Databricks notebook source
# MAGIC %md
# MAGIC # TP4 — Machine Learning sobre la capa Gold: segmentación de entidades (K-Means)
# MAGIC
# MAGIC **Equipo:** Jaime Alzate · Jhon Cortés
# MAGIC
# MAGIC ## Pregunta de negocio
# MAGIC En el TP3 respondimos *qué entidades contratan más*. La pregunta que sigue es:
# MAGIC > **¿Qué tipos de entidad hay en Antioquia según la forma en que contratan?**
# MAGIC
# MAGIC ## ¿Por qué un modelo no supervisado (K-Means)?
# MAGIC - **No hay una etiqueta que predecir.** Nadie ha clasificado a las entidades en "tipos"; eso es justo lo que queremos descubrir.
# MAGIC - **K-Means agrupa lo parecido:** pone en el mismo grupo a las entidades con comportamiento similar (cuánto contratan, a quién, qué tan rápido).
# MAGIC - Es fácil de explicar y de evaluar (método del codo y coeficiente de silueta).
# MAGIC
# MAGIC Alternativas que descartamos:
# MAGIC - *Regresión para predecir el valor del contrato:* los valores son muy asimétricos y las variables disponibles explican poco.
# MAGIC - *Clasificación para predecir el % pagado:* depende sobre todo de la antigüedad del contrato, no del comportamiento de la entidad.
# MAGIC
# MAGIC ## Pasos
# MAGIC 1. Cargar Gold y resumir por entidad · 2. Preparar los datos · 3. Elegir el número de grupos · 4. Entrenar · 5. Interpretar · 6. Visualizar · 7. Guardar
# MAGIC
# MAGIC Cómputo: **Serverless**.

# COMMAND ----------

# DBTITLE 1,Librerías
from pyspark.sql import functions as F
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
from sklearn.preprocessing import StandardScaler
from sklearn.cluster import KMeans
from sklearn.metrics import silhouette_score
from sklearn.decomposition import PCA

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Datos: de Gold a una fila por entidad
# MAGIC La tabla Gold tiene un contrato por fila. El modelo necesita **una fila por entidad**, así que resumimos
# MAGIC el comportamiento de cada una en 7 variables.

# COMMAND ----------

# DBTITLE 1,Cargar la tabla Gold
fact = spark.table("contratacion_publica.gold.fact_contratos").where(F.col("fecha_firma").isNotNull())
print("Contratos con fecha de firma:", fact.count())

# COMMAND ----------

# DBTITLE 1,Selección de variables: resumen por entidad
por_entidad = (fact.groupBy("entidad")
    .agg(F.count("*").alias("contratos"),
         F.percentile_approx("valor_contrato", 0.5).alias("valor_mediano"),
         F.round(F.sum("valor_pagado") / F.sum("valor_contrato") * 100, 1).alias("pct_pagado"),
         F.round(F.avg(F.col("es_pyme").cast("int")) * 100, 1).alias("pct_pyme"),
         F.round(F.avg((F.col("modalidad_de_contratacion") == "Contratación Directa").cast("int")) * 100, 1).alias("pct_directa"),
         F.round(F.avg(F.when(F.col("dias_publicacion_a_firma").between(0, 365), F.col("dias_publicacion_a_firma"))), 1).alias("dias_a_firma"),
         F.round(F.avg((~F.col("es_dia_habil")).cast("int")) * 100, 1).alias("pct_dia_no_habil")))

print("Entidades:", por_entidad.count())
display(por_entidad.orderBy(F.desc("contratos")).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC | variable | qué mide | por qué la elegimos |
# MAGIC |---|---|---|
# MAGIC | `contratos` | cuántos contratos firma | tamaño de la entidad |
# MAGIC | `valor_mediano` | valor típico de un contrato | si contrata cosas grandes o pequeñas (mediana, no promedio, por los valores extremos) |
# MAGIC | `pct_pagado` | cuánto de lo contratado ha pagado | ejecución |
# MAGIC | `pct_pyme` | % de contratos a pymes | a quién contrata |
# MAGIC | `pct_directa` | % por contratación directa | cómo contrata (sin concurso) |
# MAGIC | `dias_a_firma` | días entre publicar y firmar | velocidad |
# MAGIC | `pct_dia_no_habil` | % firmado en festivo o fin de semana | comportamiento atípico |

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Preparación de los datos
# MAGIC 1. **Quitar entidades con menos de 30 contratos:** con tan pocos, sus porcentajes no son confiables.
# MAGIC 2. **Rellenar vacíos** con la mediana (algunas entidades no tienen proceso asociado y no tienen `dias_a_firma`).
# MAGIC 3. **Logaritmo** en `contratos` y `valor_mediano`: hay entidades con 30 contratos y otras con 30.000; el logaritmo acerca las escalas.
# MAGIC 4. **Estandarizar:** K-Means mide distancias; si una variable va de 0 a 100 y otra de 0 a millones, la grande domina. Con `StandardScaler` todas pesan igual.

# COMMAND ----------

# DBTITLE 1,Pasar a pandas y limpiar
df = por_entidad.toPandas()
df = df[df["contratos"] >= 30].reset_index(drop=True)

variables = ["contratos", "valor_mediano", "pct_pagado", "pct_pyme", "pct_directa", "dias_a_firma", "pct_dia_no_habil"]
df[variables] = df[variables].astype(float)
df[variables] = df[variables].fillna(df[variables].median())

print("Entidades que entran al modelo:", len(df))
display(df[variables].describe())

# COMMAND ----------

# DBTITLE 1,Logaritmo y estandarización
X = df[variables].copy()
X["contratos"] = np.log10(X["contratos"])
X["valor_mediano"] = np.log10(X["valor_mediano"])

X_std = StandardScaler().fit_transform(X)
print("Matriz para el modelo:", X_std.shape, "(entidades, variables)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. ¿Cuántos grupos? Método del codo y silueta
# MAGIC K-Means necesita que le digamos cuántos grupos (k) formar. Probamos de 2 a 8 y miramos dos medidas:
# MAGIC - **Inercia (codo):** qué tan compactos son los grupos. Siempre baja al aumentar k; se busca el punto donde deja de bajar rápido (el "codo").
# MAGIC - **Silueta:** de -1 a 1; qué tan bien separado está cada grupo de los demás. Más alto es mejor.

# COMMAND ----------

# DBTITLE 1,Probar k de 2 a 8
resultados = []
for k in range(2, 9):
    modelo = KMeans(n_clusters=k, random_state=42, n_init=10).fit(X_std)
    resultados.append({"k": k, "inercia": modelo.inertia_, "silueta": silhouette_score(X_std, modelo.labels_)})
res = pd.DataFrame(resultados)
display(res)

# COMMAND ----------

# DBTITLE 1,Gráficos: codo y silueta
fig, (a, b) = plt.subplots(1, 2, figsize=(11, 4))
a.plot(res["k"], res["inercia"], marker="o"); a.set_title("Método del codo"); a.set_xlabel("k (número de grupos)"); a.set_ylabel("Inercia")
b.plot(res["k"], res["silueta"], marker="o", color="darkorange"); b.set_title("Coeficiente de silueta"); b.set_xlabel("k (número de grupos)"); b.set_ylabel("Silueta")
plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Entrenar el modelo
# MAGIC Elegimos el k con mejor silueta **entre 3 y 6**: menos de 3 grupos dice muy poco y más de 6 es difícil de interpretar.
# MAGIC `random_state=42` hace que el resultado sea siempre el mismo al volver a ejecutar.

# COMMAND ----------

# DBTITLE 1,K-Means con el k elegido
candidatos = res[(res["k"] >= 3) & (res["k"] <= 6)]
K = int(candidatos.loc[candidatos["silueta"].idxmax(), "k"])

kmeans = KMeans(n_clusters=K, random_state=42, n_init=10).fit(X_std)
df["grupo"] = kmeans.labels_

print("k elegido:", K)
print("Silueta del modelo:", round(silhouette_score(X_std, kmeans.labels_), 3))
print("Entidades por grupo:")
print(df["grupo"].value_counts().sort_index())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Interpretar: ¿cómo es cada grupo?
# MAGIC El modelo solo entrega un número de grupo. Para entenderlo miramos el **valor típico (mediana) de cada variable por grupo**
# MAGIC y algunas entidades de ejemplo.

# COMMAND ----------

# DBTITLE 1,Perfil de cada grupo
perfil = df.groupby("grupo")[variables].median().round(1)
perfil.insert(0, "entidades", df["grupo"].value_counts().sort_index())
display(perfil.reset_index())

# COMMAND ----------

# DBTITLE 1,Ejemplos: las 5 entidades con más contratos de cada grupo
ejemplos = (df.sort_values("contratos", ascending=False)
              .groupby("grupo").head(5)
              .sort_values(["grupo", "contratos"], ascending=[True, False]))
display(ejemplos[["grupo", "entidad", "contratos", "pct_directa", "pct_pyme", "pct_pagado", "dias_a_firma"]])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Visualizar los grupos
# MAGIC Tenemos 7 variables y solo podemos dibujar 2. **PCA** resume las 7 en 2 ejes que conservan la mayor parte de la información;
# MAGIC sirve solo para ver los grupos en un plano.

# COMMAND ----------

# DBTITLE 1,Mapa de entidades en 2 dimensiones (PCA)
pca = PCA(n_components=2, random_state=42)
puntos = pca.fit_transform(X_std)

plt.figure(figsize=(8, 6))
for g in sorted(df["grupo"].unique()):
    m = df["grupo"] == g
    plt.scatter(puntos[m, 0], puntos[m, 1], label=f"Grupo {g}", alpha=0.7)
plt.title("Entidades agrupadas por K-Means (vista en 2 dimensiones)")
plt.xlabel(f"Componente 1 ({pca.explained_variance_ratio_[0]*100:.0f} % de la información)")
plt.ylabel(f"Componente 2 ({pca.explained_variance_ratio_[1]*100:.0f} % de la información)")
plt.legend(); plt.show()

# COMMAND ----------

# DBTITLE 1,Comparación de grupos en tres variables clave
fig, ejes = plt.subplots(1, 3, figsize=(13, 4))
for eje, var, titulo in zip(ejes, ["pct_directa", "pct_pyme", "dias_a_firma"],
                            ["% contratación directa", "% contratos a pymes", "Días de publicación a firma"]):
    perfil[var].plot(kind="bar", ax=eje, color="steelblue")
    eje.set_title(titulo); eje.set_xlabel("Grupo")
plt.tight_layout(); plt.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Guardar el resultado en Gold
# MAGIC Guardamos la tabla con `overwrite`: si el notebook se vuelve a ejecutar, la tabla se reemplaza y no se duplica (idempotente, como en el TP2).

# COMMAND ----------

# DBTITLE 1,Tabla gold.entidades_segmentadas
salida = spark.createDataFrame(df[["entidad", "grupo"] + variables]).withColumn("_processed_at", F.current_timestamp())
(salida.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable("contratacion_publica.gold.entidades_segmentadas"))
print("Filas guardadas:", spark.table("contratacion_publica.gold.entidades_segmentadas").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Conclusiones
# MAGIC
# MAGIC ### Los 4 tipos de entidad que encontró el modelo (344 entidades con 30 contratos o más)
# MAGIC
# MAGIC | grupo | entidades | cómo contratan (valores típicos) | ejemplos | nombre |
# MAGIC |---|---|---|---|---|
# MAGIC | 3 | 161 | 86 % contratación directa, firman en ~3 días, han pagado el 55 %, casi nunca firman en fin de semana | ITM, Colegio Mayor, Pascual Bravo, Distrito de Medellín, Bello | **Contratación directa típica** |
# MAGIC | 0 | 77 | igual de directa (83 %), pero **12 % de las firmas en festivo o fin de semana** (el grupo 3: 2 %) | INDER, Sabaneta, SENA, DANE, ICBF | **Directa con firmas fuera de horario** |
# MAGIC | 2 | 76 | 0 % directa (usan régimen especial), contratos más grandes (mediana 31 millones), **han pagado solo el 11 %** | Gobernación de Antioquia, EDU, ESE Bellosalud | **Régimen especial con baja ejecución** |
# MAGIC | 1 | 30 | 0 % directa, **74 % de los contratos a pymes**, tardan ~28 días en firmar | Dispensario Médico, Policía Metropolitana, Metrosalud | **Concurso abierto con pymes** |
# MAGIC
# MAGIC ### ¿Qué tan bueno es el modelo?
# MAGIC - **Silueta = 0,20** con 4 grupos: los grupos existen pero no están muy separados. Las entidades forman más un continuo que bloques aislados; hay entidades en la frontera entre un grupo y otro.
# MAGIC - Con 2 grupos la silueta fue mejor (0,29), pero solo separaba "usa contratación directa / no la usa". Elegimos 4 porque cada grupo tiene un perfil claro e interpretable; perdemos algo de separación a cambio de información útil.
# MAGIC - La variable que más separa los grupos es **% de contratación directa**; después, **% a pymes** y **firmas en día no hábil**.
# MAGIC - Limitaciones: es una foto del comportamiento acumulado 2017–2026; el **% pagado** está influido por la antigüedad de los contratos; y K-Means asume grupos de forma redonda, por eso es sensible a valores extremos (lo mitigamos con logaritmo y estandarización).
# MAGIC
# MAGIC ### ¿Qué valor aporta al proyecto?
# MAGIC 1. **Priorizar control:** el grupo 0 (firmas fuera de horario) y el grupo 2 (baja ejecución de pagos) son los candidatos naturales para revisión o auditoría.
# MAGIC 2. **Comparar entidades con sus pares:** en vez de comparar el ICBF con la Gobernación, se compara cada entidad con las de su mismo grupo.
# MAGIC 3. **Política de pymes:** el grupo 1 muestra que el concurso abierto es donde más llegan las pymes; las entidades de contratación directa les dan muy poco.
# MAGIC 4. **Se actualiza solo:** la tabla `gold.entidades_segmentadas` puede recalcularse cada vez que corre el Job, y conectarse al dashboard como un filtro más.
# MAGIC
# MAGIC ### Respuesta a la pregunta de negocio
# MAGIC > En Antioquia hay **cuatro formas de contratar**: la contratación directa típica (casi la mitad de las entidades), la directa con firmas fuera de horario, el régimen especial con baja ejecución de pagos y el concurso abierto que favorece a las pymes.
