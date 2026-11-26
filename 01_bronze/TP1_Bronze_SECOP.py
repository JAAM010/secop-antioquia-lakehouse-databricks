# Databricks notebook source
# MAGIC %md
# MAGIC # Trabajo Práctico 1 — Arquitectura e Ingesta en Capa Bronze
# MAGIC
# MAGIC **Asignatura:** Arquitectura y Gestión de Datos Masivos · IUPB
# MAGIC **Caso de estudio:** Contratación pública en Antioquia — SECOP II
# MAGIC **Entorno:** Databricks Free Edition · PySpark · Delta Lake · Unity Catalog
# MAGIC
# MAGIC | Sección | Contenido |
# MAGIC |---|---|
# MAGIC | **1** | Contexto de negocio, fichas técnicas y diccionario de datos |
# MAGIC | **2** | Diagrama de arquitectura |
# MAGIC | **3** | Pipeline de ingesta y carga incremental (PySpark) |
# MAGIC | **4** | Validaciones iniciales y detección de anomalías |
# MAGIC
# MAGIC **Cómo ejecutar:** la primera vez con el widget `modo = inicial`. Después, el Job diario
# MAGIC corre con `modo = incremental`. Todas las cifras de este documento fueron **medidas contra
# MAGIC la API**, no tomadas de la documentación.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Sección 1 · Contexto de Negocio y Resumen de Datos
# MAGIC
# MAGIC ## 1.1 Justificación del dominio
# MAGIC
# MAGIC **SECOP II** (Sistema Electrónico de Contratación Pública) es la plataforma donde, por la
# MAGIC Ley de Transparencia 1712 de 2014, toda entidad estatal colombiana publica sus procesos de
# MAGIC contratación. La administra Colombia Compra Eficiente y es la fuente primaria para auditar
# MAGIC en qué se gasta el presupuesto público.
# MAGIC
# MAGIC El caso de estudio es **la contratación pública del departamento de Antioquia**, y se
# MAGIC construye sobre tres fuentes que se complementan:
# MAGIC
# MAGIC | Fuente | Qué representa | Rol |
# MAGIC |---|---|---|
# MAGIC | **Procesos de Contratación** | La **convocatoria**: lo que el Estado sale a buscar, con precio base y cuántos proveedores respondieron | Transaccional |
# MAGIC | **Contratos Electrónicos** | El **contrato firmado**: lo que efectivamente se acordó, con quién y por cuánto | Transaccional |
# MAGIC | **Festivos de Colombia** | El calendario oficial | Contextual |
# MAGIC
# MAGIC ### Por qué se complementan
# MAGIC
# MAGIC Un proceso **no siempre termina en contrato**: puede declararse desierto o no adjudicarse.
# MAGIC Y un contrato siempre nace de un proceso. Las dos tablas se unen por un identificador
# MAGIC compartido —verificado con muestras reales, 6 de 6 coincidencias—:
# MAGIC
# MAGIC ```
# MAGIC Procesos.id_del_portafolio  ←→  Contratos.proceso_de_compra      (formato CO1.BDOS.nnnnnnn)
# MAGIC ```
# MAGIC
# MAGIC Tener ambas permite responder preguntas que con una sola son imposibles:
# MAGIC
# MAGIC * ¿Qué proporción de las convocatorias queda **desierta**, y cuánto dinero representan?
# MAGIC * ¿El **precio base** de la convocatoria coincide con el valor del contrato firmado?
# MAGIC * ¿Cuánto tarda el Estado entre publicar un proceso y firmar el contrato?
# MAGIC * ¿Hay procesos adjudicados con **cero proveedores invitados**?
# MAGIC
# MAGIC Los festivos añaden la dimensión temporal: permiten medir si la firma de contratos se
# MAGIC concentra antes de festivos y cierres de vigencia.
# MAGIC
# MAGIC ## 1.2 Fichas técnicas por fuente
# MAGIC
# MAGIC ### Fuente A — SECOP II · Procesos de Contratación
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Origen** | Portal de Datos Abiertos de Colombia — `datos.gov.co` |
# MAGIC | **Dataset** | `p6dx-8zbt` · Colombia Compra Eficiente |
# MAGIC | **Método de extracción** | API REST Socrata (SoQL) · JSON · paginación de 100.000 registros |
# MAGIC | **Autenticación** | No requiere |
# MAGIC | **Volumen nacional** | 9.141.730 registros |
# MAGIC | **Volumen Antioquia (alcance)** | **983.360 registros** |
# MAGIC | **Columnas** | 59 (33 texto · 14 numéricas · 11 fechas · 1 URL) |
# MAGIC | **Actualización de la fuente** | Diaria |
# MAGIC | **Rango temporal** | 2015-09-15 → hoy |
# MAGIC | **Estrategia de carga** | **Incremental** por `fecha_de_ultima_publicaci` (poblado en 99,0%) |
# MAGIC
# MAGIC ### Fuente B — SECOP II · Contratos Electrónicos
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Origen** | `datos.gov.co` |
# MAGIC | **Dataset** | `jbjy-vk9h` · Colombia Compra Eficiente |
# MAGIC | **Método de extracción** | API REST Socrata (SoQL) · JSON · paginación de 100.000 |
# MAGIC | **Autenticación** | No requiere |
# MAGIC | **Volumen nacional** | 6.029.001 registros |
# MAGIC | **Volumen Antioquia (alcance)** | **572.507 registros** |
# MAGIC | **Columnas** | 85 (58 texto · 19 numéricas · 7 fechas · 1 URL) |
# MAGIC | **Actualización de la fuente** | Diaria — recarga completa del dataset |
# MAGIC | **Rango temporal** | 2017-02-08 → hoy |
# MAGIC | **Estrategia de carga** | **Append de registros nuevos o modificados** (ver 3.1) |
# MAGIC
# MAGIC ### Fuente C — Festivos de Colombia
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Origen** | Nager.Date — `date.nager.at` |
# MAGIC | **Método** | API REST · JSON · una petición por año |
# MAGIC | **Volumen** | ~18 festivos/año × 10 años ≈ 180 registros |
# MAGIC | **Estrategia** | Carga única (dimensión de referencia) |
# MAGIC
# MAGIC El **tamaño en disco** de cada tabla Delta se mide al final de la Sección 3 con
# MAGIC `DESCRIBE DETAIL`, en lugar de estimarlo.
# MAGIC
# MAGIC ## 1.3 Diccionario de datos inicial
# MAGIC
# MAGIC **Regla de Bronze:** todo llega como texto (`string`). La columna *Tipo origen* es el tipo
# MAGIC que Socrata declara; la conversión ocurrirá en Silver.
# MAGIC
# MAGIC ### Procesos de Contratación — columnas principales
# MAGIC
# MAGIC > ⚠️ **Grano de esta tabla: una adjudicación, no un proceso.** Un proceso grande se
# MAGIC > divide en **lotes** y cada lote se adjudica a un proveedor distinto, así que la fuente
# MAGIC > entrega **una fila por adjudicación**. Ejemplo real medido: `CO1.REQ.927448` tiene
# MAGIC > `numero_de_lotes = 63` y aparece **630 veces**, una por proveedor ganador.
# MAGIC > Por lo tanto **`id_del_proceso` NO es clave primaria** y repetirse es lo esperado
# MAGIC > (36.192 filas de más sobre IDs distintos, verificado contra la API de origen).
# MAGIC
# MAGIC | Columna | Tipo origen | Descripción |
# MAGIC |---|---|---|
# MAGIC | `id_del_proceso` | text | Identificador del proceso (`CO1.REQ.n`). **Se repite** cuando el proceso tiene varios lotes |
# MAGIC | `id_del_portafolio` | text | **Llave de unión** con Contratos (`CO1.BDOS.n`) |
# MAGIC | `numero_de_lotes` | number | Lotes del proceso. Explica la multiplicidad de filas |
# MAGIC | `entidad` / `nit_entidad` | text | Entidad contratante y su NIT |
# MAGIC | `departamento_entidad` / `ciudad_entidad` | text | Ubicación de la entidad |
# MAGIC | `fecha_de_publicacion_del` | calendar_date | Publicación del proceso |
# MAGIC | `fecha_de_ultima_publicaci` | calendar_date | **Marca de agua** del incremental |
# MAGIC | `precio_base` | number | Presupuesto de la convocatoria (COP) |
# MAGIC | `modalidad_de_contratacion` | text | Directa, licitación, mínima cuantía… |
# MAGIC | `proveedores_invitados` | number | Cuántos proveedores fueron invitados |
# MAGIC | `respuestas_al_procedimiento` | number | Cuántas ofertas llegaron |
# MAGIC | `adjudicado` | text | `Si` / `No` |
# MAGIC | `valor_total_adjudicacion` | number | Valor adjudicado (COP) |
# MAGIC | `nombre_del_proveedor` / `nit_del_proveedor_adjudicado` | text | Proveedor ganador |
# MAGIC | `estado_del_procedimiento` | text | Estado del proceso |
# MAGIC
# MAGIC ### Contratos Electrónicos — columnas principales
# MAGIC
# MAGIC | Columna | Tipo origen | Descripción |
# MAGIC |---|---|---|
# MAGIC | `id_contrato` | text | Identificador único del contrato (`CO1.PCCNTR.n`) |
# MAGIC | `proceso_de_compra` | text | **Llave de unión** con Procesos (`CO1.BDOS.n`) |
# MAGIC | `nombre_entidad` / `nit_entidad` | text / number | Entidad contratante |
# MAGIC | `departamento` / `ciudad` | text | Ubicación |
# MAGIC | `proveedor_adjudicado` / `documento_proveedor` | text | Proveedor y su documento |
# MAGIC | `tipo_de_contrato` | text | Prestación de servicios, obra, suministro… |
# MAGIC | `modalidad_de_contratacion` | text | Cómo se seleccionó al proveedor |
# MAGIC | `estado_contrato` | text | En ejecución, terminado, cerrado… |
# MAGIC | `fecha_de_firma` | calendar_date | Firma del contrato |
# MAGIC | `fecha_de_inicio_del_contrato` / `fecha_de_fin_del_contrato` | calendar_date | Vigencia |
# MAGIC | `valor_del_contrato` | number | Valor total (COP) |
# MAGIC | `valor_pagado` / `valor_facturado` / `valor_pendiente_de_pago` | number | Ejecución financiera |
# MAGIC | `ultima_actualizacion` | calendar_date | Última modificación (poblado solo 59%) |
# MAGIC | `nombre_representante_legal`, `n_mero_de_cuenta`… | text | ⚠️ **Datos personales** — se tratan en Silver |
# MAGIC
# MAGIC El diccionario **completo** (59 + 85 columnas) se genera en la celda siguiente directamente
# MAGIC desde los metadatos del portal.

# COMMAND ----------

# DBTITLE 1,1.3 · Diccionario de datos completo (desde los metadatos del portal)
import requests
import pandas as pd

def diccionario(dataset_id: str, nombre: str):
    """Lee la definición oficial de columnas que publica Socrata."""
    meta = requests.get(f"https://www.datos.gov.co/api/views/{dataset_id}.json", timeout=60).json()
    filas = [
        (nombre, c["fieldName"], c["dataTypeName"], "string", c.get("name", ""))
        for c in meta["columns"] if not c["fieldName"].startswith(":")
    ]
    return pd.DataFrame(filas, columns=["fuente", "columna", "tipo_origen", "tipo_bronze", "descripcion"])

dicc = pd.concat([diccionario("p6dx-8zbt", "procesos"), diccionario("jbjy-vk9h", "contratos")])
print(f"Columnas documentadas: {len(dicc)}")
display(spark.createDataFrame(dicc))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Sección 2 · Diagrama de Arquitectura Inicial
# MAGIC
# MAGIC ![Diagrama de arquitectura Bronze](./TP1_diagrama_bronze.drawio.png)
# MAGIC
# MAGIC *Elaborado en Draw.io (`TP1_diagrama_bronze.drawio`). Abajo, la misma arquitectura en
# MAGIC Mermaid como fuente de texto.*
# MAGIC
# MAGIC ```mermaid
# MAGIC flowchart LR
# MAGIC     subgraph FUENTES["Fuentes de origen"]
# MAGIC         A["datos.gov.co\nSECOP II · Procesos\n983.360 registros"]
# MAGIC         B["datos.gov.co\nSECOP II · Contratos\n572.507 registros"]
# MAGIC         C["date.nager.at\nFestivos Colombia\n~180 registros"]
# MAGIC     end
# MAGIC
# MAGIC     A -- "API REST Socrata · JSON\nincremental por fecha_de_ultima_publicaci\nmode(append)" --> P
# MAGIC     B -- "API REST Socrata · JSON\nappend de nuevos o modificados\nanti-join por id + hash" --> K
# MAGIC     C -- "API REST · JSON\ncarga única" --> F
# MAGIC
# MAGIC     subgraph BRONZE["Databricks · Unity Catalog · contratacion_publica.bronze"]
# MAGIC         P[("secop_procesos\nDelta")]
# MAGIC         K[("secop_contratos\nDelta")]
# MAGIC         F[("festivos_colombia\nDelta")]
# MAGIC     end
# MAGIC
# MAGIC     P -. "id_del_portafolio = proceso_de_compra" .- K
# MAGIC
# MAGIC     BRONZE --> S["Silver (siguiente etapa)\ntipado · normalización · PII"]
# MAGIC
# MAGIC     J["Job diario 12:00\nmodo = incremental"] -.-> A
# MAGIC     J -.-> B
# MAGIC ```
# MAGIC
# MAGIC **Lectura del diagrama:** tres fuentes externas entran por HTTP a través de un pipeline
# MAGIC PySpark que escribe tablas Delta en el esquema `bronze`. Un Job programado repite la
# MAGIC ingesta cada día. Las dos tablas transaccionales comparten la llave `CO1.BDOS.n`, que es
# MAGIC lo que las hace complementarias. Ninguna transformación ocurre en esta capa.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Sección 3 · Pipeline de Ingesta y Carga Incremental
# MAGIC
# MAGIC ## 3.1 Reglas de la capa y decisiones de diseño
# MAGIC
# MAGIC | Regla Bronze | Cómo se cumple aquí |
# MAGIC |---|---|
# MAGIC | **Inmutabilidad** | Nombres de columna intactos. Todo se guarda como `string`, sin castear. Nunca se hace `UPDATE`, `DELETE` ni `overwrite` sobre lo cargado. |
# MAGIC | **Auditoría** | Cada fila lleva `_ingested_at = current_timestamp()` y `_source = URL del dataset`. |
# MAGIC | **Persistencia** | Exclusivamente Delta Lake, en Unity Catalog. |
# MAGIC | **Carga incremental** | `mode("append")` en todas las tablas. Se demuestra en 3.6 que el histórico no se reprocesa. |
# MAGIC
# MAGIC ### Por qué cada fuente lleva una estrategia distinta
# MAGIC
# MAGIC Antes de escribir el pipeline se perfiló el comportamiento de cada dataset. Las
# MAGIC estrategias son consecuencia de lo medido:
# MAGIC
# MAGIC **Ninguna de las dos fuentes sirve cargándola por fecha.** El portal recarga el dataset
# MAGIC completo cada día (`:updated_at` idéntico en todas las filas) y no guarda qué registro
# MAGIC cambió. Se midió:
# MAGIC
# MAGIC | Fuente | Fecha candidata | Resultado medido |
# MAGIC |---|---|---|
# MAGIC | Procesos | `fecha_de_ultima_publicaci` | **Nunca cambia**: 0 de 821.416 la actualizaron. Pero en una semana 72 procesos de agosto se adjudicaron y 57 se cerraron |
# MAGIC | Contratos | `ultima_actualizacion` | De 12.309 contratos modificados, **10.330 no movieron la fecha** (pagos, facturación y estado cambian sin tocarla) → se perdería el 84 % |
# MAGIC
# MAGIC Por eso las dos usan **CDC por comparación**: se descarga todo lo del alcance y se compara
# MAGIC contra Bronze. Solo se escribe lo **nuevo o modificado**, como versión nueva con su
# MAGIC `_ingested_at`; lo anterior no se toca.
# MAGIC
# MAGIC | Fuente | Clave de comparación | Detecta |
# MAGIC |---|---|---|
# MAGIC | Contratos | `id_contrato` + hash de 8 campos que cambian | nuevos · modificados |
# MAGIC | Procesos | hash de la **fila completa** (no hay clave única) | nuevos · modificados · **eliminados** |
# MAGIC
# MAGIC ### Paginación segura
# MAGIC
# MAGIC Toda consulta ordena por `:id` (identificador interno único de Socrata). Sin `$order`, el
# MAGIC servidor no garantiza el mismo orden entre páginas y el `$offset` puede repetir y omitir
# MAGIC filas **sin producir error**. Además, antes de descargar se consulta `count(1)` y al
# MAGIC terminar se verifica que lo recibido coincida con lo anunciado.
# MAGIC
# MAGIC ### Tolerancia a fallos de la fuente (medido en producción)
# MAGIC
# MAGIC El Job falló **tres días seguidos** (12, 13 y 14 de septiembre) con:
# MAGIC
# MAGIC ```
# MAGIC ReadTimeout: HTTPSConnectionPool(host='www.datos.gov.co') read timeout=180
# MAGIC ```
# MAGIC
# MAGIC No era el compute ni el código: **el portal de datos abiertos tiene baches de latencia**.
# MAGIC Prueba de ello: el mismo `count(1)` que allí expiró responde en **1,6 s (procesos)** y
# MAGIC **2,7 s (contratos)** cuando el portal está sano. Con un solo intento, un bache de unos
# MAGIC segundos tumba la corrida entera.
# MAGIC
# MAGIC Por eso toda petición pasa por `pedir()`, que aporta:
# MAGIC
# MAGIC | Medida | Valor |
# MAGIC |---|---|
# MAGIC | Timeout por petición | **300 s** (antes 180) |
# MAGIC | Reintentos | **3**, con esperas de 5 s · 15 s · 45 s |
# MAGIC | Si el `count(1)` falla igual | **No aborta**: descarga sin verificación previa y avisa |
# MAGIC
# MAGIC Los reintentos son crecientes a propósito: si la fuente está saturada, insistir de
# MAGIC inmediato la satura más.
# MAGIC
# MAGIC **Nada se pierde mientras tanto.** Como cada corrida compara contra lo ya cargado, la
# MAGIC siguiente corrida exitosa recoge todo lo pendiente: tres días de fallos solo significan
# MAGIC que la próxima corrida trae tres días de cambios.

# COMMAND ----------

# DBTITLE 1,3.2 · Configuración
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from datetime import date, timedelta
import requests, pandas as pd, json, time

dbutils.widgets.dropdown("modo", "inicial", ["inicial", "incremental"], "Modo de carga")
dbutils.widgets.text("departamento", "Antioquia", "Departamento")
dbutils.widgets.text("fecha_corte_inicial", (date.today() - timedelta(days=7)).isoformat(),
                     "Corte de la carga inicial (Procesos)")

MODO         = dbutils.widgets.get("modo")
DEPARTAMENTO = dbutils.widgets.get("departamento")
FECHA_CORTE  = dbutils.widgets.get("fecha_corte_inicial")

CATALOGO = "contratacion_publica"
ESQUEMA  = f"{CATALOGO}.bronze"

FUENTES = {
    "procesos": {
        "dataset": "p6dx-8zbt",
        "tabla":   f"{ESQUEMA}.secop_procesos",
        "filtro":  f"departamento_entidad='{DEPARTAMENTO}'",
    },
    "contratos": {
        "dataset": "jbjy-vk9h",
        "tabla":   f"{ESQUEMA}.secop_contratos",
        "filtro":  f"departamento='{DEPARTAMENTO}'",
    },
}
T_FESTIVOS = f"{ESQUEMA}.festivos_colombia"
PAGINA     = 100000   # máximo verificado que acepta Socrata por petición

def url_dataset(ds):   return f"https://www.datos.gov.co/resource/{ds}.json"
def url_metadata(ds):  return f"https://www.datos.gov.co/api/views/{ds}.json"

print(f"Modo: {MODO} · Departamento: {DEPARTAMENTO} · Esquema destino: {ESQUEMA}")
if MODO == "inicial":
    print(f"Procesos: carga inicial hasta {FECHA_CORTE}; lo posterior lo traerá el incremental.")

# COMMAND ----------

# DBTITLE 1,3.2 · Catálogo y esquemas
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.bronze COMMENT 'Capa Bronze: datos crudos e inmutables de SECOP II, con auditoria de ingesta.'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.silver COMMENT 'Capa Silver: reservada para la siguiente etapa.'")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.gold   COMMENT 'Capa Gold: reservada para la siguiente etapa.'")
print("Catálogo y esquemas listos.")

# COMMAND ----------

# DBTITLE 1,3.3 · Funciones de extracción (API Socrata)
TIMEOUT  = 300          # antes 180; el portal se pone lento a ratos
INTENTOS = 3
ESPERAS  = [5, 15, 45]  # segundos entre reintentos, creciente


def pedir(url: str, params: dict = None, etiqueta: str = ""):
    """Una petición HTTP con reintentos. El portal de datos abiertos tiene baches:
    el Job falló 3 días seguidos por un único ReadTimeout sin reintento."""
    ultimo = None
    for i in range(INTENTOS):
        try:
            r = requests.get(url, params=params, timeout=TIMEOUT)
            r.raise_for_status()
            return r
        except Exception as e:
            ultimo = e
            if i < INTENTOS - 1:
                espera = ESPERAS[i]
                print(f"    reintento {i+1}/{INTENTOS-1} de {etiqueta} en {espera}s ({type(e).__name__})")
                time.sleep(espera)
    raise ultimo


def columnas_oficiales(ds: str) -> list:
    """Lista fija de columnas desde los metadatos. Garantiza el mismo esquema en cada corrida:
    Socrata omite en el JSON los campos nulos, así que sin esto cada página traería columnas distintas."""
    meta = pedir(url_metadata(ds), etiqueta="metadatos").json()
    return [c["fieldName"] for c in meta["columns"] if not c["fieldName"].startswith(":")]


def contar(ds: str, where: str):
    """Cuántas filas anuncia la API. Devuelve None si no responde tras los reintentos:
    en ese caso se descarga igual y se omite la verificación previa, en vez de abortar."""
    try:
        r = pedir(url_dataset(ds), {"$select": "count(1)", "$where": where}, etiqueta="count(1)")
        return int(r.json()[0]["count_1"])
    except Exception as e:
        print(f"  AVISO: el count(1) no respondió ({type(e).__name__}). Se descarga sin verificación previa.")
        return None


def paginas(ds: str, where: str):
    """Generador: entrega la respuesta página por página para no cargar todo en memoria."""
    esperadas = contar(ds, where)
    print(f"  La API anuncia {esperadas:,} registros" if esperadas is not None
          else "  (sin conteo previo: se pagina hasta que la API deje de devolver filas)")
    recibidas, offset = 0, 0
    while esperadas is None or recibidas < esperadas:
        r = pedir(url_dataset(ds),
                  {"$where": where, "$order": ":id", "$limit": PAGINA, "$offset": offset},
                  etiqueta=f"página offset={offset:,}")
        lote = r.json()
        if not lote:
            break
        recibidas += len(lote); offset += len(lote)
        total = f"{esperadas:,}" if esperadas is not None else "?"
        print(f"    página recibida: {recibidas:>9,} / {total}")
        yield lote
    # La verificación de integridad solo aplica si la API sí dio el conteo.
    if esperadas is not None and recibidas != esperadas:
        raise ValueError(f"Descarga incompleta: {recibidas:,} de {esperadas:,}")


def a_bronze(lote: list, columnas: list, source: str):
    """Convierte una página JSON en DataFrame Spark crudo + columnas de auditoría."""
    pdf = pd.DataFrame(lote).reindex(columns=columnas)
    # Socrata entrega algunos campos como objeto (p. ej. urlproceso); se conservan como JSON.
    for c in pdf.columns:
        pdf[c] = pdf[c].map(lambda v: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v)
    pdf = pdf.astype(object).where(pd.notna(pdf), None)
    esquema = StructType([StructField(c, StringType()) for c in columnas])
    return (spark.createDataFrame(pdf, schema=esquema)
                 .withColumn("_ingested_at", F.current_timestamp())
                 .withColumn("_source",      F.lit(source)))


def existe(tabla: str) -> bool:
    return spark.catalog.tableExists(tabla)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.4 Fuente A — Procesos: nuevos, modificados y eliminados
# MAGIC
# MAGIC **Por qué no se usa una fecha.** Se probó cargar por `fecha_de_ultima_publicaci`, pero
# MAGIC esa fecha **nunca cambia** (0 de 821.416 procesos la actualizaron) y el portal no tiene
# MAGIC otra fecha de modificación. Mientras tanto los procesos **sí cambian**: en una semana, de
# MAGIC los publicados en agosto, 72 se adjudicaron, 57 se cerraron y 15 se cancelaron.
# MAGIC
# MAGIC **Por qué se compara la fila completa.** Procesos no tiene clave única: un proceso con
# MAGIC varios lotes tiene una fila por lote, y la fuente trae filas idénticas repetidas.
# MAGIC
# MAGIC | Modo | Qué hace |
# MAGIC |---|---|
# MAGIC | `inicial` | Carga lo publicado hasta `fecha_corte_inicial` |
# MAGIC | `incremental` | 1. Descarga todo a una tabla de paso · 2. Anexa las filas cuyo hash **no existe** en Bronze (nuevas o modificadas) · 3. Registra en `secop_procesos_eliminados` los `id_del_proceso` que ya no están en la fuente |
# MAGIC
# MAGIC La comparación se hace **una sola vez al final** y no página por página: así una fila
# MAGIC repetida en dos páginas no se pierde. Bronze nunca se borra ni se sobrescribe.

# COMMAND ----------

# DBTITLE 1,3.4 · Ingesta de Procesos
cfg    = FUENTES["procesos"]
DS, T  = cfg["dataset"], cfg["tabla"]
cols   = columnas_oficiales(DS)
t0     = time.time()

if MODO == "inicial":
    where = f"{cfg['filtro']} AND (fecha_de_ultima_publicaci <= '{FECHA_CORTE}T00:00:00' OR fecha_de_ultima_publicaci IS NULL)"
    print(f"[procesos] carga inicial · {where}")
    total = 0
    for lote in paginas(DS, where):
        df = a_bronze(lote, cols, url_dataset(DS))
        df.write.format("delta").mode("append").saveAsTable(T)
        total += df.count()
    print(f"[procesos] {total:,} filas anexadas en {time.time()-t0:.0f}s")

else:
    STG    = f"{CATALOGO}.default._stg_secop_procesos"      # tabla de paso, fuera de bronze
    T_ELIM = f"{ESQUEMA}.secop_procesos_eliminados"
    where  = cfg["filtro"]
    print(f"[procesos] incremental · {where}")

    # 1. Descargar todo a la tabla de paso.
    #    overwriteSchema: si la API agrega columnas, la tabla de paso se recrea sin fallar.
    primera = True
    for lote in paginas(DS, where):
        a_bronze(lote, cols, url_dataset(DS)).write.format("delta") \
            .mode("overwrite" if primera else "append") \
            .option("overwriteSchema" if primera else "mergeSchema", "true").saveAsTable(STG)
        primera = False
    recibidas  = spark.table(STG).count()
    esperadas  = contar(DS, where)
    print(f"  tabla de paso: {recibidas:,} filas")

    # 2. Nuevas o modificadas: filas cuyo hash (fila completa) no existe en Bronze
    cols_hash = [c for c in cols if c in spark.table(T).columns]
    fila_hash = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("<NULL>")) for c in cols_hash]), 256)
    en_bronze = spark.table(T).select(fila_hash.alias("_h")).distinct()
    # Las columnas del destino primero (para conservar el orden) y al final las que la
    # API haya agregado; sin esto se perderían en silencio.
    cols_dest  = spark.table(T).columns
    cols_stg   = spark.table(STG).columns
    cols_extra = [c for c in cols_stg if c not in cols_dest]
    # Si la API ELIMINA una columna (pasó el 15-nov-2026 con codigo_pci), la tabla la sigue
    # teniendo: se rellena con nulo en vez de fallar. En Bronze es lo correcto: el dato ya no llega.
    cols_quitadas = [c for c in cols_dest if c not in cols_stg]
    nuevas     = (spark.table(STG).withColumn("_h", fila_hash)
                      .join(en_bronze, "_h", "left_anti")
                      .drop("_h")
                      .select(*[F.col(c) if c in cols_stg else F.lit(None).cast("string").alias(c) for c in cols_dest],
                              *cols_extra))
    if cols_quitadas:
        print(f"  AVISO: la API ya no entrega estas columnas (quedan en nulo) -> {cols_quitadas}")
    n_total = nuevas.count()
    n_modif = nuevas.join(spark.table(T).select("id_del_proceso").distinct(), "id_del_proceso", "left_semi").count()
    if n_total:
        nuevas.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(T)
    if cols_extra:
        print(f"  AVISO: la API agrego columnas nuevas -> {cols_extra}")
    print(f"  anexadas: {n_total:,}  (nuevas: {n_total - n_modif:,} · modificadas: {n_modif:,})")

    # 3. Eliminados: id_del_proceso en Bronze que ya no está en la fuente.
    #    Solo si la descarga está verificada; con una descarga incompleta todo parecería eliminado.
    spark.sql(f"CREATE TABLE IF NOT EXISTS {T_ELIM} (id_del_proceso STRING, _ingested_at TIMESTAMP, _source STRING)")
    if esperadas is None or recibidas != esperadas:
        print(f"  AVISO: descarga no verificada ({recibidas:,} de {esperadas}); no se evalúan eliminados.")
    else:
        elim = (spark.table(T).select("id_del_proceso").where("id_del_proceso IS NOT NULL").distinct()
                  .join(spark.table(STG).select("id_del_proceso").distinct(), "id_del_proceso", "left_anti")
                  .join(spark.table(T_ELIM).select("id_del_proceso"), "id_del_proceso", "left_anti")
                  .withColumn("_ingested_at", F.current_timestamp())
                  .withColumn("_source", F.lit(url_dataset(DS))))
        n_elim = elim.count()
        if n_elim > 0.01 * recibidas:
            print(f"  AVISO: {n_elim:,} eliminados es anormal (>1 %); no se registran. Revisar la fuente.")
        else:
            if n_elim:
                elim.write.format("delta").mode("append").saveAsTable(T_ELIM)
            print(f"  eliminados registrados: {n_elim:,}")

    print(f"[procesos] terminado en {time.time()-t0:.0f}s")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3.5 Fuente B — Contratos: append de nuevos o modificados
# MAGIC
# MAGIC En cada corrida se descarga el dataset completo del departamento y se calcula, para cada
# MAGIC fila entrante, un **hash de los campos que pueden cambiar** (estado, valores, fechas de
# MAGIC fin, actualización). El anti-join contra Bronze por `(id_contrato, hash)` deja pasar
# MAGIC únicamente:
# MAGIC
# MAGIC * contratos **nuevos** (el `id_contrato` no existe), y
# MAGIC * contratos **modificados** (el `id_contrato` existe pero su hash es distinto).
# MAGIC
# MAGIC Lo que no cambió no se reescribe. Lo que cambió entra como versión nueva. Nada se borra.

# COMMAND ----------

# DBTITLE 1,3.5 · Ingesta de Contratos
cfg   = FUENTES["contratos"]
DS, T = cfg["dataset"], cfg["tabla"]
cols  = columnas_oficiales(DS)
t0    = time.time()

CAMPOS_MUTABLES = ["estado_contrato", "valor_del_contrato", "valor_pagado", "valor_facturado",
                   "valor_pendiente_de_pago", "fecha_de_fin_del_contrato", "dias_adicionados",
                   "ultima_actualizacion"]

def con_hash(df):
    return df.withColumn("_h", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in CAMPOS_MUTABLES]), 256))

where = cfg["filtro"]
print(f"[contratos] {MODO} · {where}")

# La fuente agrega columnas con el tiempo (el 2-oct-2026 pasó de 85 a 95: 10 campos
# ambientales y de posconsumo). Sin mergeSchema, Delta rechaza la escritura con
# DELTA_METADATA_MISMATCH y la tabla deja de actualizarse en silencio.
# Con mergeSchema las columnas nuevas se agregan y las filas viejas quedan en NULL,
# que es lo correcto en Bronze: ese dato no existía cuando se cargaron.
if MODO == "inicial" or not existe(T):
    total = 0
    for lote in paginas(DS, where):
        df = a_bronze(lote, cols, url_dataset(DS))
        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(T)
        total += df.count()
    print(f"[contratos] {total:,} filas anexadas en {time.time()-t0:.0f}s")

else:
    # El hash se calcula sobre CAMPOS_MUTABLES, que son fijos: agregar columnas nuevas
    # no dispara falsos "modificados".
    en_bronze = con_hash(spark.table(T)).select("id_contrato", "_h").distinct()
    total = 0
    for lote in paginas(DS, where):
        entrantes = con_hash(a_bronze(lote, cols, url_dataset(DS)))
        nuevas    = entrantes.join(en_bronze, ["id_contrato", "_h"], "left_anti").drop("_h")
        n = nuevas.count()
        if n:
            nuevas.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(T)
        total += n
    print(f"[contratos] {total:,} filas nuevas o modificadas anexadas en {time.time()-t0:.0f}s")

# COMMAND ----------

# DBTITLE 1,3.5 · Fuente C — Festivos de Colombia (carga única)
import math

def a_texto(v):
    """Bronze guarda todo como texto. Esta fuente mezcla tipos que Socrata no tiene:
    booleanos (fixed, global), listas (types) y campos nulos en el 100% de las filas
    (counties, launchYear). Si se dejan a pandas, esos dos últimos se vuelven float NaN
    y Spark falla al recibir un número donde el esquema declara string."""
    if v is None:
        return None
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)

if MODO == "inicial" or not existe(T_FESTIVOS):
    filas = []
    for anio in range(2017, date.today().year + 1):
        r = requests.get(f"https://date.nager.at/api/v3/PublicHolidays/{anio}/CO", timeout=60)
        r.raise_for_status()
        filas.extend(r.json())

    # Se construye la tabla desde el JSON crudo, sin pasar por la inferencia de pandas.
    campos  = list(filas[0].keys())
    datos   = [tuple(a_texto(f.get(c)) for c in campos) for f in filas]
    esquema = StructType([StructField(c, StringType()) for c in campos])

    (spark.createDataFrame(datos, schema=esquema)
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source", F.lit("https://date.nager.at/api/v3/PublicHolidays/{year}/CO"))
          .write.format("delta").mode("append").saveAsTable(T_FESTIVOS))

    fechas = [f["date"] for f in filas]
    print(f"[festivos] {len(filas):,} filas anexadas ({min(fechas)} → {max(fechas)})")
else:
    print("[festivos] dimensión de referencia ya cargada; no se repite en incremental.")

# COMMAND ----------

# DBTITLE 1,3.6 · Evidencia de la carga incremental
# MAGIC %md
# MAGIC ## 3.6 Evidencia: el sistema acumula sin reprocesar
# MAGIC
# MAGIC Dos pruebas, ambas leídas del propio Delta Lake:
# MAGIC
# MAGIC 1. **`DESCRIBE HISTORY`** — cada operación registra `numOutputRows`. En una corrida
# MAGIC    incremental esa cifra debe ser **pequeña** (solo lo nuevo), no el total de la tabla.
# MAGIC 2. **Filas por `_ingested_at`** — cada corrida deja su propio lote. El histórico conserva
# MAGIC    su marca original: nunca se reescribe.

# COMMAND ----------

# DBTITLE 1,3.6 · Historial de operaciones Delta
for nombre, cfg in FUENTES.items():
    print(f"\n=== {cfg['tabla']} ===")
    h = spark.sql(f"DESCRIBE HISTORY {cfg['tabla']}").select("version", "timestamp", "operation",
             F.col("operationMetrics.numOutputRows").alias("filas_escritas")).orderBy(F.desc("version")).limit(6)
    h.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,3.6 · Lotes de ingesta por tabla
# MAGIC %sql
# MAGIC SELECT 'secop_procesos' AS tabla, _ingested_at AS lote, COUNT(1) AS filas
# MAGIC FROM contratacion_publica.bronze.secop_procesos GROUP BY _ingested_at
# MAGIC UNION ALL
# MAGIC SELECT 'secop_contratos', _ingested_at, COUNT(1)
# MAGIC FROM contratacion_publica.bronze.secop_contratos GROUP BY _ingested_at
# MAGIC ORDER BY tabla, lote;

# COMMAND ----------

# DBTITLE 1,3.7 · Tamaño real de las tablas en disco
for t in [FUENTES["procesos"]["tabla"], FUENTES["contratos"]["tabla"], T_FESTIVOS]:
    d = spark.sql(f"DESCRIBE DETAIL {t}").select("numFiles", "sizeInBytes").first()
    n = spark.table(t).count()
    print(f"{t:<55} {n:>10,} filas  {d['sizeInBytes']/1024/1024:>8.1f} MB  {d['numFiles']} archivos")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC # Sección 4 · Validaciones Iniciales y Detección de Anomalías
# MAGIC
# MAGIC **Regla:** aquí solo se **lee y documenta**. Ninguna celda modifica Bronze. Lo detectado
# MAGIC es el insumo para diseñar la capa Silver.
# MAGIC
# MAGIC Como todo llega como texto, las comparaciones numéricas y de fecha se hacen con
# MAGIC `TRY_CAST` dentro de la consulta, sin alterar la tabla.

# COMMAND ----------

# DBTITLE 1,4.1 · Conteo total y registros distintos
# MAGIC %sql
# MAGIC SELECT 'secop_procesos'  AS tabla, COUNT(1) AS filas, COUNT(DISTINCT id_del_proceso) AS ids_distintos,
# MAGIC        MIN(fecha_de_publicacion_del) AS fecha_min, MAX(fecha_de_ultima_publicaci) AS fecha_max
# MAGIC FROM contratacion_publica.bronze.secop_procesos
# MAGIC UNION ALL
# MAGIC SELECT 'secop_contratos', COUNT(1), COUNT(DISTINCT id_contrato),
# MAGIC        MIN(fecha_de_firma), MAX(fecha_de_firma)
# MAGIC FROM contratacion_publica.bronze.secop_contratos
# MAGIC UNION ALL
# MAGIC SELECT 'festivos_colombia', COUNT(1), COUNT(DISTINCT date), MIN(date), MAX(date)
# MAGIC FROM contratacion_publica.bronze.festivos_colombia;

# COMMAND ----------

# DBTITLE 1,4.2 · Nulos por columna
def nulos_por_columna(tabla: str):
    df    = spark.table(tabla)
    total = df.count()
    negocio = [c for c in df.columns if not c.startswith("_")]
    fila = df.agg(*[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in negocio]).first().asDict()
    res  = sorted(((c, n, round(100.0 * n / total, 2)) for c, n in fila.items()), key=lambda x: -x[1])
    print(f"{tabla}: {total:,} filas · {len(negocio)} columnas · "
          f"{sum(1 for _, n, _ in res if n == 0)} sin nulos · {sum(1 for _, _, p in res if p > 50)} con más del 50 % nulo")
    return spark.createDataFrame(res, ["columna", "nulos", "pct_nulos"])

display(nulos_por_columna(FUENTES["procesos"]["tabla"]))

# COMMAND ----------

display(nulos_por_columna(FUENTES["contratos"]["tabla"]))

# COMMAND ----------

# DBTITLE 1,4.2 · Nulos disfrazados: 'No Definido' y similares
# MAGIC %sql
# MAGIC -- Socrata no los marca como NULL, pero semánticamente lo son. Silver debe convertirlos.
# MAGIC SELECT 'procesos.nombre_del_proveedor'  AS columna, COUNT(1) AS filas FROM contratacion_publica.bronze.secop_procesos  WHERE nombre_del_proveedor IN ('No Definido','No Adjudicado')
# MAGIC UNION ALL SELECT 'procesos.ciudad_proveedor',        COUNT(1) FROM contratacion_publica.bronze.secop_procesos  WHERE ciudad_proveedor = 'No Definido'
# MAGIC UNION ALL SELECT 'contratos.ciudad',                 COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE ciudad = 'No Definido'
# MAGIC UNION ALL SELECT 'contratos.documento_proveedor',    COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE documento_proveedor IN ('No Definido','0','')
# MAGIC ORDER BY filas DESC;

# COMMAND ----------

# DBTITLE 1,4.3 · Atípicos en Contratos
# MAGIC %sql
# MAGIC SELECT anomalia, filas FROM (
# MAGIC   SELECT 'Fecha de firma en el futuro'                 AS anomalia, COUNT(1) AS filas FROM contratacion_publica.bronze.secop_contratos WHERE TRY_CAST(fecha_de_firma AS DATE) > CURRENT_DATE()
# MAGIC   UNION ALL SELECT 'Fecha de firma anterior a 2017 (antes de SECOP II)', COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE TRY_CAST(fecha_de_firma AS DATE) < DATE '2017-01-01'
# MAGIC   UNION ALL SELECT 'Fin del contrato anterior al inicio',    COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE TRY_CAST(fecha_de_fin_del_contrato AS DATE) < TRY_CAST(fecha_de_inicio_del_contrato AS DATE)
# MAGIC   UNION ALL SELECT 'Valor del contrato negativo',            COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE TRY_CAST(valor_del_contrato AS DOUBLE) < 0
# MAGIC   UNION ALL SELECT 'Valor del contrato igual a cero',        COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE TRY_CAST(valor_del_contrato AS DOUBLE) = 0
# MAGIC   UNION ALL SELECT 'Valor pagado mayor que el contrato',     COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE TRY_CAST(valor_pagado AS DOUBLE) > TRY_CAST(valor_del_contrato AS DOUBLE)
# MAGIC   UNION ALL SELECT 'Valor > 100.000 millones (revisar)',     COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE TRY_CAST(valor_del_contrato AS DOUBLE) > 1e11
# MAGIC   UNION ALL SELECT 'Valor no numérico (falla el cast)',      COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE valor_del_contrato IS NOT NULL AND TRY_CAST(valor_del_contrato AS DOUBLE) IS NULL
# MAGIC   UNION ALL SELECT 'Estado en minúscula (inconsistencia)',   COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE estado_contrato IN ('terminado','cedido')
# MAGIC   UNION ALL SELECT 'Departamento distinto al filtrado',      COUNT(1) FROM contratacion_publica.bronze.secop_contratos WHERE departamento <> 'Antioquia'
# MAGIC ) ORDER BY filas DESC;

# COMMAND ----------

# DBTITLE 1,4.3 · Atípicos en Procesos
# MAGIC %sql
# MAGIC SELECT anomalia, filas FROM (
# MAGIC   SELECT 'Fecha de publicación en el futuro'            AS anomalia, COUNT(1) AS filas FROM contratacion_publica.bronze.secop_procesos WHERE TRY_CAST(fecha_de_publicacion_del AS DATE) > CURRENT_DATE()
# MAGIC   UNION ALL SELECT 'Precio base negativo',                  COUNT(1) FROM contratacion_publica.bronze.secop_procesos WHERE TRY_CAST(precio_base AS DOUBLE) < 0
# MAGIC   UNION ALL SELECT 'Precio base igual a cero',              COUNT(1) FROM contratacion_publica.bronze.secop_procesos WHERE TRY_CAST(precio_base AS DOUBLE) = 0
# MAGIC   UNION ALL SELECT 'Duración negativa',                     COUNT(1) FROM contratacion_publica.bronze.secop_procesos WHERE TRY_CAST(duracion AS DOUBLE) < 0
# MAGIC   UNION ALL SELECT 'Adjudicado con cero proveedores invitados', COUNT(1) FROM contratacion_publica.bronze.secop_procesos WHERE adjudicado = 'Si' AND TRY_CAST(proveedores_invitados AS INT) = 0
# MAGIC   UNION ALL SELECT 'Adjudicado con cero respuestas',        COUNT(1) FROM contratacion_publica.bronze.secop_procesos WHERE adjudicado = 'Si' AND TRY_CAST(respuestas_al_procedimiento AS INT) = 0
# MAGIC   UNION ALL SELECT 'Sin fecha de última publicación (fuera del incremental)', COUNT(1) FROM contratacion_publica.bronze.secop_procesos WHERE fecha_de_ultima_publicaci IS NULL
# MAGIC   UNION ALL SELECT 'id_del_portafolio nulo (no se puede unir)', COUNT(1) FROM contratacion_publica.bronze.secop_procesos WHERE id_del_portafolio IS NULL
# MAGIC ) ORDER BY filas DESC;

# COMMAND ----------

# DBTITLE 1,4.4 · Duplicados
# Hay que distinguir dos cosas que se confunden fácil:
#
#   DUPLICADO EXACTO  = la misma fila completa repetida. Eso SI seria un defecto de la
#                       ingesta (una pagina descargada dos veces, por ejemplo).
#
#   ID REPETIDO       = el mismo identificador en varias filas. En 'contratos' seria
#                       anomalo; en 'procesos' es el GRANO de la fuente: una fila por
#                       lote adjudicado. Se verifico contra la API de origen y la
#                       proporcion coincide, asi que no lo produce la ingesta.
for nombre, cfg in FUENTES.items():
    df    = spark.table(cfg["tabla"])
    neg   = [c for c in df.columns if not c.startswith("_")]
    llave = "id_del_proceso" if nombre == "procesos" else "id_contrato"

    total      = df.count()
    exactos    = total - df.select(neg).distinct().count()
    ids        = df.select(llave).distinct().count()
    ids_repes  = df.groupBy(llave).count().filter("count > 1").count()

    print(f"\n{cfg['tabla']}")
    print(f"   filas                     : {total:,}")
    print(f"   {llave} distintos".ljust(30) + f": {ids:,}")
    print(f"   filas de mas sobre el id  : {total - ids:,}")
    print(f"   ids que aparecen >1 vez   : {ids_repes:,}")
    print(f"   DUPLICADOS EXACTOS        : {exactos:,}  <-- este es el que debe ser 0")

    if nombre == "procesos" and total > ids:
        # Se comprueba que la multiplicidad la explican los lotes y no un error de carga.
        multi = (df.filter("TRY_CAST(numero_de_lotes AS INT) > 1")
                   .select(llave).distinct().count())
        print(f"   -> ESPERADO: {multi:,} procesos tienen mas de un lote; la fuente entrega")
        print(f"      una fila por adjudicacion. id_del_proceso NO es clave primaria.")

# COMMAND ----------

# DBTITLE 1,4.5 · Integridad de la unión entre fuentes
# MAGIC %sql
# MAGIC -- ¿Cuántos contratos encuentran su proceso? Mide la calidad de la llave, sin modificar nada.
# MAGIC SELECT COUNT(1)                                        AS contratos,
# MAGIC        COUNT(p.id_del_portafolio)                      AS con_proceso,
# MAGIC        ROUND(100.0 * COUNT(p.id_del_portafolio) / COUNT(1), 1) AS pct_enlazados
# MAGIC FROM contratacion_publica.bronze.secop_contratos c
# MAGIC LEFT JOIN (SELECT DISTINCT id_del_portafolio FROM contratacion_publica.bronze.secop_procesos) p
# MAGIC        ON c.proceso_de_compra = p.id_del_portafolio;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4.6 Hallazgos documentados para la capa Silver
# MAGIC
# MAGIC Todo lo anterior se registra sin tocar Bronze. Las correcciones pertenecen a Silver:
# MAGIC
# MAGIC | Hallazgo | Tratamiento propuesto en Silver |
# MAGIC |---|---|
# MAGIC | Todos los campos llegan como texto | Castear valores a `DECIMAL(20,2)`, fechas a `DATE`, contadores a `INT` |
# MAGIC | `estado_contrato` mezcla `terminado` / `Terminado` | Normalizar con `INITCAP` |
# MAGIC | `modalidad_de_contratacion` con variantes casi iguales | Categoría canónica `grupo_modalidad`, conservando el original |
# MAGIC | `'No Definido'`, `'No Adjudicado'` como nulos disfrazados | Convertir a `NULL` |
# MAGIC | Contratos con valor 0 | Marcar con bandera `valor_cero`, no eliminar |
# MAGIC | Contratos con varias versiones (por diseño del append) | Quedarse con la de mayor `_ingested_at` por `id_contrato` |
# MAGIC | **`id_del_proceso` repetido (36.192 filas de más)** | **No es un defecto.** El grano de la fuente es *una adjudicación por lote*. En Silver, separar en dos tablas: `procesos` (una fila por `id_del_proceso`) y `adjudicaciones` (una por lote y proveedor) |
# MAGIC | Procesos adjudicados con cero invitados/respuestas | Bandera de revisión; es un hallazgo de negocio, no un error de datos |
# MAGIC | Datos personales (`nombre_representante_legal`, `identificaci_n_…`, `n_mero_de_cuenta`) | Eliminar los financieros; hashear documentos con SHA-256 (principio de minimización, Ley 1581/2012) |
# MAGIC | Contratos sin proceso enlazable | Conservar; marcar `sin_proceso` para no perderlos en el join |
# MAGIC
# MAGIC ### Coordenadas geográficas
# MAGIC Este dominio no incluye latitud/longitud; el control geográfico se hace por
# MAGIC `departamento` y `ciudad` (ver 4.3: "Departamento distinto al filtrado" debe ser 0).
# MAGIC
# MAGIC ---
# MAGIC ## Operación: Job diario
# MAGIC
# MAGIC | Parámetro | Valor |
# MAGIC |---|---|
# MAGIC | Tarea | Este notebook, `modo = incremental` |
# MAGIC | Compute | Serverless |
# MAGIC | Programación | **Diaria, 12:00** — la fuente recarga hacia las 10:45 a.m.; correr antes traería el día anterior |
# MAGIC | Reintentos | 1 |
# MAGIC
# MAGIC En Free Edition el compute es limitado: una corrida diaria basta porque **la fuente
# MAGIC también se actualiza una vez al día**. Correr más seguido repetiría trabajo sin traer
# MAGIC datos nuevos.
