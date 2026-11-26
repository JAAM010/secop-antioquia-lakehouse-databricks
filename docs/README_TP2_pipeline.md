# TP2 — Pipeline ETL end-to-end SECOP II (Antioquia)

**Materia:** Arquitectura y Gestión de Datos Masivos — IUPB
**Equipo:** Jaime Alzate · Jhon Cortés
**Workspace:** Databricks Free Edition · catálogo `contratacion_publica`

Pipeline de extremo a extremo sobre los datos de contratación pública de Antioquia (SECOP II, datos.gov.co) que ya estaban en Bronze desde el TP1. Procesa hacia Silver aplicando reglas de calidad, guarda los registros rechazados en un esquema DQL con su motivo, construye Gold y ejecuta todo con un Job de Databricks de forma idempotente.

---

## 1. Arquitectura

```
API SECOP II ──▶ BRONZE ──▶ SILVER ──▶ GOLD
 (datos.gov.co)    │           │
                   │           └──▶ DQL (rechazados + motivo)
                   │
              (TP1: ingesta incremental diaria)
```

| capa | esquema | tablas | cómo se escribe |
|---|---|---|---|
| Bronze | `bronze` | `secop_procesos`, `secop_contratos`, `festivos_colombia` | notebook del TP1: `append` solo de filas nuevas o modificadas (anti-join por hash) |
| Silver | `silver` | `procesos`, `contratos`, `dim_calendario` | vistas materializadas (pipeline `secop_silver`) |
| DQL | `dql` | `procesos_rechazados`, `contratos_rechazados` | vistas materializadas (mismo pipeline) |
| Gold | `gold` | `fact_contratos`, `contratacion_mensual_entidad` | vistas materializadas (pipeline `secop_gold`) |

## 2. Estructura de la carpeta `TP2_SECOP_Pipeline`

```
TP2_SECOP_Pipeline/
├── README.md
├── secop_silver/transformations/
│   ├── silver_procesos.sql        Silver procesos: última versión por id, tipos, 2 reglas
│   ├── silver_contratos.sql       Silver contratos: última versión por id, tipos, 4 reglas
│   ├── silver_dim_calendario.sql  dimensión calendario 2017-2026 con festivos
│   ├── dql_procesos.sql           rechazados de procesos, con error_reasons
│   └── dql_contratos.sql          rechazados de contratos, con error_reasons
├── secop_gold/transformations/
│   ├── gold_fact_contratos.sql    tabla de hechos: 1 contrato por fila + proceso + calendario
│   └── gold_contratacion_mensual.sql  agregada: entidad × mes
└── TP2_evidencia_idempotencia     cuaderno con la prueba de idempotencia (fotos + MERGE)
```

Job: **`secop_end_to_end`** → tareas `bronze_ingesta` (notebook TP1) → `silver` (pipeline) → `gold` (pipeline), en serie.

## 3. Silver — transformaciones

- **Unicidad:** Bronze guarda cada cambio de un registro como una fila nueva (historial). Silver se queda con la **última versión por id** (`ROW_NUMBER() ... ORDER BY _ingested_at DESC`).
- **Tipos:** fechas `2022-07-14T00:00:00.000` → `DATE` con `try_to_timestamp`; valores `'28796267'` → `DECIMAL(20,2)` con `TRY_CAST`; conteos → `INT`; `adjudicado`/`es_pyme` → `BOOLEAN`.
- **Estandarización:** `TRIM` + `INITCAP` en estados, modalidades, tipos y ciudades.
- **Calendario:** un día por fila 2017-2026 (`sequence`) con festivos de Bronze agrupados por fecha (el 1-jul-2019 y el 30-jun-2025 tienen dos festivos el mismo día).

## 4. Reglas de calidad y DQL

Las reglas se aplican **en el `WHERE` de la vista Silver**; la vista DQL es la misma consulta con el filtro invertido, más `error_reasons` (lista de reglas incumplidas), `_rejected_at` y los valores originales de los campos que fallaron (`*_original`) para poder corregirlos.

| tabla | regla | motivo en `error_reasons` | rechaza | por qué |
|---|---|---|---|---|
| procesos | `precio_base` nulo, no numérico o ≤ 0 | `precio_base_invalido` | 18.185 | sin presupuesto no se puede analizar valor |
| procesos | `fecha_de_publicacion_del` inválida | `fecha_publicacion_invalida` | 9.777 | la fecha ordena todo el análisis |
| contratos | `valor_del_contrato` nulo, no numérico o ≤ 0 | `valor_contrato_invalido` | 19.998 | contrato sin valor = dato incompleto |
| contratos | `fecha_fin < fecha_inicio` | `fecha_fin_antes_de_inicio` | 189 | fecha imposible |
| contratos | `valor_pagado > valor_del_contrato` | `pagado_mayor_que_contratado` | 435 | regla de negocio |
| contratos | `valor_del_contrato > 1 billón` | `valor_contrato_desproporcionado` | 345 | errores de digitación (hasta 776.118 billones) |

Cuadre: **aceptados + rechazados = ids únicos de Bronze** → procesos 952.986 + 27.380 = 980.366 · contratos 562.230 + 20.962 = 583.192. Ningún id está en las dos tablas.

## 5. Gold

- **`fact_contratos`** (562.230 filas, `CLUSTER BY (fecha_firma, entidad)`): un contrato por fila, unido a su proceso (`proceso_de_compra = id_del_portafolio`; como un portafolio puede tener varios procesos, se elige uno: el adjudicado y más reciente) y al calendario por fecha de firma. Trae `duracion_dias`, `pct_pagado`, `dias_publicacion_a_firma`, `es_festivo`, `es_dia_habil`.
- **`contratacion_mensual_entidad`** (17.371 filas): entidad × mes → contratos, valor contratado, valor pagado, % pagado, pymes, firmados en festivo / día no hábil.

## 6. Idempotencia

| capa | estrategia | efecto al re-ejecutar |
|---|---|---|
| Bronze | `append` solo de filas nuevas o modificadas (anti-join por hash) | una fila que ya existe no se inserta otra vez |
| Silver / DQL / Gold | `CREATE OR REFRESH MATERIALIZED VIEW` | cada refresh recalcula completo desde la capa anterior (sobrescritura controlada); los rechazados no se acumulan |

**Prueba** (cuaderno `TP2_evidencia_idempotencia`): foto de conteos `antes` → Job → foto `corrida_1` → Job → foto `corrida_2`. Las tres fotos son **idénticas en las 9 tablas** y en todas `filas = ids_unicos` (en Bronze `filas > ids` por diseño: historial). El historial Delta de Bronze no registró escrituras nuevas en las dos corridas. Además, demo del patrón `MERGE` ejecutado dos veces → 1 fila, no 2.

## 7. Cómo ejecutar

1. Jobs & Pipelines → `secop_end_to_end` → **Run now** (~22 min: Bronze 19 + Silver 1,5 + Gold 1,5).
2. Para refrescar solo Silver o Gold: abrir el pipeline → **Run pipeline**.
3. Para la evidencia: cuaderno `TP2_evidencia_idempotencia`, celda 2 con la etiqueta de la corrida y luego celda 3.

Nota (Free Edition): hay un solo cupo de cómputo serverless; no correr dos pipelines a la vez ni tener el SQL Warehouse encendido mientras corre el Job (`RESOURCE_EXHAUSTED`).

## 8. Fuente de datos

- Procesos: https://www.datos.gov.co/resource/p6dx-8zbt (SECOP II — Procesos de contratación)
- Contratos: https://www.datos.gov.co/resource/jbjy-vk9h (SECOP II — Contratos electrónicos)
- Festivos: API Nager.Date (Colombia)
