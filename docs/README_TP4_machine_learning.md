# TP4 — Machine Learning sobre la capa Gold (SECOP II, Antioquia)

**Materia:** Arquitectura y Gestión de Datos Masivos — IUPB
**Equipo:** Jaime Alzate · Jhon Cortés
**Workspace:** Databricks Free Edition · catálogo `contratacion_publica` · cifras de la corrida del modelo (Gold al 14-nov-2026)

Esta evaluación final cierra el proyecto: sobre la capa Gold que construimos en el TP2 y analizamos en el TP3 entrenamos un modelo de Machine Learning. Lo evaluamos, lo interpretamos y documentamos el proceso completo, de la ingesta al modelo.

---

## 1. Pregunta de negocio y tipo de modelo

> **¿Qué tipos de entidad pública hay en Antioquia según la forma en que contratan?**

El TP3 mostró que las entidades no se comportan igual: unas firman casi todo por contratación directa en 2 días y otras hacen concursos de un mes. Unas pagan el 57 % de lo contratado y otras el 1 %. La pregunta busca organizar esas diferencias en tipos que sirvan para el control y la comparación.

| opción | ¿se usó? | por qué |
|---|---|---|
| **Agrupamiento K-Means (no supervisado)** | ✅ elegido | No existe una etiqueta que predecir: nadie ha clasificado a las entidades en tipos, eso es lo que se quiere descubrir. Se evalúa con codo y silueta. |
| Regresión del valor del contrato | ❌ descartado | Los valores son muy asimétricos y las variables disponibles explican poco; el error sería muy grande. |
| Clasificación del % pagado | ❌ descartado | Depende sobre todo de la antigüedad del contrato y no del comportamiento de la entidad. |

## 2. Proceso de punta a punta

```
API datos.gov.co ──► Bronze ──► Silver + DQL ──► Gold ──► Analítica + dashboard ──► Modelo K-Means
   (SECOP II)        (TP1)        (TP2)          (TP2)          (TP3)                   (TP4)
                   └──────── Job secop_end_to_end, diario 13:00 ────────┘
```

| capa | qué hace | cifras |
|---|---|---|
| **Bronze** (TP1) | descarga diaria de la API filtrada a Antioquia; compara cada fila por su hash SHA-256 y solo agrega lo nuevo o cambiado; guarda el historial | 1,8 M filas para 588 mil contratos (al 14-nov) |
| **Silver + DQL** (TP2) | última versión por contrato, tipos correctos; 8 reglas de calidad; lo que falla va a DQL con el motivo | 566.712 + 21.023 = 587.735 (cuadra con Bronze) |
| **Gold** (TP2) | tabla de hechos (un contrato con su proceso y su calendario) y tabla agregada por entidad y mes; idempotente | 566.712 contratos |
| **Analítica** (TP3) | notebook descriptivo, dashboard de 2 páginas y seguridad por roles | ver `README_TP3.md` |
| **Modelo** (TP4) | segmentación de entidades con K-Means; resultado guardado en Gold | 344 entidades en 4 grupos |

## 3. Entregables

| entregable | dónde |
|---|---|
| Notebook del modelo (23 celdas, con salidas guardadas) | Databricks: `TP2_SECOP_Pipeline/TP4_machine_learning` · código en `TP4_machine_learning.py` |
| Tabla con el resultado | `contratacion_publica.gold.entidades_segmentadas` (344 filas: entidad, grupo y sus 7 variables) |
| Presentación del proceso completo | `TP4_presentacion_SECOP_ML.pptx` y `TP4_presentacion_SECOP_ML.pdf` (15 diapositivas) |
| Guion de sustentación | `TP4_guion_sustentacion.md` |

## 4. Preparación desde Gold

**Origen:** `gold.fact_contratos`, solo los contratos con fecha de firma (543.036). Gold tiene un contrato por fila y el modelo necesita **una fila por entidad**, así que se resume con Spark (`groupBy` + `agg`) → 697 entidades.

| variable | qué mide | cómo se calcula |
|---|---|---|
| `contratos` | tamaño de la entidad | número de contratos |
| `valor_mediano` | contratos grandes o pequeños | mediana del valor (`percentile_approx`); no el promedio, que se dispara con pocos contratos gigantes |
| `pct_pagado` | ejecución | valor pagado / valor contratado × 100 |
| `pct_pyme` | a quién contrata | % de contratos con `es_pyme` = sí |
| `pct_directa` | cómo contrata | % de contratos por *Contratación Directa* |
| `dias_a_firma` | velocidad | promedio de días de publicación a firma (solo entre 0 y 365, para quitar errores de fecha) |
| `pct_dia_no_habil` | firmas fuera de horario | % de contratos firmados en festivo o fin de semana (sale del calendario de Gold) |

| paso | qué se hizo | por qué | resultado |
|---|---|---|---|
| 1 | Quitar entidades con menos de 30 contratos | con pocos contratos un porcentaje no es confiable | 344 entidades |
| 2 | Rellenar vacíos con la mediana | K-Means no acepta nulos | — |
| 3 | `log10` en `contratos` y `valor_mediano` | van de 30 a 70 mil y de miles a miles de millones; el logaritmo acerca las escalas | — |
| 4 | Estandarizar (`StandardScaler`) | K-Means mide distancias; sin esto, la variable con números más grandes domina | matriz 344 × 7 |

## 5. Implementación del modelo

- **Algoritmo:** `KMeans` de scikit-learn. Spark hace el trabajo pesado (resumir 543 mil contratos) y, como quedan 344 filas que caben en memoria, el modelo se entrena con sklearn, igual que en clase.
- **Cómo funciona:**
  1. Se fija el número de grupos (k).
  2. Se ponen k centros.
  3. Cada entidad se asigna al centro más cercano.
  4. Cada centro se mueve al promedio de sus entidades.
  5. Se repiten los pasos 3 y 4 hasta que nada cambie.
- **Parámetros:** `n_clusters=4`, `random_state=42` (resultado reproducible), `n_init=10` (10 arranques distintos; se queda con el mejor).
- **Elección de k:** se probó k = 2 a 8 y se eligió la mejor silueta **entre 3 y 6**. Con menos de 3 grupos el modelo dice muy poco y con más de 6 es difícil de interpretar.
- **Salida:** la tabla `gold.entidades_segmentadas`, escrita con `overwrite`. Si se vuelve a correr, se reemplaza y no se duplica (idempotente, como el TP2).

## 6. Evaluación e interpretación

| k | 2 | 3 | **4** | 5 | 6 | 7 | 8 |
|---|---|---|---|---|---|---|---|
| Silueta | 0,287 | 0,187 | **0,204** | 0,180 | 0,192 | 0,201 | 0,201 |
| Inercia | ≈1.846 | ≈1.639 | **≈1.450** | ≈1.320 | ≈1.197 | ≈1.085 | ≈988 |

- **Silueta:** va de −1 a 1 y mide si cada entidad está más cerca de su grupo que del grupo vecino. **0,20 indica una estructura débil pero real**: los grupos existen, aunque las entidades forman más un continuo que bloques separados.
- **k = 2** tiene mejor silueta (0,29), pero solo separa "usa contratación directa o no", algo que ya sabíamos. k = 4 agrega información nueva.
- **Inercia (codo):** baja de forma pareja y no muestra un codo claro. Por eso la decisión se apoya en la silueta.

**Los 4 grupos** (mediana de cada variable por grupo):

| grupo | nombre | entidades | % directa | % pyme | % pagado | días a firma | % día no hábil | ejemplos |
|---|---|---|---|---|---|---|---|---|
| 3 | Contratación directa típica | 161 | 86,5 | 14,7 | 55,3 | 2,9 | 1,9 | ITM, Pascual Bravo, Distrito de Medellín |
| 0 | Directa con firmas fuera de horario | 77 | 83,5 | 15,1 | 48,0 | 2,8 | **12,3** | INDER, Sabaneta, SENA, ICBF |
| 2 | Régimen especial con baja ejecución | 76 | 0,0 | 33,0 | **10,8** | 4,4 | 1,6 | Gobernación, EDU, ESE Bellosalud |
| 1 | Concurso abierto con pymes | 30 | 0,2 | **73,8** | 18,7 | **27,8** | 1,4 | Dispensario Médico, Policía Metropolitana, Metrosalud |

Lo que más separa a los grupos: el % de contratación directa, luego el % a pymes y luego las firmas en día no hábil.

**Limitaciones:**
- **Foto acumulada de 2017 a hoy:** una entidad pudo cambiar su forma de contratar en ese tiempo.
- **El % pagado castiga a quien tiene contratos recientes,** que todavía no se han pagado.
- **K-Means supone grupos redondos y es sensible a los extremos.** Se mitigó con logaritmo y estandarización.
- **Solo entran 344 de las 697 entidades.**

**Valor para el negocio:**
- **Priorizar el control:** los grupos con firmas fuera de horario y con baja ejecución son los primeros candidatos a revisión.
- **Comparar a cada entidad con sus pares,** las de su mismo tipo, y no con todas.
- **Política de pymes:** las pymes llegan por concurso abierto; la contratación directa casi no las incluye.
- **El resultado se puede actualizar:** el job refresca Gold cada día y el notebook puede añadirse como tarea final.

## 7. Visualizaciones

| gráfico | dónde | qué muestra |
|---|---|---|
| Codo y silueta (k = 2…8) | notebook celda 11 · diapositiva 8 | por qué k = 4 |
| Mapa PCA de las 344 entidades por grupo | notebook celda 18 · diapositiva 10 | los grupos en 2 ejes (33 % + 15 % = 48 % de la información); se ven zonas con fronteras que se tocan |
| Barras de % directa, % pyme y días a firma por grupo | notebook celda 19 · diapositiva 11 | qué diferencia a cada grupo |
| Tabla de perfiles y ejemplos por grupo | notebook celdas 15 y 16 · diapositiva 9 | el nombre de cada grupo |

## 8. CRISP-DM en todo el proyecto

| fase | qué se hizo |
|---|---|
| 1. Comprensión del negocio | pregunta descriptiva (TP1/TP3) y pregunta de segmentación (TP4) |
| 2. Comprensión de los datos | perfilado de la API: todo llega como texto, hay duplicados y valores raros (TP1) |
| 3. Preparación | Bronze incremental, Silver y DQL con 8 reglas (TP2); variables por entidad, logaritmo y estandarización (TP4) |
| 4. Modelado | Gold (TP2) y K-Means (TP4) |
| 5. Evaluación | cuadres entre capas e idempotencia (TP2); silueta, codo e interpretación de los grupos (TP4) |
| 6. Despliegue | job diario, dashboard publicado, permisos por rol (TP3) y tabla `gold.entidades_segmentadas` (TP4) |

Iteraciones reales:
- La regla "valor ≤ 1 billón" salió al construir Gold.
- El cruce por portafolio se rediseñó cuando medimos que no era único.
- La ingesta se ajustó dos veces: cuando la API agregó columnas y cuando el 15-nov-2026 dejó de entregar `codigo_pci`. En ese caso el job falló, y desde entonces una columna eliminada queda en nulo en vez de romper la carga.

## 9. Cumplimiento frente a lo pedido

| criterio | peso | cómo se cumple |
|---|---|---|
| Preparación de datos desde Gold | 15 % | §4: resumen con Spark desde `gold.fact_contratos`, 7 variables justificadas, filtro, logaritmo y estandarización (celdas 3–8) |
| Implementación del modelo | 25 % | §5: K-Means justificado frente a regresión y clasificación; búsqueda de k; modelo reproducible; resultado guardado en Gold (celdas 10–13, 21) |
| Evaluación e interpretación | 20 % | §6: silueta e inercia para k = 2…8, perfiles con nombre, ejemplos, limitaciones y valor (celdas 15–16 y §8 del notebook) |
| Visualización | 10 % | §7: 4 visualizaciones en el notebook, llevadas a la presentación |
| Documentación end-to-end | 20 % | presentación de 15 diapositivas: fuente → Bronze → Silver/DQL → Gold → analítica → modelo → evaluación → CRISP-DM; este README |
| Sustentación | 5 % | `TP4_guion_sustentacion.md` |

## 10. Cómo ejecutar

1. Verificar en **Jobs & Pipelines** que `secop_end_to_end` no esté corriendo. Corre a las 13:00 y tarda unos 30 min. En Free Edition hay un solo cupo de cómputo.
2. Abrir `TP2_SECOP_Pipeline/TP4_machine_learning` → *Connect → Serverless* → *Run all* (2–3 min). Solo lee Gold y reescribe `gold.entidades_segmentadas`.
3. Con los mismos datos, `random_state=42` da los mismos grupos. Si Gold se actualizó, las cifras pueden cambiar un poco y el nombre de cada grupo se confirma en la tabla de perfiles (celda 15).
4. Si sale `RESOURCE_EXHAUSTED`: apagar el SQL Warehouse, esperar 2 minutos y volver a intentar.

**Acceso:** el notebook y la tabla heredan los permisos de la carpeta y del esquema `gold`:
- `secop_analistas` (Jhon): lee el notebook y consulta la tabla.
- `secop_lectores` (profesor): ve el notebook con las salidas guardadas y puede leer la tabla.
- Ningún permiso está a nombre de una persona.
