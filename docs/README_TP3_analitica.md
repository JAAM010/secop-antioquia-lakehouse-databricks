# TP3 — Analítica descriptiva sobre la capa Gold (SECOP II, Antioquia)

**Materia:** Arquitectura y Gestión de Datos Masivos — IUPB
**Equipo:** Jaime Alzate · Jhon Cortés
**Workspace:** Databricks Free Edition · catálogo `contratacion_publica` · cifras al 10-nov-2026

Esta actividad es la continuación del TP2: con las tablas Gold ya construidas, respondemos la pregunta de negocio del proyecto, construimos un dashboard, aplicamos políticas de seguridad y explicamos cómo usamos CRISP-DM.

---

## 1. Pregunta de negocio

> **¿Qué entidades de Antioquia contratan más, por cuánto, a qué tipo de proveedor y cuánto de eso se ha pagado?**

Es dinero público: la pregunta apunta a transparencia (quién contrata y a quién) y a gestión (cuánto tarda, cuánto se ejecuta).

## 2. Datos usados (capa Gold)

| tabla | qué es | filas |
|---|---|---|
| `gold.fact_contratos` | un contrato por fila, con su proceso de origen y el calendario de la firma | 566.712 (541.017 con fecha de firma) |
| `gold.contratacion_mensual_entidad` | resumen por entidad y mes | ~17.600 |
| `dql.contratos_rechazados` / `dql.procesos_rechazados` | lo que no pasó las reglas de calidad, con el motivo | 21.023 / 27.755 |

Gold viene solo de Silver (se ve en el *lineage* de Databricks). Silver + DQL = Bronze: 566.712 + 21.023 = 587.735 contratos; 964.932 + 27.755 = 992.687 procesos.

## 3. Entregables

| entregable | dónde |
|---|---|
| Notebook de análisis descriptivo (Python + SQL, 3 gráficos, 10 tablas, evidencias de seguridad) | `TP2_SECOP_Pipeline/TP3_analitica_descriptiva` |
| Dashboard publicado (2 páginas, 3 filtros, 6 indicadores, 20 gráficos, cuadro de hallazgos) | `TP2_SECOP_Pipeline/TP3 Contratación Pública Antioquia` → *View published* |
| Explicación de CRISP-DM y políticas de seguridad | `TP3_crisp_dm_y_seguridad.md` |
| Guion de la presentación | `TP3_guion_sustentacion.md` |
| Evidencias de seguridad (5 capturas) | `seg1_permisos_catalogo.png` … `seg5_grants_por_capa.png` |

## 4. Qué hicimos (análisis)

| # | análisis | técnica | tabla |
|---|---|---|---|
| 1 | Resumen estadístico del valor, duración y % pagado | `describe`, muestra | fact |
| 2 | Contratos y valor por año | serie anual, gráfico de barras | fact |
| 3 | Top 10 entidades por valor y su % pagado | ranking | agregada |
| 4 | Pymes vs grandes: número y valor | comparación de grupos, tortas | fact |
| 5 | Días de publicación a firma por modalidad; firmas en festivo | cruce contrato ↔ proceso ↔ calendario | fact |
| 6 | Anomalías rechazadas por calidad | cruce Gold ↔ DQL | dql |

## 5. Respuesta a la pregunta de negocio (hallazgos)

| pregunta | respuesta con dato |
|---|---|
| ¿Qué entidades contratan más? | Muy concentrado: Distrito de Medellín 32,7 billones y Gobernación de Antioquia 19,5 billones, casi la mitad del total (106,1 billones entre 696 entidades) |
| ¿Por cuánto y cómo evoluciona? | Crece cada año desde 2021; 2025 cerró con 109.748 contratos y 26,5 billones. El contrato típico está entre 10 y 50 millones; el 81 % es contratación directa |
| ¿A qué tipo de proveedor? | Las pymes tienen el 13,2 % de los contratos y el 17,7 % del valor: pocos contratos, algo más grandes que el promedio. El 82 % del valor va a empresas grandes o sin dato de tamaño |
| ¿Cuánto se ha pagado? | 37,9 % de lo contratado, con diferencias enormes: Medellín 57 %, Gobernación 9 %, ICBF 1 % |
| ¿Cuánto tarda? | Contratación directa: ~2 días entre publicar y firmar; subasta inversa: ~36 días. 3.203 contratos se firmaron en festivo |
| ¿Qué anomalías hay? | 21.023 contratos rechazados por calidad; 346 con valores imposibles de más de 1 billón (hasta 776 mil billones). Sin esas reglas el valor por año saldría inflado miles de veces |

Una hipótesis se corrigió con los datos: creíamos que las pymes ganaban muchos contratos pequeños; en realidad tienen menos contratos pero de mayor valor promedio.

## 6. Dashboard

`TP3 Contratación Pública Antioquia`, publicado con credenciales del dueño (quien lo ve no necesita permisos sobre las tablas).

- **Página 1 — Quién, cuánto y a quién:** indicadores, contratos por mes y por año, top 15 entidades y proveedores, pymes vs grandes, modalidad, tipo de contrato, rango de valor, ciudad. Cuadro "Lo que dicen los datos" con los 6 hallazgos.
- **Página 2 — Ejecución, tiempos y calidad:** % pagado por año, estado de los contratos, tabla de ejecución por entidad, días por modalidad, duración por tipo, día de la semana, festivos, rechazados DQL, contratado vs pagado.
- Filtros: año de firma, entidad, modalidad, estado.
- Se refresca solo: Bronze a las 12:00 y Silver/Gold a las 13:00 todos los días (Job `secop_end_to_end`).

Lección de la Free Edition: la opción *Materialize datasets* al publicar falla (crea una tarea que no arranca); se publica sin ella.

## 7. Políticas de seguridad

Tres roles, tres grupos. Los permisos se dan al grupo, nunca a la persona.

| grupo | quién | qué puede |
|---|---|---|
| `secop_admins` | Jaime | todo: dueño del catálogo, pipelines, jobs y dashboard |
| `secop_analistas` | Jhon | leer `silver`, `dql` y `gold`; **no** `bronze`; usar el warehouse y crear sus notebooks; ver pipelines y jobs |
| `secop_lectores` | profesor | ver carpetas, pipelines, jobs y dashboard; leer datos; sin cómputo propio |

| política | cómo se aplica | evidencia |
|---|---|---|
| Mínimo privilegio | cada rol tiene solo lo que necesita; ninguna persona con permisos sueltos | `seg1`, `seg2`, `seg3`, `SHOW GRANTS` (celda Evidencia 1) |
| Mínimo privilegio por capa | los analistas no ven Bronze, donde están los datos personales | celdas Evidencia 3a / 3b, `seg5` |
| Protección de datos personales | 9 columnas del representante legal y cuentas bancarias se quedan en Bronze; Silver, Gold y el dashboard no las llevan | celda Evidencia 2 |
| Herencia de permisos | un permiso en el catálogo cubre las 4 capas; uno en la carpeta cubre notebooks y dashboard | `seg2` |
| Trazabilidad | `_ingested_at`, `_processed_at`, `_rejected_at`; historial Delta en Bronze; DQL guarda el motivo del rechazo | notebook TP2 de idempotencia |
| Cómputo restringido | solo los analistas usan el warehouse (se quitó *All workspace users*) | SQL Warehouses → Permissions |
| Sin credenciales en el código | la API es pública; el dashboard publicado usa las credenciales del dueño sin exponerlas | notebooks |

## 8. CRISP-DM en el proyecto

| fase | qué se hizo |
|---|---|
| 1. Comprensión del negocio | elegir SECOP II y plantear la pregunta (TP1) |
| 2. Comprensión de los datos | perfilar la API: todo texto, sin fecha de modificación fiable, duplicados y valores raros (TP1) |
| 3. Preparación | Bronze incremental; Silver con tipos y última versión por id; DQL con 8 reglas (TP2) |
| 4. Modelado | Gold: hechos + agregada; análisis descriptivo (TP2 / TP3) |
| 5. Evaluación | cuadres entre capas, prueba de idempotencia, hipótesis contrastadas con datos (TP2 / TP3) |
| 6. Despliegue | Job diario automático, dashboard publicado, permisos por rol (TP3) |

Iteraciones reales: la regla "valor ≤ 1 billón" salió al construir Gold (fase 4 → 3); el cruce por portafolio se rediseñó al medir que no era único (fase 4 → 2); la ingesta se ajustó cuando la API agregó 10 columnas (fase 6 → 3).

## 9. Cumplimiento frente a lo pedido

| criterio | peso | cómo se cumple |
|---|---|---|
| Analítica descriptiva y exploración | 20 % | notebook §1–§5 |
| Cruce de información y respuesta a la pregunta | 20 % | fact ↔ agregada ↔ calendario ↔ DQL; tabla de respuesta (§5 de este README y §7 del notebook) |
| Visualización y comunicación | 15 % | 3 gráficos en Python + dashboard de 2 páginas con hallazgos escritos |
| Políticas de seguridad | 15 % | 3 grupos, mínimo privilegio por capa, datos personales fuera, 5 evidencias |
| CRISP-DM | 15 % | documento con 6 fases y 3 iteraciones |
| Sustentación | 5 % | guion |
| Trabajo en clase | 10 % | avances mostrados en clase |

## 10. Cómo ejecutar

1. Notebook: abrir `TP3_analitica_descriptiva` → *Connect → Serverless* → *Run all* (solo lee Gold; 2–3 min).
2. Dashboard: abrir `TP3 Contratación Pública Antioquia` → *View published*. Para actualizar datos no hay que hacer nada: el Job corre a las 13:00.
3. Si algo falla por cómputo (`RESOURCE_EXHAUSTED`): apagar el SQL Warehouse y esperar 2 minutos; en Free Edition hay un solo cupo.
