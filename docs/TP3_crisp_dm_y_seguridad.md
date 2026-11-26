# TP3 — CRISP-DM aplicado al proyecto y políticas de seguridad

**Materia:** Arquitectura y Gestión de Datos Masivos — IUPB · **Equipo:** Jaime Alzate · Jhon Cortés
**Proyecto:** pipeline de contratación pública de Antioquia (SECOP II) en Databricks, capas Bronze → Silver → DQL → Gold

---

## 1. Pregunta de negocio

> ¿Qué entidades de Antioquia contratan más, por cuánto, a qué tipo de proveedor y cuánto de eso se ha pagado?

Es dinero público: la pregunta apunta a **transparencia** (quién contrata y a quién) y a **gestión** (cuánto tarda, cuánto se ejecuta).

---

## 2. CRISP-DM: qué hicimos en cada fase

CRISP-DM tiene seis fases y es iterativo (se vuelve atrás cuando algo no cuadra). Así se aplicó en el proyecto:

| fase | qué se hizo | dónde está | resultado |
|---|---|---|---|
| **1. Comprensión del negocio** | Elegir SECOP II como fuente y plantear la pregunta: quién contrata, cuánto, a quién, cuánto se paga | TP1 (sección 1 del notebook Bronze) y TP3 (encabezado) | pregunta de negocio y alcance: Antioquia, 2015 → hoy |
| **2. Comprensión de los datos** | Perfilar la API: 2 datasets, 61 y 97 columnas, todo texto; medir que no hay fecha de modificación confiable (84 % de los cambios no la mueven); duplicados y valores raros | TP1 (diccionario de datos, bitácora) | decisión de cargar por comparación de hash y guardar historial en Bronze |
| **3. Preparación de los datos** | Bronze: ingesta incremental diaria. Silver: tipos, estandarización, última versión por id. DQL: 8 reglas de calidad con motivo de rechazo. Calendario con festivos | TP2: pipelines `secop_silver` (5 archivos SQL) | Silver 566.712 contratos y 964.932 procesos; DQL 21.023 + 27.755 rechazados; aceptados + rechazados = Bronze (587.735 / 992.687) |
| **4. Modelado** | Modelo analítico en Gold: tabla de hechos (1 contrato por fila, con su proceso y calendario) y tabla agregada (entidad × mes). Luego el análisis descriptivo | TP2: pipeline `secop_gold`; TP3: notebook `TP3_analitica_descriptiva` | 2 tablas Gold; 6 análisis con gráficos |
| **5. Evaluación** | Cuadres entre capas (Silver + DQL = Bronze); prueba de idempotencia (3 corridas, fotos idénticas); contrastar hallazgos con los datos (una hipótesis sobre pymes resultó falsa y se corrigió) | TP2: `TP2_evidencia_idempotencia`; TP3: hallazgos | resultados verificados, no supuestos |
| **6. Despliegue** | Job `secop_end_to_end` programado todos los días a las 13:00 (Bronze a las 12:00); dashboard publicado que se actualiza solo; permisos por rol (3 grupos) | TP2: Job; TP3: dashboard `TP3 Contratación Pública Antioquia` | solución operando y compartida |

**Iteraciones que hubo (CRISP-DM no es lineal):**
- Al construir Gold (fase 4), el valor total por año daba millones de billones → volvimos a la fase 3 y agregamos la regla "valor ≤ 1 billón" (345 contratos con errores de digitación).
- Al cruzar contratos con procesos, un portafolio tenía varios procesos y duplicaba contratos → volvimos a la fase 2, medimos (19 mil casos) y decidimos elegir un proceso por portafolio.
- El 2-oct la API agregó 10 columnas y Bronze dejó de cargar → se ajustó la ingesta (`mergeSchema`) sin tocar lo demás.

---

## 3. Cómo se relacionan las fases con los resultados

| resultado del análisis (TP3) | fase que lo hizo posible |
|---|---|
| Top entidades con su % pagado | fase 4 (tabla agregada) sobre fase 3 (Silver limpia) |
| Pymes: 13,5 % de los contratos, 17,7 % del valor | fase 3 (`es_pyme` convertido a booleano) + fase 5 (se corrigió la hipótesis inicial) |
| Contratación directa se firma en 2 días; subasta inversa en 36 | fase 4 (cruce contrato ↔ proceso en Gold) |
| 3.173 contratos firmados en festivo | fase 3 (dimensión calendario) + fase 4 (cruce en Gold) |
| Contratos "imposibles" de cientos de miles de billones | fase 3 (reglas DQL); sin ellas el análisis sería falso |

---

## 4. Políticas de seguridad implementadas

| política | cómo se aplicó | evidencia |
|---|---|---|
| **Roles por grupo** | Tres grupos: `secop_admins` (Jaime), `secop_analistas` (Jhon), `secop_lectores` (profesor). Los permisos se dan al grupo, nunca a la persona; cero permisos sueltos en catálogo, esquemas, carpetas, pipelines, jobs, dashboard y warehouse | `SHOW GRANTS ON CATALOG contratacion_publica` (Evidencia 1), `seg1`–`seg3` |
| **Mínimo privilegio por capa** | Los analistas leen `silver`, `dql` y `gold` pero **no** `bronze`, donde están los datos personales; los lectores leen todo; solo los analistas usan el warehouse | Evidencias 3a/3b (`SHOW GRANTS ON SCHEMA`), `seg5` |
| **Permisos por capa, heredados** | Los permisos se dan una vez en el catálogo y se heredan a bronze, silver, dql y gold; no hay permisos sueltos por tabla | pestaña *Permissions* del catálogo |
| **Solo lectura para consumidores** | Analistas y lectores pueden ver y consultar, pero no modificar tablas, archivos del proyecto ni correr pipelines | carpetas (Can View), pipelines y jobs (Can View), `seg2`, `seg3` |
| **Protección de datos personales** | Bronze trae 9 columnas con datos del representante legal (nombre, documento, género, domicilio) y cuentas bancarias. **Silver no las lleva**: Gold y el dashboard nunca las exponen | celda 8.2 del notebook TP3 (lista de columnas que están en Bronze y no en Silver) |
| **Bronze inmutable y trazable** | Bronze solo agrega filas (nunca borra ni actualiza); cada fila tiene `_ingested_at` y `_source`; `DESCRIBE HISTORY` muestra cada carga | `TP2_evidencia_idempotencia`, celda 5 |
| **Rechazados trazables** | Lo que no pasa calidad no se pierde: queda en `dql` con motivo y fecha | tablas `dql.*` |
| **Credenciales fuera del código** | Los notebooks no contienen tokens ni contraseñas; la API de datos.gov.co es pública y se consulta sin credenciales | código de los notebooks |
| **Un solo dueño de los datos** | El catálogo y los pipelines tienen un único *owner*; nadie más puede borrarlos | `DESCRIBE CATALOG contratacion_publica` (owner) |

**Capturas para la entrega** (las toma Jaime): (1) Catalog → `contratacion_publica` → pestaña *Permissions*; (2) carpeta `TP2_SECOP_Pipeline` → *Share*; (3) Job `secop_end_to_end` → *Permissions*; (4) salida de la celda `SHOW GRANTS`.

---

## 5. Entregables de la actividad

| entregable | dónde |
|---|---|
| Notebook de análisis descriptivo | `TP2_SECOP_Pipeline/TP3_analitica_descriptiva` (Python + SQL, 3 gráficos, 10 tablas) |
| Dashboard | `TP2_SECOP_Pipeline/TP3 Contratación Pública Antioquia` (3 indicadores, 5 gráficos, 1 tabla, 3 filtros) |
| Presentación de resultados | guion en `TP3_guion_sustentacion.md` |
| Evidencia de seguridad | sección 4 de este documento + celdas Evidencia 1, 2, 3a y 3b del notebook + capturas `seg1`–`seg5` |
| Explicación de CRISP-DM | secciones 2 y 3 de este documento |
