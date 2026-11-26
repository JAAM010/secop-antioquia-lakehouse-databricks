# Contratación pública de Antioquia — Lakehouse en Databricks, de la API al Machine Learning

Proyecto de la materia **Arquitectura y Gestión de Datos Masivos** (Institución Universitaria Pascual Bravo, Ingeniería de Software, 10.º semestre, 2026).

**Autores:** Jaime Alzate · Jhon Cortés

Pipeline de datos de punta a punta sobre la contratación pública de Antioquia publicada en **SECOP II** (datos abiertos de datos.gov.co). Se construyó en **Databricks Free Edition** con arquitectura medallón, reglas de calidad, orquestación diaria, gobierno de acceso por roles, analítica descriptiva y un modelo de **segmentación de entidades con K-Means**.

![Pipeline end-to-end en Databricks](img/pipeline_end_to_end.png)

---

## Preguntas de negocio

1. **Descriptiva (TP3):** ¿qué entidades contratan más, por cuánto, a qué tipo de proveedor y cuánto de eso se ha pagado?
2. **Machine Learning (TP4):** ¿qué tipos de entidad pública hay según la forma en que contratan?

## Arquitectura

```
API datos.gov.co ──► Bronze ──► Silver + DQL ──► Gold ──► Analítica + dashboard ──► Modelo K-Means
   (SECOP II)       (Delta)    (pipeline SQL)  (pipeline SQL)      (TP3)                 (TP4)
                  └──────────── Job secop_end_to_end, diario 13:00 ────────────┘
```

| capa | qué hace | tecnología |
|---|---|---|
| **Bronze** | Descarga diaria de procesos y contratos filtrados a Antioquia. Cada fila se compara por su hash SHA-256 y solo se agrega lo nuevo o lo que cambió, así queda el historial de versiones. Si la API agrega columnas, la tabla las acepta (`mergeSchema`); si las quita, quedan en nulo en vez de romper la carga. | PySpark, Delta Lake |
| **Silver** | Última versión de cada contrato y proceso (`ROW_NUMBER`), tipos correctos (fechas, decimales) y una dimensión calendario con festivos de Colombia. | Lakeflow Declarative Pipelines (SQL, vistas materializadas) |
| **DQL** (*data quality layer*) | Lo que no pasa las reglas de calidad queda en cuarentena con el motivo (`error_reasons`). Ejemplos: valor ≤ 0, fin antes que inicio, pagado mayor que el valor, valor mayor a 1 billón de pesos. | SQL |
| **Gold** | Tabla de hechos con un contrato por fila, cruzado con su proceso y con el calendario, y una tabla agregada por entidad y mes. Idempotente: correrla dos veces da lo mismo. | SQL |
| **Orquestación** | Job `secop_end_to_end`: Bronze → Silver → Gold en serie, programado todos los días. | Databricks Jobs |
| **Gobierno** | Unity Catalog con 3 grupos (admins, analistas, lectores) y mínimo privilegio por capa. Los analistas no ven Bronze, donde están los datos personales, y no hay permisos dados a personas, solo a grupos. | Unity Catalog |

**Cuadre entre capas:** Silver + DQL = registros distintos de Bronze. Por ejemplo, 566.712 + 21.023 = 587.735 contratos.

## Resultados

### Analítica descriptiva (TP3)
- **Concentración:** el Distrito de Medellín y la Gobernación de Antioquia suman casi la mitad de los 106 billones de pesos contratados.
- **Pymes:** reciben el 13 % de los contratos y el 18 % del valor. Hay menos contratos, pero de mayor valor promedio, al contrario de nuestra hipótesis inicial.
- **Ejecución:** se ha pagado el 38 % de lo contratado, con entidades que van del 1 % al 57 %.
- **Velocidad:** la contratación directa firma en unos 2 días y la subasta inversa en unos 36.

Además hay un dashboard de 2 páginas en Databricks AI/BI; su definición está en [`03_analitica/`](03_analitica/).

### Machine Learning (TP4): segmentación con K-Means

- **Datos de entrada:** 7 variables por entidad (tamaño, valor mediano, % pagado, % pymes, % contratación directa, días a la firma, % firmado en día no hábil).
- **Preparación:** se usaron solo las entidades con 30 contratos o más (344 de 697), con logaritmo en las variables de escala y `StandardScaler`.
- **Elección de k:** se probaron k de 2 a 8 con el método del codo y el coeficiente de silueta. Se eligió **k = 4**, con silueta de 0,20: estructura débil pero real.

| grupo | entidades | rasgo principal |
|---|---|---|
| Contratación directa típica | 161 | 86 % directa, firman en 3 días, 55 % pagado |
| Directa con firmas fuera de horario | 77 | 12 % de sus contratos firmados en festivo o fin de semana |
| Régimen especial con baja ejecución | 76 | casi sin contratación directa, solo 11 % pagado |
| Concurso abierto con pymes | 30 | 74 % de sus contratos a pymes, 28 días a la firma |

<p>
<img src="img/kmeans_codo_silueta.png" width="58%" alt="Método del codo y coeficiente de silueta">
<img src="img/kmeans_mapa_pca.png" width="40%" alt="Mapa PCA de las entidades por grupo">
</p>

Las limitaciones (foto acumulada 2017–2026, sesgo del % pagado en contratos recientes, supuestos de K-Means) y el valor para el negocio están en [`docs/README_TP4_machine_learning.md`](docs/README_TP4_machine_learning.md).

## Estructura del repositorio

```
01_bronze/                    Notebook de ingesta incremental desde la API (TP1)
02_silver_dql_gold/
  secop_silver/               Pipeline Silver + DQL (6 archivos SQL)
  secop_gold/                 Pipeline Gold (2 archivos SQL)
  evidencia/                  Notebook de evidencia de idempotencia
03_analitica/                 Notebook descriptivo y definición del dashboard (TP3)
04_machine_learning/          Notebook K-Means (TP4)
docs/                         Documentación de cada entrega, CRISP-DM y seguridad, presentación final (PDF)
img/                          Diagrama del pipeline y gráficos del modelo
```

Los notebooks están en formato fuente de Databricks (`.py` / `.sql`). Se pueden importar desde *Workspace → Import*.

## Cómo reproducirlo

1. Crear en Databricks (Free Edition sirve) el catálogo `contratacion_publica` con los esquemas `bronze`, `silver`, `dql` y `gold`.
2. Importar y ejecutar `01_bronze/TP1_Bronze_SECOP.py`. Descarga desde la API pública, no necesita credenciales.
3. Crear dos pipelines declarativos apuntando a `02_silver_dql_gold/secop_silver/` y `02_silver_dql_gold/secop_gold/` y ejecutarlos en ese orden. Opcional: unir los tres pasos en un Job programado.
4. Ejecutar `03_analitica/` y `04_machine_learning/`. Solo leen Gold; el de ML escribe `gold.entidades_segmentadas`.

## Metodología

El proyecto sigue **CRISP-DM**: comprensión del negocio, comprensión de los datos, preparación, modelado, evaluación y despliegue, con iteraciones reales. Algunas fueron:
- La regla de "valor menor a 1 billón" apareció al ver un contrato de 776 mil billones.
- La ingesta se ajustó dos veces porque la API cambió su esquema.

Detalle en [`docs/TP3_crisp_dm_y_seguridad.md`](docs/TP3_crisp_dm_y_seguridad.md).

## Fuente de datos

[SECOP II — Procesos y Contratos Electrónicos](https://www.datos.gov.co/), Agencia Nacional de Contratación Pública Colombia Compra Eficiente. Son datos abiertos. El repositorio no incluye datos: todo se descarga de la API al ejecutar la ingesta.
