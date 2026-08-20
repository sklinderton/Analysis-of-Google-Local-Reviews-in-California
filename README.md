# Big Data — Google Local Reviews California

**Análisis de Reseñas de Google Local en California mediante Big Data: Pipeline ETL, Modelado Predictivo y Benchmark Spark vs. Pandas en Databricks Free Edition**

Curso *Datos Masivos (Big Data) — TTCT0018* · Universidad LEAD · Prof. Jose Alberto Aguilar
Jason Barrantes · Melany Ramírez · Jafet Rojas · Walter Bowyer

---

## Tabla de contenidos

1. [Resumen del proyecto](#resumen-del-proyecto)
2. [Planteamiento del problema y justificación](#planteamiento-del-problema-y-justificación)
3. [Objetivos](#objetivos)
4. [Dataset — de dónde salen los datos](#dataset--de-dónde-salen-los-datos)
5. [Arquitectura y herramientas](#arquitectura-y-herramientas)
6. [Pipeline — los 5 notebooks](#pipeline--los-5-notebooks)
7. [Cómo correr el proyecto](#cómo-correr-el-proyecto)
8. [Retos técnicos y soluciones](#retos-técnicos-y-soluciones)
9. [Resultados](#resultados)
10. [Visualizaciones](#visualizaciones)
11. [Conclusiones](#conclusiones)
12. [Limitaciones](#limitaciones)
13. [Trabajo futuro](#trabajo-futuro)
14. [Referencias](#referencias)

---

## Resumen del proyecto

Este proyecto construye un pipeline de Big Data de punta a punta sobre el subconjunto de California del dataset **Google Local Reviews**: ingesta, limpieza, transformación, análisis exploratorio, modelado predictivo y un benchmark propio de Spark contra Pandas. Todo corre sobre **Databricks Free Edition** (cómputo serverless de un solo nodo), usando **PySpark**, **Delta Lake** y **Unity Catalog**.

El hallazgo central: la variable más predictiva de la calificación de una reseña no es nada del texto ni del negocio, sino el **historial de calificación del propio usuario**. Incorporar esa variable llevó el R² del modelo de **0.114 a 0.701**.

| | |
|---|---|
| Reseñas procesadas | 44,476,890 crudas → 43,968,127 limpias |
| Negocios procesados | 515,961 crudos → 510,784 limpios |
| Mejor modelo | GBTRegressor · R² = 0.701 · RMSE = 0.570 |
| Ventaja de Spark vs. Pandas | 3.1x – 5.9x según tamaño de muestra |

---

## Planteamiento del problema y justificación

Las plataformas de reseñas geolocalizadas concentran señales de comportamiento del consumidor a una escala que ningún estudio de campo tradicional podría igualar. Entender qué factores explican la calificación que un usuario asigna es relevante tanto para negocios (gestión de reputación) como para la plataforma (detección de anomalías, recomendación, priorización de soporte).

El problema deja de ser trivial en cuanto se trabaja con el volumen real: solo California ya tiene **44.5 millones de reseñas y 516 mil negocios**, un volumen que no cabe cómodamente en la memoria de una sola máquina ni se procesa con herramientas de un solo hilo en tiempos razonables.

El proyecto aborda dos problemas en paralelo:

- **Ingeniería de datos** — construir un pipeline reproducible que ingiera, limpie, transforme y almacene decenas de millones de registros semiestructurados (JSON anidado, esquema variable) bajo las restricciones reales de una plataforma gratuita de Big Data.
- **Analítico** — identificar qué variables (temporales, textuales, de negocio o de usuario) explican mejor el rating de una reseña, y si ese rating puede predecirse razonablemente bien con aprendizaje supervisado.

**Por qué con enfoque de Big Data:** el dataset reúne las tres características clásicas del problema — volumen (44M+ reseñas, archivos de varios GB), variedad (texto libre, coordenadas, categorías, estructuras anidadas de esquema irregular como `MISC`) y, en la práctica de este proyecto, restricción real de recursos: en un entorno serverless gratuito, cualquier operación ingenua (cargar todo a Pandas, `collect()` sin muestreo, cachear de más) provoca fallos reales, no hipotéticos. Como se documenta en los resultados, incluso una agregación simple sobre un millón de filas ya muestra ventaja consistente de Spark sobre Pandas.

---

## Objetivos

**Objetivo general**

Diseñar e implementar, en Databricks Free Edition, un pipeline de Big Data extremo a extremo sobre el dataset de reseñas locales de Google para California, para identificar los factores que más influyen en la calificación de una reseña y cuantificar el beneficio de Apache Spark frente a Pandas a distintas escalas.

**Objetivos específicos**

- Construir una arquitectura de datos por capas (Silver → Gold) con Delta Lake y Unity Catalog, procesando la totalidad de los ~44.5M de reseñas y ~516K negocios crudos.
- Diseñar al menos diez variables derivadas (temporales, textuales, de negocio y de usuario).
- Entrenar y comparar al menos dos algoritmos de regresión (Random Forest y Gradient-Boosted Trees), con la meta de superar R² = 0.5 en test.
- Cuantificar, con un benchmark controlado en tres tamaños de muestra (100K, 500K, 1M filas), la diferencia de tiempo entre Spark y Pandas para una misma agregación.
- Generar al menos cinco visualizaciones exploratorias sobre el comportamiento de las calificaciones.

---

## Dataset — de dónde salen los datos

**Fuente oficial:** McAuley Lab, UC San Diego — *Google Local Data (2021)*

> 🔗 **https://mcauleylab.ucsd.edu/public_datasets/gdrive/googlelocal/#subsets**

Es un dataset académico, documentado y citable, con uso explícitamente autorizado por los autores. La página de subsets permite descargar tanto el dataset **"complete"** (70.5M de reseñas, todos los estados) como recortes **por estado individual** y por variantes **"k-core"** (cada usuario/negocio garantizado con al menos *k* reseñas).

### Qué descargar

En la sección de subsets por estado, este proyecto usa el subconjunto de **California, versión 10-core**:

| Archivo | Contenido | Uso en el proyecto |
|---|---|---|
| `review-California_10.json.gz` | Reseñas (10-core) | Insumo del notebook `01` |
| `meta-California.json.gz` | Metadata de negocios | Insumo del notebook `01` |

- **Formato:** JSON Lines comprimido en gzip (un objeto JSON por línea).
- **Cobertura temporal:** reseñas hasta septiembre de 2021.
- **Tamaño crudo:** 44,476,890 reseñas · 515,961 negocios.

### Por qué California y por qué 10-core

Se eligió California (frente al dataset completo de 70.5M o frente a estados más pequeños) por el mejor balance entre volumen real de Big Data y viabilidad de procesamiento bajo las restricciones de memoria de Free Edition. La versión **10-core** garantiza que cada usuario y cada negocio tenga al menos 10 reseñas, lo que da series de historial de usuario más significativas para el modelado.

### Variables principales del dataset crudo

| Campo | Origen | Descripción |
|---|---|---|
| `user_id` | Reviews | Identificador del usuario |
| `gmap_id` | Reviews / Metadata | Identificador del negocio — llave de unión |
| `time` | Reviews | Timestamp Unix en **milisegundos** |
| `rating` | Reviews | Calificación 1–5 — variable objetivo |
| `text` / `pics` / `resp` | Reviews | Texto libre, fotos adjuntas, respuesta del negocio |
| `category` | Metadata | Lista de categorías del negocio |
| `latitude` / `longitude` | Metadata | Coordenadas geográficas |
| `avg_rating` / `num_of_reviews` | Metadata | Rating promedio y volumen histórico del negocio |
| `price` | Metadata | Nivel de precio ($, $$, $$$, $$$$) |
| `MISC` | Metadata | Diccionario de atributos de esquema variable (accesibilidad, pagos, servicios) |

### Cómo se cargaron los datos en este proyecto

Databricks Free Edition **no permite tráfico de salida a internet** (no hay `wget`/`curl` disponibles desde el notebook). Por eso el flujo de carga fue:

1. Descargar `review-California_10.json.gz` y `meta-California.json.gz` desde el enlace de arriba, en tu máquina local.
2. Subirlos manualmente a un **Volume** de Unity Catalog (`google_reviews_ca`) desde la interfaz de Databricks.
3. Leerlos desde el notebook `01` con `spark.read.json(ruta)`, que descomprime el gzip e infiere el esquema automáticamente.

### Limitaciones conocidas del dataset

1. El campo `MISC` no tiene esquema fijo — cambia de negocio a negocio — lo que obligó a serializarlo como texto JSON antes de guardarlo en Delta.
2. Una fracción pequeña de reseñas (5,520 de 43.9M) trae marcas de tiempo corruptas, con años entre 1990–2009, anteriores a la existencia de Google Maps — se filtraron.
3. No incluye puntuación de sentimiento del texto; el análisis textual se limitó a variables simples (longitud del texto).
4. El corte a septiembre de 2021 implica que no refleja tendencias posteriores.
5. Cubre un único estado — los hallazgos no son necesariamente generalizables a otras regiones.

---

## Arquitectura y herramientas

| Herramienta | Uso en el proyecto |
|---|---|
| **PySpark** (DataFrame API + Spark SQL) | Ingesta, limpieza, transformación y agregación distribuida |
| **Delta Lake** | Almacenamiento transaccional en capas Silver/Gold, particionado |
| **Unity Catalog** | Gobernanza: catálogo, esquema, Volume para carga manual de archivos |
| **Spark MLlib** | `VectorAssembler`, `StandardScaler`, `StringIndexer`, `RandomForestRegressor`, `GBTRegressor` |
| **Matplotlib / Seaborn** | Visualizaciones dentro de los notebooks (`display()`) |
| **Pandas** | Punto de comparación en el benchmark Spark vs. Pandas |

**Plataforma:** Databricks Free Edition, cómputo **Serverless** (arquitectura Spark Connect, un solo nodo, memoria acotada). Catálogo `workspace`, esquema `default` de Unity Catalog.

### Arquitectura por capas

```
Bronze (crudo)           Silver (limpio)              Gold (unido + features)
─────────────────        ─────────────────────        ──────────────────────────
review-California_10 ┐                                
  .json.gz            ├──▶ reviews_silver     ┐
meta-California        │                       ├──▶ reviews_gold
  .json.gz            ┘   metadata_silver     ┘      (particionada por review_year)
   (Volume UC)              (tablas Delta)              (tabla Delta)
```

---

## Pipeline — los 5 notebooks

Cada notebook consume la salida Delta del anterior. Son autocontenidos y reproducibles con **"Run All"**.

| # | Notebook | Entrada | Salida principal |
|---|---|---|---|
| `01` | Ingesta y Limpieza | `review-California_10.json.gz`, `meta-California.json.gz` (Volume) | `reviews_silver`, `metadata_silver` (Delta) |
| `02` | Transformación y Feature Engineering | `reviews_silver`, `metadata_silver` | `reviews_gold` (Delta, particionada por `review_year`) |
| `03` | EDA y Análisis | `reviews_gold` | 5 visualizaciones + PNG en Volume |
| `04` | Modelado Predictivo | `reviews_gold` | `model_metrics` (Delta), modelos RF y GBT |
| `05` | Benchmark Spark vs. Pandas | `reviews_gold` | `benchmark_results` (Delta) |

### 01 · Ingesta y Limpieza

- Lectura de los dos JSON con `spark.read.json()` (descomprime gzip e infiere esquema).
- Limpieza de reseñas: descarta filas sin `user_id`/`gmap_id`/`rating`, valida `rating` en [1,5], deduplica por `(user_id, gmap_id, time)`.
- Limpieza de metadata: descarta negocios sin `gmap_id`, sin coordenadas o sin categoría; deduplica por `gmap_id`.
- El campo `MISC` (esquema variable, con espacios y `&`) se serializa a JSON con `F.to_json()` antes de guardar, porque Delta rechaza esos caracteres incluso anidados.
- **Resultado:** 44,476,890 → 43,968,127 reseñas · 515,961 → 510,784 negocios.

### 02 · Transformación y Feature Engineering

- Variables temporales: `review_year`, `review_month`, `review_day`, `review_hour`, `franja_horaria` (el campo `time` viene en milisegundos).
- Variables de texto/interacción: `text_length`, `has_response`, `photo_count`.
- Variables de negocio: `primary_category`, `price`, `business_avg_rating`, `business_num_reviews`, `latitude`, `longitude`.
- **Variables de usuario** (la de mayor impacto): `user_avg_rating`, `user_n_reviews` — calculadas **exclusivamente sobre el conjunto de entrenamiento** y unidas después al test, con un promedio global como respaldo para usuarios no vistos, precisamente para evitar *data leakage*.
- Join reviews + metadata por `gmap_id`.
- Filtro de años atípicos (2010–2021) — elimina 5,520 timestamps corruptos.
- Guardado particionado por `review_year` → habilita *partition pruning*.

### 03 · EDA y Análisis

Cinco visualizaciones (ver sección [Visualizaciones](#visualizaciones)). El ranking de categorías se calcula **sobre el dataset completo en Spark**; solo el resultado agregado se baja a Pandas para graficar. El resto de gráficos usa una muestra (2%, tope 200K filas) porque matplotlib/seaborn requieren datos en memoria local.

### 04 · Modelado Predictivo

- Muestra de 300,184 reseñas de `reviews_gold`; split 80/20 (240,356 train / 59,828 test).
- Variables categóricas (`primary_category`, `price`) codificadas con `StringIndexer`; vector de features con `VectorAssembler`; normalización con `StandardScaler`.
- Dos modelos entrenados y comparados: `RandomForestRegressor` y `GBTRegressor`, evaluados con `RegressionEvaluator` (RMSE, R²).

### 05 · Benchmark Spark vs. Pandas

Misma operación (`groupBy` + promedio de rating por categoría) medida en Spark y en Pandas, en tres tamaños de muestra (100K, 500K, 1M filas), incluyendo en el tiempo de Pandas el costo de `.toPandas()`.

---

## Cómo correr el proyecto

1. Crear un workspace de **Databricks Free Edition**.
2. En Unity Catalog, crear un Volume llamado `google_reviews_ca` bajo `workspace.default`.
3. Descargar `review-California_10.json.gz` y `meta-California.json.gz` desde el [enlace del dataset](https://mcauleylab.ucsd.edu/public_datasets/gdrive/googlelocal/#subsets) y subirlos a ese Volume.
4. Importar los 5 notebooks (`01` a `05`) a tu workspace.
5. Ejecutar en orden con **Run All**, empezando por `01_Ingesta_y_Limpieza`.
6. Las tablas resultantes quedan consultables por SQL en `workspace.default`:
   ```sql
   SELECT * FROM workspace.default.reviews_gold LIMIT 10;
   SELECT * FROM workspace.default.model_metrics ORDER BY r2 DESC;
   SELECT * FROM workspace.default.benchmark_results;
   ```

**Nota:** por las restricciones de memoria de Free Edition (single-node, sin salida a internet, límite de 256 MB por modelo y 1 GB de caché de sesión), algunos notebooks reinician el intérprete de Python o materializan muestras intermedias en tablas Delta temporales — ver la siguiente sección.

---

## Retos técnicos y soluciones

El desarrollo bajo Databricks Free Edition (Serverless + Spark Connect) expuso restricciones que no aparecen en un clúster clásico:

| Problema | Causa | Solución aplicada |
|---|---|---|
| `DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES` al guardar `metadata_silver` | `MISC` es un struct con subcampos de esquema variable (espacios, `&`), no permitidos por Delta ni anidados | Serializar `MISC` a texto JSON (`F.to_json`) antes de guardar |
| `NOT_SUPPORTED_WITH_SERVERLESS` en `spark.catalog.clearCache()` | `CLEAR CACHE` no existe en cómputo serverless | Envolver la llamada en `try/except` en los cinco notebooks |
| `LocalFilesystemAccessDeniedException` al guardar PNG desde `/tmp` | Serverless solo permite acceso a rutas dentro de `/Workspace`, no a `/tmp` | Guardar la figura directo en el Volume con `fig.savefig()` |
| `NOT_SUPPORTED_WITH_SERVERLESS` (`PERSIST TABLE`) al usar `.cache()` | Cacheo explícito de DataFrames no soportado en serverless | Eliminar `.cache()`/`.unpersist()`; cada muestra se recalcula, manteniendo la comparación justa |
| `CONNECT_ML.MODEL_SIZE_OVERFLOW_EXCEPTION` al entrenar | Spark Connect ML limita a 256 MB el modelo ajustado; `maxDepth` crece el tamaño exponencialmente | Reducir `maxDepth` (6→5 en GBT, 10→8 en RF), manteniendo `numTrees`/`maxIter` altos |
| `CONNECT_ML.ML_CACHE_SIZE_OVERFLOW_EXCEPTION` (caché de modelos > 1 GB) | Reentrenamientos sucesivos acumulan modelos en la caché del servidor; `restartPython()` no la vacía | Liberar cada modelo (`del` + `gc.collect()`) tras extraer sus métricas, antes de entrenar el siguiente |
| `"shuffle map stage with indeterminate output"` durante el entrenamiento del GBT | `sample()` no es determinista; un reintento de etapa puede recalcular una muestra distinta | Materializar la muestra (`model_df`, `train_df`, `test_df`) en tablas Delta temporales antes de entrenar |

Además, un problema de calidad de datos (timestamps con años 1990–2009) se resolvió acotando `reviews_gold` a 2010–2021, eliminando 5,520 registros atípicos.

---

## Resultados

### Modelo predictivo

RMSE (error en la escala del rating, 1–5) y R² (varianza explicada), sobre un conjunto de prueba de 59,828 filas, entrenando sobre 240,356 filas de una muestra de 300,184 reseñas. Rating promedio global de entrenamiento: **4.307**.

| Modelo | RMSE (antes) | R² (antes) | RMSE (final) | R² (final) |
|---|---|---|---|---|
| RandomForestRegressor | 0.9844 | 0.1140 | 0.5763 | 0.6948 |
| **GBTRegressor** | 0.9835 | 0.1156 | **0.5700** | **0.7014** |

*Antes = 7 variables, sin historial de usuario. Final = 11 variables, con `user_avg_rating`.*

El modelo final (GBTRegressor) explica **~70% de la varianza** del rating individual, frente a poco más de 11% del modelo inicial — mejora atribuible casi en su totalidad a la variable de historial de usuario, confirmado por la [importancia de features](#visualizaciones).

### Benchmark Spark vs. Pandas

Misma operación (`groupBy` + promedio de rating por categoría) sobre `reviews_gold`:

| Tamaño de muestra (filas reales) | Spark (s) | Pandas (s) | Ventaja de Spark |
|---|---|---|---|
| 100,000 (99,383) | 1.840 | 5.653 | 3.1x |
| 500,000 (499,762) | 1.199 | 4.355 | 3.6x |
| 1,000,000 (998,139) | 1.026 | 6.079 | 5.9x |

Spark fue consistentemente más rápido en las tres escalas, con ventaja creciente (~3x a casi 6x). El tiempo de Spark se mantuvo bajo y estable al crecer la muestra; Pandas mostró más variabilidad — consistente con que Pandas ejecuta en un solo hilo con toda la estructura en memoria del driver, mientras Spark distribuye y optimiza el plan de consulta.

### Salida funcional

El resultado funcional del proyecto: los cinco notebooks ejecutables de punta a punta, y las tablas Delta `reviews_silver`, `metadata_silver`, `reviews_gold`, `model_metrics` y `benchmark_results`, consultables por SQL en `workspace.default`.

| Objeto | Tipo | Descripción |
|---|---|---|
| `reviews_silver` | Tabla Delta | 43,968,127 reseñas limpias |
| `metadata_silver` | Tabla Delta | 510,784 negocios limpios |
| `reviews_gold` | Tabla Delta (particionada) | 43,956,294 filas, unido, 2010–2021 |
| `model_metrics` | Tabla Delta | Histórico de RMSE/R² por modelo y corrida |
| `benchmark_results` | Tabla Delta | Tiempos Spark vs. Pandas por tamaño de muestra |

---

## Visualizaciones

### Figura 1 — Distribución de ratings
Predomina fuertemente el rating 5, seguido de lejos por el 4 — la mayoría de las reseñas son positivas, el sesgo típico de plataformas de reseñas públicas.

![Distribución de ratings](assets/fig1_distribucion_ratings.png)

### Figura 2 — Top 10 categorías mejor y peor valoradas
Calculado sobre la **totalidad** del dataset en Spark (con un mínimo de 500 reseñas por categoría); solo el resultado (20 filas) se baja a Pandas para graficar.

![Top categorías](assets/fig2_top_categorias.png)

### Figura 3 — Evolución temporal 2015–2021
Volumen de reseñas y rating promedio por año. El volumen crece sostenidamente hasta 2019; el rating promedio se mantiene relativamente estable.

![Evolución temporal](assets/fig3_evolucion_temporal.png)

### Figura 4 — Matriz de correlación
Sobre la muestra usada para EDA. Ninguna variable individual correlaciona fuertemente con `rating` — anticipa por qué el modelo inicial (sin historial de usuario) rendía tan bajo.

![Matriz de correlación](assets/fig4_matriz_correlacion.png)

### Figura 5 — Distribución geográfica
Reseñas coloreadas por rating (muestra). Se distingue la silueta de California por densidad de negocios, con concentración en Los Ángeles y el Área de la Bahía.

![Mapa geográfico](assets/fig5_mapa_geografico.png)

### Figura 6 — Importancia de variables (Random Forest)
`user_avg_rating` domina claramente sobre cualquier variable de texto, tiempo o negocio — la evidencia visual del hallazgo central del proyecto.

![Importancia de features](assets/fig6_importancia_features.png)

### Figura 7 — Spark vs. Pandas
Comparación de tiempos por tamaño de muestra — la ventaja de Spark crece con el volumen.

![Benchmark Spark vs Pandas](assets/fig7_benchmark_spark_pandas.png)

---

## Conclusiones

**Qué se logró**

- Se construyó un pipeline de Big Data completo y reproducible sobre 44.5 millones de reseñas y 516 mil negocios, funcionando de punta a punta bajo las restricciones de un entorno serverless gratuito.
- Se elevó el R² del modelo predictivo de 0.114 a 0.701 mediante ingeniería de variables (en particular, el historial de calificación del usuario), sin aumentar el volumen de datos de entrenamiento.
- Se cuantificó, con datos propios y no solo en teoría, la ventaja de Spark sobre Pandas (entre 3x y 6x según el tamaño de la muestra).

**Qué se aprendió**

- *Plataforma:* Delta Lake impone restricciones de nombres de columna incluso en campos anidados; el cómputo serverless no soporta varios comandos clásicos de Spark (`CLEAR CACHE`, `.cache()`, acceso a `/tmp`) y tiene límites explícitos de tamaño de modelo (256 MB) y caché de sesión (1 GB); operaciones no deterministas como `sample()` pueden provocar fallos de shuffle si no se materializan antes de un entrenamiento largo.
- *Ciencia de datos:* en datasets de reseñas, el sesgo del propio usuario suele ser más predictivo que el contenido de la reseña en sí — un patrón conocido en sistemas de recomendación como *user bias*.
- *Big Data:* la ventaja de un motor distribuido frente a herramientas de un solo proceso no es solo teórica ni depende únicamente del volumen total del dataset — se manifiesta incluso en submuestras de cientos de miles de filas, y crece con el tamaño de los datos.

## Limitaciones

- El entrenamiento se hizo sobre una muestra de ~300 mil filas, no sobre los ~44 millones completos, por las restricciones de cómputo single-node de Free Edition.
- No se incorporó análisis de sentimiento del texto, que probablemente aportaría poder predictivo adicional más allá del historial del usuario.
- El benchmark se limitó a una sola operación (`groupBy` + promedio) y a un solo nodo — no mide el beneficio de un clúster distribuido con múltiples workers.
- El análisis se restringe a California y a datos hasta septiembre de 2021.

## Trabajo futuro

- Incorporar análisis de sentimiento (NLP) sobre el texto de las reseñas.
- Entrenar sobre el dataset completo (o una fracción mayor) usando un clúster con más de un worker.
- Aplicar `CrossValidator` / `ParamGridBuilder` para búsqueda sistemática de hiperparámetros.
- Extender el análisis a otros estados para evaluar la generalización de los hallazgos.
- Construir un dashboard (Databricks SQL, Power BI o similar) sobre `reviews_gold` para monitoreo continuo.

## Referencias

- Li, J., Shang, J., & McAuley, J. (2022). *UCTopic: Unsupervised contrastive learning for phrase representations and topic mining*. Proceedings of the 60th Annual Meeting of the Association for Computational Linguistics (ACL).
- Yan, A., He, Z., Li, J., Zhang, T., & McAuley, J. (2023). *Personalized showcases: Generating multi-modal explanations for recommendations*. Proceedings of the 46th International ACM SIGIR Conference on Research and Development in Information Retrieval (SIGIR).
- McAuley Lab, University of California San Diego. (2021). *Google Local Data*. https://mcauleylab.ucsd.edu/public_datasets/gdrive/googlelocal/
- Databricks. (n.d.). *Databricks documentation: Delta Lake, Unity Catalog, serverless compute*. https://docs.databricks.com/
- Apache Software Foundation. (n.d.). *Apache Spark documentation: Spark SQL, MLlib*. https://spark.apache.org/docs/latest/

---

*Datos masivos (Big Data) — TTCT0018 · Universidad LEAD · 2026*
