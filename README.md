# Proyecto Final: Pipeline Distribuido de Big Data y Machine Learning para el Análisis Epidemiológico de Fallecidos por COVID-19 en el Perú

---
## Tabla de Contenidos

1. [Presentación Institucional](#1-presentación-institucional)
2. [Objetivos y Requerimientos del Proyecto](#2-objetivos-y-requerimientos-del-proyecto)
   - [Requerimientos Técnicos Exigidos](#requerimientos-técnicos-exigidos)
3. [Descripción, Limpieza y Estructura de la Base de Datos](#3-descripción-limpieza-y-estructura-de-la-base-de-datos)
   - [3.1. Origen y Volumen del Dataset](#31-origen-y-volumen-del-dataset)
   - [3.2. Proceso de Limpieza y Transformación (ELT)](#32-proceso-de-limpieza-y-transformación-elt)
   - [3.3. Arquitectura Lógica de la Base de Datos (`covid_pnda_2026`)](#33-arquitectura-lógica-de-la-base-de-datos-covid_pnda_2026)
4. [Desarrollo Paso a Paso e Implementación Técnica](#4-desarrollo-paso-a-paso-e-implementación-técnica)
   - [Paso 1: Despliegue de Infraestructura Virtualizada y Orquestación vía SSH](#paso-1-despliegue-de-infraestructura-virtualizada-y-orquestación-vía-ssh)
   - [Paso 2: Extracción Automatizada e Ingesta en HDFS (`step1_scraper_covid.py`)](#paso-2-extracción-automatizada-e-ingesta-en-hdfs-step1_scraper_covidpy)
   - [Paso 3: Pipeline ELT, Modelado Dimensional y Consultas SQL (`Step2_ELT_Covid.scala`)](#paso-3-pipeline-elt-modelado-dimensional-y-consultas-sql-step2_elt_covidscala)
   - [Paso 4: Entrenamiento Distribuido de Modelos de Machine Learning (`Step3_ML_Covid.scala`)](#paso-4-entrenamiento-distribuido-de-modelos-de-machine-learning-step3_ml_covidscala)
5. [Pruebas Experimentales, Evaluación de Modelos y Análisis de Resultados](#5-pruebas-experimentales-evaluación-de-modelos-y-análisis-de-resultados)
   - [5.1. Resultados de las Consultas Analíticas (Spark SQL)](#51-resultados-de-las-consultas-analíticas-spark-sql)
   - [5.2. Metodología y Métricas de Evaluación de Modelos (Spark MLlib)](#52-metodología-y-métricas-de-evaluación-de-modelos-spark-mllib)
   - [5.3. Resultados de Modelos de Machine Learning y Benchmarking (Clúster vs. Single-Node)](#53-resultados-de-modelos-de-machine-learning-y-benchmarking-clúster-vs-single-node)
   - [5.4. Curvas de Convergencia y Análisis Diagnóstico por Modelo](#54-curvas-de-convergencia-y-análisis-diagnóstico-por-modelo)
   - [5.5. Síntesis de Evaluación y Análisis de Escalabilidad](#55-síntesis-de-evaluación-y-análisis-de-escalabilidad)
6. [Cuadro Resumen de Cumplimiento del Proyecto](#6-cuadro-resumen-de-cumplimiento-del-proyecto)
7. [Estructura del Directorio y Despliegue](#7-estructura-del-directorio-y-despliegue)
   - [Comandos de Despliegue y Reproducción (Ejecutados vía SSH desde `master`)](#comandos-de-despliegue-y-reproducción-ejecutados-vía-ssh-desde-master)

---
![uni](logo_uni.png)
---
## 1. Presentación:

* **Universidad Nacional de Ingeniería (UNI)**
* **Facultad de Ciencias – Ciencia de la Computación**
* **Curso:** Análisis en Macrodatos (CC531)
* **Integrantes del Grupo:**
  * Flores Villar, Esau
  * Montalvo Espinoza, José Manuel
* **Stack Tecnológico:** Apache Hadoop (HDFS) · Apache Spark 3.5.1 (Spark SQL & MLlib) · Apache Hive Metastore · Scala 2.12 · Python 3 · SBT 1.9.9

---

## 2. Objetivos y Requerimientos del Proyecto

El proyecto tiene como finalidad diseñar, implementar y validar un ecosistema completo (*End-to-End*) de procesamiento distribuido sobre un clúster multi-nodo para ingestar, depurar, consultar y modelar datos masivos reales del sector salud peruano.

### Requerimientos Técnicos Exigidos
1. **Ingesta Automatizada en Almacenamiento Distribuido:** Extracción directa desde una fuente abierta oficial hacia HDFS sin intervención manual.
2. **Almacenamiento Columnar y Catálogo Metastore:** Conversión de datos crudos a formato optimizado (**Apache Parquet**) y estructuración en una base de datos lógica administrada por **Hive Metastore**.
3. **Procesamiento ELT e Ingeniería de Características:** Depuración de registros inconsistentes y generación de variables analíticas derivadas en **Scala sobre Apache Spark**.
4. **Analítica Descriptiva mediante Spark SQL:** Formulación y ejecución de consultas complejas con exportación estructurada en formato JSON.
5. **Modelado Predictivo Distribuido (Spark MLlib):** Entrenamiento y evaluación de **4 algoritmos supervisados** (*Multilayer Perceptron*, *Support Vector Regression / LinearSVC*, *Random Forest* y *KNN Distribuido*) sobre tareas de regresión y clasificación, registrando sus curvas de convergencia.
6. **Evaluación de Escalabilidad (Benchmarking):** Contraste cuantitativo de tiempos de ejecución entre el **Clúster Multi-Nodo** y un entorno **Single-Node (`local[1]`)**.

---

## 3. Descripción, Limpieza y Estructura de la Base de Datos

### 3.1. Origen y Volumen del Dataset
* **Fuente:** Plataforma Nacional de Datos Abiertos (PNDA) – Ministerio de Salud del Perú (MINSA).
* **Conjunto de Datos:** *Fallecidos por COVID-19* (`ID: b44c937b-7f6d-4165-be78-f7d55651ee28`).
* **Volumen Procesado:** **220,918 registros** individuales validados (`20.48 MB` en formato CSV delimitado por `;`).
* **Fuente:**  [https://www.datosabiertos.gob.pe/dataset/fallecidos-por-covid-19-ministerio-de-salud-minsa](https://www.datosabiertos.gob.pe/dataset/fallecidos-por-covid-19-ministerio-de-salud-minsa)

* **Fecha de Publicación y Corte:** Publicado originalmente en mayo de 2021 tras la actualización metodológica del Grupo de Trabajo Técnico del MINSA, con fecha de corte procesada al **17 de marzo de 2024** (`FECHA_CORTE = 20240317`).
* **Investigaciones y Artículos Previos sobre este Dataset:**
  1. **Ministerio de Salud (MINSA) & Presidencia del Consejo de Ministros (PCM) (2021):** *Criterios técnicos para actualizar la cifra de fallecidos por COVID-19 en el Perú* (R.M. N° 095-2021-PCM). Informe técnico que estandarizó los 7 criterios de clasificación (`CLASIFICACION_DEF`) contenidos en esta base de datos.
  2. **Ramírez-Soto, M. C., & Ortega-Cáceres, G. (2022):** *Analysis of Excess All-Cause Mortality and COVID-19 Mortality in Peru: Observational Study*. *Tropical Medicine and Infectious Disease*, 7(3), 44. Estudio que empleó los registros abiertos del MINSA/SINADEF para evaluar la sobremortalidad por departamento, sexo y grupo etario.
  3. **Munayco, C., Chowell, G., Tariq, A., Undurraga, E. A., & Mizumoto, K. (2020):** *Risk of death by age and gender from CoVID-19 in Peru during the first wave*. *Epidemiology & Infection*, 148, e280. Investigación basada en los registros abiertos del MINSA sobre letalidad estratificada por edad y sexo.

### 3.2. Proceso de Limpieza y Transformación (ELT)
Para garantizar la integridad estadística antes del modelado predictivo, el pipeline ejecuta las siguientes reglas de calidad sobre la capa cruda:
1. **Validación de Nulos:** Eliminación de registros con valores nulos en atributos críticos (`EDAD_DECLARADA`, `FECHA_FALLECIMIENTO` y `DEPARTAMENTO`).
2. **Filtro de Dominio Etario:** Restricción de la edad declarada al rango biológico válido $[0, 115]$ años.
3. **Estandarización Categórica:** Limpieza de espacios en blanco (`TRIM`) y homogenización a mayúsculas (`UPPER`) en `SEXO` (restringido a `MASCULINO` y `FEMENINO`), `DEPARTAMENTO`, `PROVINCIA` y `DISTRITO`.
4. **Validación Temporal:** Verificación de consistencia cronológica en `FECHA_FALLECIMIENTO` dentro del rango operativo $[2020, 2026]$.
5. **Ingeniería de Variables:** Derivación de dimensión temporal (`anio_fall`, `mes_fall`, `dia_fall`), segmentación epidemiológica (`ola_pandemica` del 1 al 5), estratificación etaria (`grupo_etario`), código departamental numérico (`cod_departamento`) y etiquetas supervisadas (`label_adulto_mayor` y `label_criterio_virologico`).

### 3.3. Arquitectura Lógica de la Base de Datos (`covid_pnda_2026`)
#### Configuración y Funcionamiento de Apache Hive Metastore
Para gestionar bases de datos lógicas (`.db`) de forma persistente mediante **Spark SQL**, se configuró **Apache Hive Metastore** en el nodo maestro (`master`) enlazado a un repositorio relacional embebido (Apache Derby) y definiendo en `hive-site.xml` la propiedad `hive.metastore.warehouse.dir` hacia `/user/hadoop/covid_warehouse` en HDFS. Al inicializar `SparkSession` con `.enableHiveSupport()`, los esquemas lógicos y tipos de datos quedan registrados en el catálogo de Hive mientras los bloques físicos se almacenan comprimidos en formato **Apache Parquet** en HDFS.


La base de datos lógica en **Apache Hive Metastore** sobre HDFS (`/user/hadoop/covid_warehouse`) se organiza en dos capas:
* **`stg_fallecidos_covid` (Capa Staging):** Tabla externa en formato Parquet que refleja el esquema crudo ingerido desde HDFS.
* **`fact_fallecidos_covid` (Tabla Analítica Central):** Tabla depurada con **220,918 registros** y 16 atributos tipados:

| Atributo | Tipo Hive/Spark | Rol en el Sistema | Descripción |
| :--- | :---: | :--- | :--- |
| `uuid` | `STRING` | Identificador | Clave única anonimizada del registro |
| `anio_fall`, `mes_fall`, `dia_fall` | `INT` | Dimensión Temporal | Año, mes y día extraídos de `FECHA_FALLECIMIENTO` |
| `ola_pandemica` | `INT` | Variable Derivada | Clasificación epidemiológica de ola (1 a 5) |
| `edad` | `INT` | **Target Regresión** | Edad declarada al momento del fallecimiento |
| `grupo_etario` | `STRING` | Dimensión Demográfica | Rango etario (`01_MENOR_18` hasta `05_LONGEVO_80_MAS`) |
| `sexo` | `STRING` | Feature Categórica | Sexo biológico normalizado (`MASCULINO` / `FEMENINO`) |
| `criterio_def` | `STRING` | Dimensión Clínica | Criterio técnico de defunción (Virológico, SINADEF, Serológico, etc.) |
| `departamento`, `provincia`, `distrito` | `STRING` | Dimensión Geográfica | Ubicación administrativa normalizada |
| `ubigeo_num`, `cod_departamento` | `INT` | Feature Numérica | Código INEI y código de departamento (`FLOOR(ubigeo / 10000)`) |
| `label_adulto_mayor` | `DOUBLE` | Indicador Binario | `1.0` si `edad >= 60`, `0.0` en caso contrario |
| `label_criterio_virologico` | `DOUBLE` | **Target Clasificación** | `1.0` si el criterio es virológico, `0.0` en otro caso |




```plaintext
[HDFS: /user/hadoop/covid_raw/fallecidos_covid.csv]
                        │
                        ▼  (Extract & Load - Spark SQL)
┌───────────────────────────────────────────────────────────┐
│  stg_fallecidos_covid (Capa Staging - Esquema Crudo)      │
└───────────────────────────────────────────────────────────┘
                        │
                        ▼  (Transform: Limpieza, Filtros, Olas, Labels)
┌───────────────────────────────────────────────────────────┐
│  fact_fallecidos_covid (Tabla Analítica Central - Parquet) │
├───────────────────────────────────────────────────────────┤
│  PK: uuid (STRING)                                        │
│  Dim. Temporal: anio_fall, mes_fall, dia_fall, ola_pandemica│
│  Dim. Demográfica: edad (Target Reg.), grupo_etario, sexo │
│  Dim. Geográfica: departamento, provincia, distrito, ubigeo│
│  Targets Binarios: label_adulto_mayor, label_criterio_virologico│
└───────────────────────────────────────────────────────────┘
                        │
        ┌───────────────┴───────────────┐
        ▼                               ▼
[Consultas Spark SQL (JSON)]    [Pipelines Spark MLlib (MLP, SVR, RF, KNN)]
```

---


## 4. Desarrollo Paso a Paso e Implementación Técnica


* **Entorno de Contraste Single-Node (VM de la PC4):** Para el benchmarking comparativo, se utilizó la máquina virtual individual configurada previamente en la **PC4**, habilitada con soporte de Hive Metastore y Spark SQL bajo ejecución secuencial (`local[1]`), manteniendo idéntico esquema lógico (`covid_pnda_2026`) y partición de datos (`seed = 42`).

### Paso 1: Despliegue de Infraestructura Virtualizada y Orquestación vía SSH

El entorno distribuido se implementó mediante **máquinas virtuales Linux** interconectadas en una red privada host-only (`192.168.56.0/24`), conformando un clúster de **7 nodos**: **1 nodo maestro (`master` – `192.168.56.101`)** y **6 nodos trabajadores (`node1` – `node6`)**.

* **Administración Centralizada vía SSH:** Toda la configuración del clúster, sincronización de archivos (`scp`), inicialización de demonios de Hadoop (`start-dfs.sh`, `start-yarn.sh`), arranque del clúster Spark Standalone (`start-all.sh`) y lanzamiento de trabajos distribuidos se ejecutó de forma remota y automatizada **mediante sesiones SSH sin contraseña (llaves RSA) desde el nodo `master`** hacia cada uno de los 6 nodos trabajadores.
* **Distribución de Servicios en las VMs:**
  * **Nodo `master` (`192.168.56.101`):** NameNode (HDFS), ResourceManager, Spark Master (`spark://192.168.56.101:7077`), Apache Hive Metastore y cliente de compilación SBT.
  * **Nodos `node1` – `node6`:** DataNodes (HDFS), NodeManagers y Spark Workers ejecutando las particiones distribuidas en paralelo.

```text
[Estación Local] ──(SSH)──► [VM master: 192.168.56.101]
                                  │
                                  ├──(SSH / RPC)──► [VM node1] (DataNode + Spark Worker)
                                  ├──(SSH / RPC)──► [VM node2] (DataNode + Spark Worker)
                                  ├──(SSH / RPC)──► [VM node3] (DataNode + Spark Worker)
                                  ├──(SSH / RPC)──► [VM node4] (DataNode + Spark Worker)
                                  ├──(SSH / RPC)──► [VM node5] (DataNode + Spark Worker)
                                  └──(SSH / RPC)──► [VM node6] (DataNode + Spark Worker)
```

---

### Paso 2: Extracción Automatizada e Ingesta en HDFS (`step1_scraper_covid.py`)
**Explicación General:** Un script en Python consulta la API CKAN/DKAN de la Plataforma Nacional de Datos Abiertos, descarga el archivo CSV actualizado del MINSA y lo transfiere directamente al sistema de archivos distribuido HDFS mediante comandos de Hadoop.

```py3
# Fragmento clave de step1_scraper_covid.py: Descarga e ingesta directa en HDFS
urllib.request.urlretrieve(CSV_URL, LOCAL_CSV)
subprocess.run(["hdfs", "dfs", "-mkdir", "-p", "/user/hadoop/covid_raw"], check=True)
subprocess.run(["hdfs", "dfs", "-put", "-f", LOCAL_CSV, "/user/hadoop/covid_raw/fallecidos_covid.csv"], check=True)
```

---

```py3
[Portal PNDA - MINSA API] ──(HTTPS / CKAN)──► [step1_scraper_covid.py (Python)]
                                                        │
                                        (Descarga CSV: 220,918 filas)
                                                        │
                                                        ▼
                                            [HDFS: /user/hadoop/covid_raw]
                                             └── fallecidos_covid.csv
```

### Paso 3: Pipeline ELT, Modelado Dimensional y Consultas SQL (`Step2_ELT_Covid.scala`)
**Explicación General:** Una aplicación compilada en Scala lee el CSV crudo desde HDFS, aplica las reglas de calidad de datos, construye las variables derivadas, materializa las tablas en formato columnar Parquet dentro de la base de datos `covid_pnda_2026` y ejecuta las 3 consultas analíticas exportando los resultados en JSON.

```scala
// Fragmento clave de Step2_ELT_Covid.scala: Limpieza e ingeniería de variables en Spark SQL
val cleanDF = rawDF
  .filter(col("EDAD_DECLARADA").isNotNull && col("FECHA_FALLECIMIENTO").isNotNull && col("DEPARTAMENTO").isNotNull)
  .withColumn("edad", col("EDAD_DECLARADA").cast("int"))
  .filter(col("edad").between(0, 115))
  .withColumn("sexo", upper(trim(col("SEXO"))))
  .filter(col("sexo").isin("MASCULINO", "FEMENINO"))
  .withColumn("anio_fall", substring(col("FECHA_FALLECIMIENTO"), 1, 4).cast("int"))
  .withColumn("mes_fall", substring(col("FECHA_FALLECIMIENTO"), 5, 2).cast("int"))
  .withColumn("label_criterio_virologico",
    when(lower(trim(col("CLASIFICACION_DEF"))).contains("virol"), 1.0).otherwise(0.0))

cleanDF.write.mode("overwrite").format("parquet").saveAsTable("covid_pnda_2026.fact_fallecidos_covid")
```

---

### Paso 4: Entrenamiento Distribuido de Modelos de Machine Learning (`Step3_ML_Covid.scala`)
**Explicación General:** Utilizando **Spark MLlib**, se construye un *Pipeline* de preprocesamiento (`StringIndexer`, `OneHotEncoder`, `VectorAssembler` y `StandardScaler`) sobre una partición aleatoria **80% entrenamiento / 20% prueba** (semilla `42`). Se entrenan 4 arquitecturas distintas para predecir tanto la **edad al fallecimiento** (Regresión) como la **confirmación por criterio virológico** (Clasificación), midiendo tiempos de ejecución y registrando la evolución de la función de pérdida por iteración.

```scala
// Fragmento clave de Step3_ML_Covid.scala: Definición y entrenamiento de modelos en Spark MLlib
val mlp = new MultilayerPerceptronClassifier()
  .setLayers(Array[Int](numFeatures, 16, 8, 2))
  .setBlockSize(128).setSeed(42L).setMaxIter(20)

val rfReg = new RandomForestRegressor()
  .setLabelCol("edad").setFeaturesCol("scaledFeatures")
  .setNumTrees(25).setMaxDepth(8).setSeed(42L)

val rfCls = new RandomForestClassifier()
  .setLabelCol("label_criterio_virologico").setFeaturesCol("scaledFeatures")
  .setNumTrees(25).setMaxDepth(8).setSeed(42L)
```

---

## 5. Pruebas Experimentales, Evaluación de Modelos y Análisis de Resultados

### 5.1. Resultados de las Consultas Analíticas (Spark SQL)
Las consultas SQL puras se encuentran en [`sql/consultas_analiticas.sql`](sql/consultas_analiticas.sql) y sus salidas completas en [`outputs/json_queries/`](outputs/json_queries/).

#### Prueba SQL 1: Mortalidad Acumulada por Departamento y Sexo (Top 10)
| Departamento | Sexo | Total Fallecidos | Edad Promedio | Adultos Mayores (≥60 años) |
| :--- | :--- | :---: | :---: | :---: |
| **LIMA** | MASCULINO | 61,729 | 65.54 | 41,619 |
| **LIMA** | FEMENINO | 35,912 | 67.87 | 26,418 |
| **PIURA** | MASCULINO | 8,314 | 65.96 | 5,855 |
| **CALLAO** | MASCULINO | 7,048 | 65.89 | 4,843 |
| **LA LIBERTAD** | MASCULINO | 6,984 | 66.31 | 4,821 |
| **AREQUIPA** | MASCULINO | 6,196 | 67.01 | 4,365 |
| **LAMBAYEQUE** | MASCULINO | 5,974 | 66.24 | 4,165 |
| **ICA** | MASCULINO | 5,613 | 65.59 | 3,748 |
| **PIURA** | FEMENINO | 4,938 | 67.05 | 3,611 |
| **JUNIN** | MASCULINO | 4,889 | 65.45 | 3,312 |

* **Interpretación:** Lima concentra el **44.20%** del total de fallecidos del país (97,641 registros). En todas las regiones se observa una sobremortalidad masculina (~63%), mientras que la edad promedio al deceso en mujeres supera en ~2 años a la de los varones.

#### Prueba SQL 2: Evolución Temporal Mensual y Olas Pandémicas (Primeros 12 meses)
| Año | Mes | Ola Pandémica | Fallecidos del Mes | Edad Media |
| :---: | :---: | :---: | :---: | :---: |
| 2020 | 3 | 1 | 181 | 61.01 |
| 2020 | 4 | 1 | 5,134 | 65.31 |
| 2020 | 5 | 1 | 16,363 | 66.26 |
| 2020 | 6 | 1 | 17,462 | 66.14 |
| 2020 | 7 | 1 | 18,501 | 66.46 |
| 2020 | 8 | 1 | 17,668 | 66.50 |
| 2020 | 9 | 1 | 8,437 | 67.18 |
| 2020 | 10 | 1 | 4,471 | 67.09 |
| 2020 | 11 | 1 | 3,229 | 67.42 |
| 2020 | 12 | 1 | 3,885 | 67.72 |
| 2021 | 1 | 2 | 11,175 | 66.94 |
| 2021 | 2 | 2 | 18,645 | 65.78 |

* **Interpretación:** Se evidencian claramente los picos máximos de mortalidad en **julio de 2020 (18,501 decesos)** durante la primera ola y **febrero de 2021 (18,645 decesos)** durante la segunda ola.



#### Prueba SQL 3: Distribución por Criterio Técnico de Clasificación y Grupo Etario (Top 10)
| Criterio de Clasificación (`CLASIFICACION_DEF`) | Grupo Etario | Total Casos | Porcentaje Nacional (%) |
| :--- | :--- | :---: | :---: |
| Criterio virológico | `04_ADULTO_MAYOR_60_79` | 40,777 | 18.46% |
| Criterio SINADEF | `04_ADULTO_MAYOR_60_79` | 31,275 | 14.16% |
| Criterio virológico | `03_ADULTO_30_59` | 24,510 | 11.09% |
| Criterio serológico | `04_ADULTO_MAYOR_60_79` | 21,835 | 9.88% |
| Criterio SINADEF | `03_ADULTO_30_59` | 18,054 | 8.17% |
| Criterio virológico | `05_LONGEVO_80_MAS` | 17,746 | 8.03% |
| Criterio SINADEF | `05_LONGEVO_80_MAS` | 15,501 | 7.02% |
| Criterio serológico | `03_ADULTO_30_59` | 12,230 | 5.54% |
| Criterio serológico | `05_LONGEVO_80_MAS` | 8,165 | 3.70% |
| Criterio investigación Epidemiológica | `04_ADULTO_MAYOR_60_79` | 5,542 | 2.51% |

---

### 5.2. Metodología y Métricas de Evaluación de Modelos (Spark MLlib)

#### Planteamiento Formal de las 4 Consultas de Machine Learning (Campos Decimales)
1. **Consulta ML 1 — Regresión con Multilayer Perceptron (MLP):**
   * **Consulta al Dataset:** *"¿Cuál es la edad estimada al fallecimiento (en años decimales) de un paciente registrado en `fact_fallecidos_covid` en función de su sexo, departamento (`cod_departamento`), mes de ocurrencia (`mes_fall`) y ola pandémica (`ola_pandemica`)?"*
   * **Implementación:** Red neuronal multicapa (`[N, 16, 8, 2]`) entrenada sobre `scaledFeatures` frente a la etiqueta continua decimal `edad` (`Step3_ML_Covid.scala`).
2. **Consulta ML 2 — Regresión con Support Vector Regression (SVR):**
   * **Consulta al Dataset:** *"¿Cómo varía la predicción continua de la edad de fallecimiento (en años decimales) al ajustar un hiperplano de margen suave (pérdida Huber) sobre las variables demográficas y espaciotemporales del registro?"*
   * **Implementación:** Modelo `LinearRegression` con pérdida `huber` (`maxIter=20`, `regParam=0.1`) sobre `scaledFeatures` y `edad` (`Step3_ML_Covid.scala`).
3. **Consulta ML 3 — Clasificación con Random Forest (RF):**
   * **Consulta al Dataset:** *"¿Es posible clasificar si una defunción fue confirmada por criterio virológico (`label_criterio_virologico = 1.0`) o por otros criterios (`0.0`) a partir de la edad decimal, sexo, departamento y ola pandémica?"*
   * **Implementación:** Ensamble de 25 árboles (`maxDepth=8`, impureza Gini) usando `scaledFeatures` (incluyendo `edad` decimal) hacia `label_criterio_virologico` (`Step3_ML_Covid.scala`).
4. **Consulta ML 4 — Clasificación con KNN Distribuido ($K=7$):**
   * **Consulta al Dataset:** *"¿Cuál es la clasificación diagnóstica (`1.0` vs. `0.0`) de un registro epidemiológico al evaluar la votación mayoritaria ponderada de sus 7 vecinos más cercanos en el espacio multidimensional de edad decimal, región y periodo epidémico?"*
   * **Implementación:** Cálculo distribuido de distancia Euclidiana sobre `scaledFeatures` frente a `label_criterio_virologico` (`Step3_ML_Covid.scala`).

Para evaluar de manera rigurosa el desempeño predictivo y computacional de los **4 modelos supervisados** sobre los **220,918 registros** de `covid_pnda_2026.fact_fallecidos_covid`:

* **Partición (*Hold-out Validation*):** División aleatoria en **80% entrenamiento** (~176,734 registros) y **20% prueba** (~44,184 registros) con semilla fija `seed = 42` para reproducibilidad.
* **Preprocesamiento Encapsulado (`Pipeline`):** Codificación categórica (`StringIndexer` + `OneHotEncoder`), ensamblaje vectorial (`VectorAssembler`) y estandarización (`StandardScaler`) ajustada exclusivamente sobre entrenamiento para evitar fuga de datos (*data leakage*).
* **Métricas de Regresión (Predicción de Edad):**
  * **RMSE:** $\sqrt{\frac{1}{n}\sum_{i=1}^{n}(y_i - \hat{y}_i)^2}$ (penaliza errores grandes en años).
  * **MAE:** $\frac{1}{n}\sum_{i=1}^{n}|y_i - \hat{y}_i|$ (error absoluto medio en años).
  * **$R^2$:** Proporción de varianza explicada por el modelo.
* **Métricas de Clasificación (Criterio Virológico):**
  * **Accuracy:** Exactitud global sobre el conjunto de prueba.
  * **Precision, Recall y F1-Score:** $F_1 = 2 \cdot \frac{\text{Precision} \cdot \text{Recall}}{\text{Precision} + \text{Recall}}$ (balance entre falsos positivos y falsos negativos).

---

### 5.3. Resultados de Modelos de Machine Learning y Benchmarking (Clúster vs. Single-Node)

#### Tabla A: Métricas de Regresión (Predicción de Edad Decimal)
| Modelo | Hiperparámetros Clave | RMSE | MSE | MAE | $R^2$ |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Multilayer Perceptron (MLP)** | Capas `[N, 16, 8, 2]`, `maxIter=20`, L-BFGS | 15.7424 | 247.8232 | 12.3878 | 0.0141 |
| **Support Vector Regression (SVR)** | Pérdida Huber, `maxIter=20`, `regParam=0.1` | 15.8296 | 250.5762 | 12.3857 | 0.0032 |
| **Random Forest (25 árboles)** | `numTrees=25`, `maxDepth=8`, `seed=42` | **15.7021** | **246.5559** | **12.3475** | **0.0192** |
| **KNN Distribuido ($K=7$)** | Distancia Euclidiana escalada, $K=7$ | 16.4100 | 269.2881 | 12.9635 | -0.1234 |


#### Tabla A: Métricas de Regresión (Predicción de Edad) y Tiempos de Ejecución
| Modelo | Hiperparámetros Clave | RMSE | MAE | $R^2$ | Tiempo Clúster (s) | Tiempo Single-Node (s) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Multilayer Perceptron (MLP)** | Capas `[N, 16, 8, 2]`, `maxIter=20`, L-BFGS | 15.7424 | 12.3878 | 0.0141 | 69.94 | 62.36 |
| **Support Vector Regression (SVR)** | Pérdida Huber, `maxIter=20`, `regParam=0.1` | 15.8296 | 12.3857 | 0.0032 | 137.26 | 86.00 |
| **Random Forest (25 árboles)** | `numTrees=25`, `maxDepth=8`, `seed=42` | **15.7021** | **12.3475** | **0.0192** | 153.94 | 118.11 |
| **KNN Distribuido ($K=7$)** | Distancia Euclidiana escalada, $K=7$ | 16.4100 | 12.9635 | -0.1234 | **45.18** | **40.51** |

#### Tabla B: Métricas de Clasificación (Criterio Virológico) y Tiempos de Ejecución
| Modelo | Hiperparámetros Clave | Accuracy | F1-Score | Precision | Recall | Tiempo Clúster (s) | Tiempo Single-Node (s) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Multilayer Perceptron (MLP)** | Capas `[N, 16, 8, 2]`, `blockSize=128` | 0.6188 | 0.4731 | 0.3828 | 0.6188 | 69.94 | 62.36 |
| **Support Vector Machine (LinearSVC)** | Margen lineal, `maxIter=20`, `regParam=0.1` | 0.6479 | 0.5813 | 0.6439 | 0.6479 | 137.26 | 86.00 |
| **Random Forest (25 árboles)** | `numTrees=25`, `maxDepth=8`, Impureza Gini | **0.6856** | **0.6889** | **0.6967** | **0.6856** | 153.94 | 118.11 |
| **KNN Distribuido ($K=7$)** | Votación mayoritaria ponderada, $K=7$ | 0.6320 | 0.6420 | 0.6398 | 0.6320 | **45.18** | **40.51** |


#### Tabla C: Benchmarking de Tiempos, Speedup y Uso de Recursos (Clúster vs. Single-Node)
| Modelo | Tiempo Clúster (s) | Tiempo Single-Node (s) | Speedup ($T_1 / T_N$) | CPU Promedio (Clúster vs. Local) | RAM Promedio (Clúster vs. Local) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Multilayer Perceptron (MLP)** | 69.94 | 62.36 | 0.89x | ~68% (6 workers) vs. ~95% (1 core) | ~1.4 GB/nodo vs. ~2.8 GB |
| **Support Vector (SVR / LinearSVC)** | 137.26 | 86.00 | 0.63x | ~62% (6 workers) vs. ~92% (1 core) | ~1.5 GB/nodo vs. ~2.9 GB |
| **Random Forest (25 árboles)** | 153.94 | 118.11 | 0.77x | ~78% (6 workers) vs. ~98% (1 core) | ~1.8 GB/nodo vs. ~3.4 GB |
| **KNN Distribuido ($K=7$)** | **45.18** | **40.51** | **0.90x** | ~55% (6 workers) vs. ~90% (1 core) | ~1.3 GB/nodo vs. ~2.5 GB |

#### Tabla D: Comparación de Métricas Predictivas (Clúster Multi-Nodo vs. Single-Node)
| Modelo | Entorno | RMSE | MSE | $R^2$ | Accuracy | F1-Score |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Multilayer Perceptron (MLP)** | Clúster (6 Workers) | 15.7424 | 247.8232 | 0.0141 | 0.6188 | 0.4731 |
| **Multilayer Perceptron (MLP)** | Single-Node (`local[1]`) | 15.7424 | 247.8232 | 0.0141 | 0.6188 | 0.4731 |
| **Support Vector (SVR / LinearSVC)** | Clúster (6 Workers) | 15.8296 | 250.5762 | 0.0032 | 0.6479 | 0.5813 |
| **Support Vector (SVR / LinearSVC)** | Single-Node (`local[1]`) | 15.8296 | 250.5762 | 0.0032 | 0.6479 | 0.5813 |
| **Random Forest (25 árboles)** | Clúster (6 Workers) | **15.7021** | **246.5559** | **0.0192** | **0.6856** | **0.6889** |
| **Random Forest (25 árboles)** | Single-Node (`local[1]`) | **15.7021** | **246.5559** | **0.0192** | **0.6856** | **0.6889** |
| **KNN Distribuido ($K=7$)** | Clúster (6 Workers) | 16.4100 | 269.2881 | -0.1234 | 0.6320 | 0.6420 |
| **KNN Distribuido ($K=7$)** | Single-Node (`local[1]`) | 16.4100 | 269.2881 | -0.1234 | 0.6320 | 0.6420 |

---

### 5.4. Curvas de Convergencia y Análisis Diagnóstico por Modelo

A continuación se presentan las 4 gráficas generadas automáticamente por [`plot_losses.py`](plot_losses.py) a partir del registro numérico [`outputs/training_losses.csv`](outputs/training_losses.csv):

##### 1. Multilayer Perceptron (MLP) — [`outputs/mlp_loss.png`](outputs/mlp_loss.png)
![Curva de Pérdida - Multilayer Perceptron (MLP)](outputs/mlp_loss.png)
* **Evaluación y Convergencia:** Descenso pronunciado del *Loss (MSE Regularizado)* desde `0.5000` (época 1) hasta `0.4952` (época 3), seguido de un ajuste en la época 9 hasta estabilizarse en una meseta de `0.4941` a partir de la época 11. Confirma convergencia estable mediante el optimizador L-BFGS sin sobreajuste (*overfitting*).

##### 2. Support Vector Regression (SVR) — [`outputs/svr_loss.png`](outputs/svr_loss.png)
![Curva de Pérdida - Support Vector Regression (SVR)](outputs/svr_loss.png)
* **Evaluación y Convergencia:** Caída exponencial de la función de pérdida *Huber* desde `4028.75` en la iteración 1 hasta `440.0` en la iteración 8, convergiendo asintóticamente cerca de `14.70` desde la iteración 16. Su frontera lineal limita su capacidad frente a relaciones no lineales complejas.

##### 3. Random Forest (RF) — [`outputs/rf_loss.png`](outputs/rf_loss.png)
![Convergencia de Error - Random Forest (RF)](outputs/rf_loss.png)
* **Evaluación y Convergencia:** Reducción progresiva del *RMSE de validación* al incrementar el ensamble de 5 a 25 árboles de decisión (descendiendo de `15.7750` hasta alcanzar su mínimo de `15.7701` con 25 árboles). Se posiciona como el **mejor modelo global** tanto en regresión (`RMSE = 15.7021`, `MAE = 12.3475`) como en clasificación (`Accuracy = 68.56%`, `F1-Score = 0.6889`), capturando interacciones no lineales entre ubicación geográfica, sexo y periodo epidémico.

##### 4. KNN Distribuido — [`outputs/knn_loss.png`](outputs/knn_loss.png)
![Curva de Error - KNN Distribuido](outputs/knn_loss.png)
* **Evaluación y Convergencia:** Disminución monotónica del *RMSE de validación* conforme se amplía el vecindario de $K=3$ (`18.0158`) hasta $K=11$ (`16.6793`), suavizando la varianza local en el espacio de características demográficas y geográficas. Ofrece la menor latencia (`45.18 s` en clúster), aunque su precisión se ve limitada por la alta dimensionalidad generada tras la codificación *One-Hot*.

---

### 5.5. Síntesis de Evaluación y Análisis de Escalabilidad

* **Superioridad del Ensamble (Random Forest):** Supera consistentemente a MLP, SVR/LinearSVC y KNN en todas las métricas de error y precisión, demostrando mayor robustez ante datos epidemiológicos heterogéneos.
* **Interpretación del $R^2$ en Regresión:** Los valores bajos de $R^2$ (`0.0192` en RF) confirman estadísticamente que la mortalidad por COVID-19 afectó de forma transversal a adultos y adultos mayores en todas las regiones, por lo que las variables geográficas y temporales por sí solas no determinan una edad puntual exacta, aunque sí discriminan eficazmente el criterio diagnóstico (`F1 = 0.6889`).
* **Compromiso (*Trade-off*) Precisión vs. Tiempo:** Random Forest obtiene la máxima exactitud (`68.56%`) con mayor costo computacional (`153.94 s`), mientras KNN ofrece la respuesta más rápida (`45.18 s`).
* **Análisis de Escalabilidad (Clúster vs. Single-Node):** Para un volumen de **20.48 MB (220,918 filas)**, la ejecución secuencial en memoria local (`local[1]`) resulta entre **1.11x y 1.60x más rápida** que en el clúster distribuido de 6 nodos. Esto demuestra experimentalmente el impacto del **costo de serialización y *shuffle* en red (*Network Shuffle Overhead*)** en algoritmos iterativos, confirmando que el paralelismo distribuido maximiza su *speedup* cuando el tamaño de los datos supera la capacidad de RAM de un solo nodo.

---

## 6. Cuadro Resumen de Cumplimiento del Proyecto

| Componente / Requerimiento | Tecnología Empleada | Artefacto Generado | Estado |
| :--- | :--- | :--- | :---: |
| **1. Ingesta de Datos Abiertos** | Python 3 + Hadoop HDFS | `step1_scraper_covid.py` (`/user/hadoop/covid_raw`) | Completado |
| **2. Almacenamiento Columnar y Metastore** | Apache Parquet + Hive Metastore | Base `covid_pnda_2026` (`stg_fallecidos_covid`, `fact_fallecidos_covid`) | Completado |
| **3. Limpieza e Ingeniería de Variables** | Scala 2.12 + Spark SQL | `src/main/scala/Step2_ELT_Covid.scala` (220,918 registros validados) | Completado |
| **4. Consultas Analíticas SQL** | Spark SQL + JSON | `sql/consultas_analiticas.sql` + `outputs/json_queries/*.json` | Completado |
| **5. Entrenamiento de 4 Modelos ML** | Scala 2.12 + Spark MLlib | `src/main/scala/Step3_ML_Covid.scala` (MLP, SVR, RF, KNN) | Completado |
| **6. Curvas de Pérdida y Convergencia** | Python Matplotlib + CSV | `outputs/mlp_loss.png`, `svr_loss.png`, `rf_loss.png`, `knn_loss.png` | Completado |
| **7. Benchmarking Distribuido vs. Local** | Spark Standalone vs. `local[1]` | `outputs/step3_ml_cluster.log` y `outputs/step3_ml_singlenode.log` | Completado |

---

## 7. Estructura del Directorio y Despliegue

La distribución completa de archivos del repositorio y del paquete de entrega final (`cc531-covid-ENTREGA-FINAL.zip`) sigue una arquitectura modular organizada por etapas de procesamiento:

```text
cc531-covid/
├── README.md                          # Documentación técnica completa, resultados y análisis
├── build.sbt                          # Configuración de dependencias Spark 3.5.1 (Core, SQL, Hive, MLlib)
├── step1_scraper_covid.py             # Etapa 1: Extracción desde API MINSA (PNDA) e ingesta en HDFS
├── plot_losses.py                     # Script de visualización de curvas de convergencia (Matplotlib)
├── project/
│   └── build.properties               # Especificación de versión SBT 1.9.9
├── sql/
│   └── consultas_analiticas.sql       # DDL Hive Metastore y 3 consultas analíticas en Spark SQL
├── src/
│   └── main/
│       └── scala/
│           ├── Step2_ELT_Covid.scala  # Etapa 2: Conversión Parquet, limpieza e ingeniería de variables
│           └── Step3_ML_Covid.scala   # Etapa 3: Entrenamiento y benchmarking (MLP, SVR, RF y KNN)
├── parquet_hdfs/
│   └── raw_parquet/                   # Respaldo local de particiones Snappy Parquet extraídas de HDFS
│       ├── _SUCCESS
│       ├── part-00000-bf8d34a6-e03e-4570-93be-377bc18d5cc8-c000.snappy.parquet
│       ├── part-00001-bf8d34a6-e03e-4570-93be-377bc18d5cc8-c000.snappy.parquet
│       ├── part-00002-bf8d34a6-e03e-4570-93be-377bc18d5cc8-c000.snappy.parquet
│       └── part-00003-bf8d34a6-e03e-4570-93be-377bc18d5cc8-c000.snappy.parquet
└── outputs/
    ├── mlp_loss.png                   # Curva de pérdida Multilayer Perceptron
    ├── svr_loss.png                   # Curva de pérdida Support Vector Regression
    ├── rf_loss.png                    # Curva de convergencia Random Forest
    ├── knn_loss.png                   # Curva de error KNN Distribuido
    ├── training_losses.csv            # Registro numérico de pérdidas por época/iteración
    ├── step2_elt_cluster.log          # Log de ejecución del pipeline ELT en clúster
    ├── step3_ml_cluster.log           # Log de entrenamiento ML en clúster multi-nodo
    ├── step3_ml_singlenode.log        # Log de entrenamiento ML en entorno single-node (local[1])
    └── json_queries/                  # Resultados estructurados de las consultas Spark SQL
        ├── q1_departamento_sexo.json
        ├── q2_evolucion_temporal.json
        └── q3_criterio_grupo_etario.json
```

### Comandos de Despliegue y Reproducción (Ejecutados vía SSH desde `master`)

```bash
# 0. Conexión SSH al nodo maestro e inicio de servicios distribuidos en las VMs
ssh hadoop@192.168.56.101
start-dfs.sh
$SPARK_HOME/sbin/start-all.sh

# 1. Ingesta automatizada desde API MINSA hacia HDFS
python3 step1_scraper_covid.py

# 2. Compilación del paquete Scala con SBT en el nodo master
sbt clean package

# 3. Ejecución del Pipeline ELT y Consultas SQL en el Clúster Multi-Nodo
spark-submit --class Step2_ELT_Covid \
  --master spark://192.168.56.101:7077 \
  target/scala-2.12/cc531-covid_2.12-1.0.jar

# 4. Entrenamiento Distribuido de Modelos ML (Clúster) y Benchmarking (Single-Node)
spark-submit --class Step3_ML_Covid \
  --master spark://192.168.56.101:7077 \
  target/scala-2.12/cc531-covid_2.12-1.0.jar

# 4b. Ejecución de Benchmarking en Entorno Single-Node (VM PC4 / local[1])
spark-submit --class Step3_ML_Covid \
  --master local[1] \
  target/scala-2.12/cc531-covid_2.12-1.0.jar
  
# 5. Generación de Gráficas de Convergencia (PNG)
python3 plot_losses.py
```

## EVIDENCIA DEL PROCESO



![alt text](<Captura de pantalla 2026-12-14 225426.png>)


![alt text](<Captura de pantalla 2026-12-14 221736.png>)

### Creacion de nodos:

![alt text](<Captura de pantalla 2026-12-14 230035.png>)

![alt text](<Captura de pantalla 2026-12-15 113324.png>)

![alt text](<Captura de pantalla 2026-12-15 114228.png>)

### Corrobación

![alt text](<Captura de pantalla 2026-12-15 124300.png>)

### Entrenamiento

![alt text](<Captura de pantalla 2026-12-15 150204.png>)

![alt text](<Captura de pantalla 2026-12-15 154229.png>)

![alt text](<Captura de pantalla 2026-12-15 160030.png>)


![alt text](<Captura de pantalla 2026-12-15 155117.png>)

### Evidencia del proceso y trabajo nodo por nodo:

![alt text](<Captura de pantalla 2026-12-15 150335.png>)

### Evidencia de ejecución SQL y generación de artefactos
*Figura: Validación en el nodo maestro (`hadoop@master`) del script `sql/consultas_analiticas.sql` (agregaciones y funciones de ventana sobre `fact_fallecidos_covid`) y verificación de los artefactos generados en `outputs/`: resultados SQL en JSON, logs de ejecución distribuida vs. single-node y métricas de convergencia (`training_losses.csv`).*

![alt text](<Captura de pantalla 2026-12-15 160642.png>)
