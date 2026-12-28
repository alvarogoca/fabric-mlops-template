# Fabric MLOps Template

Plantilla de referencia para la gestión del ciclo de vida de modelos de Machine Learning con **Microsoft Fabric, PySpark y MLflow**.

El proyecto proporciona una estructura modular y reutilizable para automatizar la configuración del entorno, el entrenamiento y registro de modelos, la evaluación y promoción de nuevas versiones y la ejecución de procesos de inferencia distribuida.

## 1. Objetivo y alcance

El objetivo principal de esta plantilla es mostrar cómo implementar un flujo de trabajo de **MLOps en Microsoft Fabric**, integrando las capacidades de MLflow con los notebooks de PySpark, los recursos nativos de Fabric y una estrategia explícita de gestión del ciclo de vida de los modelos.

La carga de datos, el preprocesamiento y el entrenamiento corresponden a un **caso de uso demostrativo (dummy)**. Se utiliza el conjunto de datos Titanic, disponible a través de Seaborn, y se entrena un modelo sencillo de clasificación binaria mediante LightGBM de SynapseML.

Estas etapas se han simplificado deliberadamente para disponer de un modelo funcional que permita ejemplificar el flujo de MLOps de principio a fin. No se ha profundizado en el análisis exploratorio de los datos, su calidad, la ingeniería de variables, la optimización de hiperparámetros ni la selección del algoritmo. Por tanto, el rendimiento predictivo del modelo no constituye un objetivo del proyecto.

La plantilla está específicamente orientada al desarrollo de soluciones de Machine Learning basadas en **DataFrames de Spark (PySpark)**, aprovechando las capacidades de procesamiento distribuido que proporciona Microsoft Fabric.

Aunque el conjunto de datos utilizado en el ejemplo es de tamaño reducido y su carga inicial se realiza mediante Seaborn, que devuelve un DataFrame de pandas, este se convierte inmediatamente en un DataFrame de Spark. De este modo, el preprocesamiento de los datos, el entrenamiento y la evaluación del modelo, la promoción de versiones y la ejecución de los procesos de inferencia se realizan sobre estructuras de datos de Spark.

Esta decisión responde a la intención de proporcionar una plantilla representativa de escenarios empresariales en los que el volumen de datos puede requerir capacidades de procesamiento distribuido, independientemente del tamaño del conjunto de datos utilizado en el caso de uso demostrativo.

Por tanto, aunque los principios de MLOps y la estrategia de gestión del ciclo de vida de los modelos son extrapolables a otros frameworks de Machine Learning, la implementación proporcionada está diseñada específicamente para trabajar con PySpark y modelos compatibles con Spark ML. Su adaptación a otros frameworks, como scikit-learn, requeriría modificar determinados componentes de entrenamiento, registro, evaluación e inferencia.

El principal valor de la plantilla reside en los siguientes componentes:

- Automatización del despliegue y configuración del Environment y de la Variable Library.
- Gestión centralizada de los parámetros de ejecución.
- Creación y gestión de experimentos y ejecuciones (*runs*) de MLflow.
- Registro de modelos versionados, métricas de evaluación y artefactos.
- Evaluación comparativa de versiones y promoción automática según criterios de rendimiento.
- Gestión de los estados del ciclo de vida de los modelos mediante tags.
- Recuperación de la versión seleccionada para producción e inferencia distribuida sobre DataFrames de Spark.
- Trazabilidad de las predicciones y separación entre los procesos de entrenamiento e inferencia.

La plantilla constituye un punto de partida para nuevos proyectos de Machine Learning, no una solución de MLOps lista para producción sin adaptación.

## 2. Tecnologías y compatibilidad

| Tecnología | Utilización |
|---|---|
| Microsoft Fabric | Plataforma de ejecución, almacenamiento y gestión de recursos. |
| PySpark y Spark ML | Procesamiento distribuido, transformación de variables e inferencia mediante pipelines de Spark. |
| SynapseML (LightGBM) | Algoritmo de clasificación binaria utilizado en el ejemplo. |
| MLflow 2.22.0 | Seguimiento de experimentos, registro y versionado de modelos. |
| Lakehouse y Delta Lake | Persistencia de los conjuntos de datos intermedios y resultados de inferencia. |
| Variable Libraries | Centralización de la configuración de los notebooks. |
| Fabric REST API y Semantic Link (SemPy) | Creación, consulta y organización de recursos dentro del workspace. |
| Seaborn | Carga del conjunto de datos de ejemplo. |

La plantilla se originó inicialmente para **Microsoft Fabric Runtime 1.3**. Posteriormente se ha probado en **Runtime 2.0**, confirmándose su funcionamiento en dicho runtime. El Environment incluido en esta versión está configurado para Runtime 2.0.

Se mantiene explícitamente la dependencia `mlflow-skinny==2.22.0` en la configuración del Environment. Esta decisión preserva la combinación de APIs y comportamiento del registro de modelos con la que se desarrolló y validó la estrategia de versionado mediante tags. No implica que MLflow 2.22.0 sea la única versión compatible con Fabric ni que una versión posterior habilite por sí sola todas las capacidades de su registro de modelos.

Antes de actualizar el runtime o la versión de MLflow, se recomienda verificar la compatibilidad de las dependencias, la serialización y recuperación de los pipelines de Spark, el registro de versiones y el flujo de promoción e inferencia.

## 3. Estructura del repositorio

```text
Fabric MLOps Template/
├── Proyecto/
│   ├── Environments/
│   ├── Notebooks/
│   │   ├── nb_environment_setup.ipynb
│   │   └── nb_variable_libraries_setup.ipynb
│   └── Variables/
├── Modelo/
│   ├── Experimentos/
│   ├── Modelos/
│   └── Notebooks/
│       ├── nb_01_data_modeling.ipynb
│       ├── nb_02_data_preprocessing.ipynb
│       ├── nb_03_model_training.ipynb
│       ├── nb_04_model_promotion.ipynb
│       ├── nb_05_model_inference.ipynb
│       └── src/
│           ├── data/
│           │   ├── loader.ipynb
│           │   └── preprocessor.ipynb
│           ├── model/
│           │   └── trainer.ipynb
│           └── mlflow/
│               ├── tracker.ipynb
│               ├── promoter.ipynb
│               └── predictor.ipynb
├── Pipelines/
│   ├── nb_training_pipeline.ipynb
│   └── nb_inference_pipeline.ipynb
└── README.md
```

Las carpetas `Proyecto/Environments`, `Proyecto/Variables`, `Modelo/Experimentos` y `Modelo/Modelos` se encuentran vacías en la distribución original de la plantilla. Los Environments, Variable Libraries, ML Experiments y ML Models son elementos administrados por Microsoft Fabric que no se incluyen como archivos descargables en la exportación de notebooks.

Estas rutas se conservan para representar la estructura de destino del workspace y facilitar el despliegue desde cero. En lugar de distribuir instancias de recursos existentes, la plantilla incorpora los notebooks responsables de crearlos y configurarlos mediante código. Una vez importada la estructura y configurados los requisitos del entorno de destino, la ejecución de los notebooks de despliegue y del pipeline de entrenamiento genera los recursos correspondientes.

Si el repositorio se distribuye mediante Git, puede ser necesario incluir archivos `.gitkeep` para conservar las carpetas vacías, o crearlas en el workspace antes de ejecutar los notebooks.

## 4. Arquitectura y flujo de ejecución

La solución se organiza en tres bloques independientes: preparación del entorno, entrenamiento y promoción, e inferencia.

```mermaid
flowchart TD
    E["Environment Setup"] --> A["Environment publicado"]
    V["Variable Libraries Setup"] --> B["Configuración centralizada"]
    A --> T
    B --> T
    B --> I
    A --> I

    subgraph T["Training Pipeline"]
        D["01 · Data Modeling"] --> P["02 · Data Preprocessing"]
        P --> M["03 · Model Training"]
        M --> R["04 · Model Promotion"]
    end

    M --> X["MLflow Experiment / Run"]
    M --> C["Model Registry: candidate"]
    C --> R
    R --> G["Model Registry: champion"]

    subgraph I["Inference Pipeline"]
        F["05 · Model Inference"]
    end

    G --> F
    F --> O["Tabla Delta de predicciones"]
```

### 4.1. Notebooks de configuración

| Notebook | Responsabilidad |
|---|---|
| [nb_environment_setup](Proyecto/Notebooks/nb_environment_setup.ipynb) | Creación, actualización y publicación del Environment, incluyendo runtime, recursos de Spark y dependencias externas. |
| [nb_variable_libraries_setup](Proyecto/Notebooks/nb_variable_libraries_setup.ipynb) | Creación o sustitución de la Variable Library con la configuración del proyecto y su ubicación en el workspace. |

### 4.2. Notebooks de procesamiento y modelo

| Notebook | Responsabilidad |
|---|---|
| [nb_01_data_modeling](Modelo/Notebooks/nb_01_data_modeling.ipynb) | Carga del dataset de ejemplo como DataFrame de Spark y persistencia en una tabla Delta. |
| [nb_02_data_preprocessing](Modelo/Notebooks/nb_02_data_preprocessing.ipynb) | Selección de la variable objetivo y las variables predictoras y persistencia del conjunto de datos preprocesado. |
| [nb_03_model_training](Modelo/Notebooks/nb_03_model_training.ipynb) | Separación de datos, construcción del vector de características, entrenamiento de LightGBM, evaluación, registro del pipeline de Spark ML y logging de métricas en MLflow. |
| [nb_04_model_promotion](Modelo/Notebooks/nb_04_model_promotion.ipynb) | Comparación de las versiones candidate y champion, actualización de sus estados mediante tags y cierre de la ejecución de MLflow. |
| [nb_05_model_inference](Modelo/Notebooks/nb_05_model_inference.ipynb) | Carga y preprocesamiento de los datos, recuperación de la versión champion, generación de predicciones y persistencia de los resultados. |

### 4.3. Clases reutilizables

La lógica funcional se encapsula en clases auxiliares ubicadas en `Modelo/Notebooks/src/`, que se cargan mediante el comando `%run` de Microsoft Fabric.

| Clase | Notebook | Responsabilidad |
|---|---|---|
| `Loader` | `data/loader` | Carga del dataset de Seaborn y conversión a DataFrame de Spark. |
| `Preprocessor` | `data/preprocessor` | Selección de variables del ejemplo. |
| `ModelTrainer` | `model/trainer` | Partición de datos, preparación de características, entrenamiento, evaluación y construcción del pipeline entrenado. |
| `MLflowTracker` | `mlflow/tracker` | Configuración de MLflow, creación de experimentos y runs, obtención de la firma del modelo, registro del pipeline, logging de métricas y organización de recursos de Fabric. |
| `ModelPromoter` | `mlflow/promoter` | Recuperación y validación de versiones, evaluación comparativa, promoción y archivado de modelos, y cierre de runs. |
| `MLflowPredictor` | `mlflow/predictor` | Localización de la versión champion, carga mediante su número de versión, inferencia y formateo de las predicciones con metadatos de trazabilidad. |

Las tres clases del directorio `mlflow/` constituyen el núcleo reutilizable de MLOps de la plantilla. Al adaptar el ejemplo a otro problema, los componentes de datos y entrenamiento podrán sustituirse manteniendo, con los ajustes necesarios, el mecanismo de seguimiento, registro, promoción e inferencia.

## 5. Gestión del ciclo de vida de los modelos con MLflow

### 5.1. Motivación y estrategia de versionado

En una instalación convencional de MLflow, los *model aliases* permiten asignar referencias lógicas a versiones concretas de un modelo registrado y recuperar, por ejemplo, la versión destinada a producción mediante el alias `champion`, sin necesidad de conocer su número de versión.

En el registro administrado de MLflow de Microsoft Fabric utilizado y validado para esta plantilla, las operaciones de gestión de aliases no están disponibles. Esta limitación de la integración con Fabric obliga a resolver explícitamente qué versión debe utilizarse en cada etapa del ciclo de vida.

Para evitar una gestión manual de los números de versión en los notebooks consumidores, se ha implementado una alternativa mediante **tags de versión del modelo**, acompañada de funciones que gestionan las transiciones de estado y verifican la coherencia del registro.

Esta estrategia es independiente de los aliases nativos de MLflow: los tags son metadatos y su interpretación depende de las reglas implementadas en las clases auxiliares. La versión de MLflow se ha mantenido en 2.22.0 para conservar el comportamiento validado de esta integración, no porque el uso de una versión posterior implique necesariamente que los aliases estén soportados por el servicio.

### 5.2. Tags de gestión del ciclo de vida

| Tag | Valores | Finalidad |
|---|---|---|
| `lifecycle_status` | `candidate`, `champion`, `archived` | Identificar la función de la versión dentro del ciclo de vida del modelo. |
| `validation_status` | `pending`, `approved`, `rejected` | Identificar el resultado del proceso de validación. |
| `promotion_pr_auc` | Valor numérico almacenado como texto | Registrar el área bajo la curva precision-recall obtenida durante la evaluación de promoción. |

Las nuevas versiones se registran con `lifecycle_status=candidate` y `validation_status=pending`. La promoción evalúa las versiones disponibles y actualiza sus estados conforme a las siguientes reglas:

| Versión | Estado de ciclo de vida | Estado de validación |
|---|---|---|
| Nueva versión pendiente de evaluación | `candidate` | `pending` |
| Versión seleccionada para inferencia | `champion` | `approved` |
| Versión champion sustituida por otra | `archived` | `approved` |
| Versión candidate no seleccionada | `archived` | `rejected` |

El archivado es lógico: las versiones se mantienen en el registro para conservar el histórico y facilitar auditorías. La plantilla no elimina los modelos archivados ni implementa un procedimiento automático de rollback.

### 5.3. Entrenamiento, tracking y registro

El conjunto preprocesado se divide de forma aleatoria en entrenamiento, validación y test, con proporciones aproximadas del 70 %, 10 % y 20 % y semilla fija (`42`). El ejemplo utiliza `VectorAssembler` y un clasificador binario LightGBM de SynapseML, que se integra en un `PipelineModel` de Spark ML.

El tracker registra el pipeline completo, incluyendo la transformación de las variables de entrada y el modelo entrenado, junto con su firma de entrada y salida. Esto permite recuperar las transformaciones y el modelo como un único artefacto durante la inferencia.

Cada entrenamiento genera una nueva versión en el Model Registry, asociada al run correspondiente. Se registran métricas de clasificación (accuracy, precision, recall y F1), log loss, Brier score y métricas de referencia basadas en la prevalencia de la clase positiva en el conjunto de entrenamiento. La clase también proporciona un método de logging de parámetros, aunque el notebook de ejemplo no lo invoca explícitamente.

El experimento y el modelo se crean o localizan en el workspace actual y se organizan en las carpetas configuradas. El acceso al tracking y al registro utiliza la URI de MLflow de Fabric:

```text
sds://api.fabric.microsoft.com/v1/workspaces/<workspace_id>/mlflow
```

El identificador del workspace se recupera dinámicamente del contexto de ejecución.

### 5.4. Evaluación y promoción

La promoción compara las versiones candidate y, cuando existe, la versión champion, sobre un mismo DataFrame de evaluación utilizando **PR-AUC** (`areaUnderPR` de Spark ML).

El proceso sigue las siguientes reglas:

1. Recuperar las versiones registradas y verificar su disponibilidad.
2. Identificar la versión champion y las versiones candidate.
3. Evaluar las versiones sobre el conjunto de test proporcionado.
4. Seleccionar el mejor candidate según su PR-AUC. En caso de empate, priorizar el número de versión más reciente.
5. Promover el mejor candidate si todavía no existe un champion o si supera al champion actual en más de la mejora mínima configurada.
6. Archivar el champion anterior, cuando corresponda, y los candidates no seleccionados.
7. Comprobar el estado final del registro y devolver el resultado del proceso.

El umbral configurado en el notebook es `min_improvement=0.01`, equivalente a una mejora **absoluta superior a 0,01 en PR-AUC**. Si no se alcanza este criterio, se conserva la versión champion existente. En el primer entrenamiento se selecciona el mejor candidate disponible sin exigir un umbral de rendimiento absoluto.

La implementación incorpora comprobaciones orientadas a detectar cambios del registro durante la evaluación, referencias residuales a versiones eliminadas y la existencia de múltiples champions. En este último caso, el promotor puede resolver la situación evaluando las versiones y conservando la mejor.

> **Importante:** las actualizaciones de tags son operaciones independientes, no una transacción atómica. Deben evitarse promociones concurrentes sobre un mismo modelo. En caso de fallo parcial, es necesario revisar el estado del registro antes de reintentar el proceso o ejecutar inferencias.

### 5.5. Inferencia y trazabilidad

El predictor resuelve la versión identificada mediante `lifecycle_status=champion` y verifica que exista una única versión en estado `READY`. Si estas condiciones no se cumplen, se detiene el proceso de inferencia.

Una vez identificada la versión, el pipeline se carga explícitamente mediante la URI:

```text
models:/<model_name>/<version>
```

La inferencia se ejecuta mediante `.transform()` sobre el DataFrame de PySpark. El resultado conserva las columnas recibidas por el predictor e incorpora las siguientes variables:

| Columna | Descripción |
|---|---|
| `Prediccion` | Clase predicha por el modelo (0 o 1). |
| `Scoring` | Probabilidad estimada de pertenencia a la clase positiva (1). |
| `NombreModelo` | Nombre del modelo registrado en MLflow. |
| `VersionModelo` | Número de versión utilizado para la inferencia. |
| `RunId` | Identificador del run asociado a la versión del modelo. |

La resolución del champion mediante tags evita fijar manualmente el número de versión en el proceso de inferencia. El registro del identificador efectivo del modelo permite conocer qué versión produjo cada resultado.

En esta implementación, la promoción representa la selección de una versión para inferencia batch en Fabric, no el despliegue de un servicio de predicción en tiempo real.

## 6. Configuración centralizada

La biblioteca `vl_variables` contiene los parámetros compartidos por los notebooks de procesamiento, entrenamiento, promoción e inferencia.

| Variable | Valor de ejemplo | Descripción |
|---|---|---|
| `dataset` | `titanic` | Dataset de origen. |
| `tabla_data_modeled` | `ml.titanic_data_modeled` | Tabla de datos cargados. |
| `tabla_data_preprocessed` | `ml.titanic_data_preprocessed` | Tabla de datos preprocesados. |
| `tabla_data_inference` | `ml.titanic_data_inference` | Tabla de predicciones. |
| `label_col` | `survived` | Variable objetivo. |
| `feature_cols` | `["pclass", "age", "sibsp", "parch", "fare"]` | Variables predictoras. |
| `model_metric` | `average_precision` | Métrica configurada en el clasificador LightGBM. |
| `mlflow_experiment_name` | `xp_titanic_01_training` | Nombre del experimento de MLflow. |
| `mlflow_experiment_route` | `Modelo/Experimentos` | Ubicación del experimento. |
| `mlflow_model_name` | `ml_titanic_01_pipeline` | Nombre del modelo registrado. |
| `mlflow_model_route` | `Modelo/Modelos` | Ubicación del modelo registrado. |
| `mlflow_artifact_path` | `pipeline` | Ruta relativa del artefacto dentro del run. |

La configuración se define como código en `nb_variable_libraries_setup`. Las listas y estructuras complejas se almacenan como cadenas JSON y deben deserializarse en los notebooks consumidores cuando se requiera recuperar su estructura original.

El consumo de los parámetros se realiza mediante:

```python
config = notebookutils.variableLibrary.getLibrary("vl_variables")
dataset = config.dataset
```

En la implementación actual, algunos parámetros técnicos, como las proporciones de partición, la semilla, el umbral de promoción y la selección de columnas del preprocesador, se definen en los notebooks o clases correspondientes. La métrica de LightGBM y la métrica de promoción son configuraciones distintas.

## 7. Despliegue en un nuevo workspace

### 7.1. Requisitos previos

- Workspace de Microsoft Fabric con capacidad habilitada para las cargas de trabajo de Data Science y Spark.
- Permisos suficientes para ejecutar notebooks, crear y modificar tablas, generar Environments y Variable Libraries, crear y gestionar experimentos y modelos de MLflow, y organizar recursos mediante la API REST.
- Lakehouse de destino asociado a los notebooks que consultan o escriben tablas. Para los nombres de tabla incluidos en el ejemplo, comprobar que el Lakehouse admite esquemas y que existe el esquema `ml`, o modificar la configuración de las tablas.
- Disponibilidad de las librerías utilizadas por la plantilla en el runtime y en el Environment seleccionado: MLflow, SynapseML, Semantic Link, PySpark, Seaborn y dependencias auxiliares.
- Acceso a Internet o disponibilidad local del dataset de Seaborn, ya que el cargador puede necesitar descargarlo.

### 7.2. Inicialización de los recursos

1. **Importar los notebooks y reproducir la estructura de carpetas.** Descomprimir el proyecto y organizar los notebooks en el workspace conservando los nombres y las rutas relativas de referencia. Los notebooks auxiliares deben estar disponibles en el workspace para su carga mediante `%run`. Comprobar que las llamadas se resuelven sin ambigüedad y crear previamente la carpeta `Proyecto/Variables`, si no existe.
2. **Revisar las asociaciones de los notebooks importados.** Los archivos exportados pueden conservar metadatos vinculados al Lakehouse y al Environment de origen. Los notebooks de configuración deben poder arrancar con un entorno de ejecución válido del workspace de destino antes de crear el Environment de la plantilla.
3. **Configurar y ejecutar `nb_environment_setup`.** Revisar el runtime, los recursos de Spark, las dependencias externas y la carpeta de destino. El notebook creará o actualizará el Environment `Runtime2.0MLflow` y gestionará su publicación. Si la configuración publicada coincide con la solicitada según las comprobaciones implementadas, se evitan operaciones redundantes.
4. **Asociar el Environment publicado y el Lakehouse de destino.** Seleccionar los recursos correspondientes en los notebooks y puntos de entrada que los requieran. Esta asociación no se realiza automáticamente mediante el notebook de configuración. Ajustar los recursos de Spark a la capacidad de destino: la configuración incluida puede estar sobredimensionada para el ejemplo de Titanic.
5. **Configurar y ejecutar `nb_variable_libraries_setup`.** Revisar los nombres de tablas, dataset, modelo, experimento y rutas. Se creará la biblioteca `vl_variables` y se moverá a `Proyecto/Variables`. Las carpetas de destino y los nombres definidos deben ser compatibles con el workspace.
6. **Ejecutar el pipeline de entrenamiento.** Se cargarán los datos y se registrará y evaluará una primera versión del modelo. El propio tracker crea o localiza el experimento y el modelo y los organiza en `Modelo/Experimentos` y `Modelo/Modelos`.
7. **Verificar el Model Registry.** Comprobar que existe una única versión con `lifecycle_status=champion`, que se encuentra en estado `READY` y que el run de entrenamiento ha finalizado.
8. **Ejecutar el pipeline de inferencia.** Verificar que se ha generado la tabla de resultados y que las columnas de trazabilidad coinciden con la versión seleccionada.

> **Precaución:** el despliegue de la Variable Library aplica una estrategia de eliminación y recreación. Cada sustitución genera un nuevo identificador, no conserva los value sets existentes y puede invalidar referencias externas. Se recomienda realizar esta operación fuera de las ventanas de ejecución de los pipelines consumidores y comprobar la configuración antes de sustituir la biblioteca.

## 8. Ejecución de los pipelines

Los notebooks de la carpeta `Pipelines/` funcionan como puntos de entrada independientes que coordinan secuencialmente los notebooks funcionales mediante `%run`. No son elementos nativos de Data Factory, aunque pueden integrarse posteriormente en una planificación u orquestación de Fabric.

### 8.1. Training Pipeline

[nb_training_pipeline.ipynb](Pipelines/nb_training_pipeline.ipynb)

```text
Data Modeling → Data Preprocessing → Model Training → Model Promotion
```

Genera una nueva versión del modelo, registra su artefacto y sus métricas de evaluación y determina si debe sustituir a la versión champion existente.

En sucesivas ejecuciones, la versión utilizada por inferencia solo cambia si se cumple el criterio de promoción. El run iniciado durante el entrenamiento se cierra durante la etapa de promoción. El mecanismo de cierre por nombre de experimento presupone que existe un único run en estado `RUNNING` en ese experimento.

### 8.2. Inference Pipeline

[nb_inference_pipeline.ipynb](Pipelines/nb_inference_pipeline.ipynb)

```text
Model Inference → Tabla Delta de resultados
```

Recupera el champion disponible en el registro, genera las predicciones y almacena los resultados con sus metadatos. No requiere volver a ejecutar el entrenamiento para producir nuevas predicciones.

La separación entre los dos pipelines permite establecer diferentes frecuencias de ejecución, adaptando el entrenamiento a la necesidad de actualizar el modelo y la inferencia a la disponibilidad de nuevos datos.

## 9. Adaptación a un caso de uso real

Para utilizar la plantilla en un nuevo proyecto, se recomienda:

1. Adaptar `Loader` y `Preprocessor` a las fuentes de datos y transformaciones requeridas por el problema.
2. Definir la variable objetivo, las variables predictoras, la estrategia de tratamiento de nulos y el contrato de entrada del modelo.
3. Sustituir o ampliar `ModelTrainer` con el algoritmo, la estrategia de validación, las métricas y el proceso de optimización adecuados.
4. Construir un pipeline de Spark ML que incluya las transformaciones aprendidas durante el entrenamiento y necesarias para la inferencia.
5. Adaptar los tags descriptivos, la documentación del modelo, los criterios de promoción y el formato de los resultados al nuevo caso de uso. Algunas denominaciones, tags y descripciones internas de las clases todavía reflejan el caso de uso a partir del que se originaron.
6. Revisar la configuración de `vl_variables`, las rutas del workspace y las dependencias del Environment.
7. Definir la planificación, las pruebas y los controles operativos necesarios para el nuevo proyecto.

La lógica de registro y gestión de versiones puede conservarse para modelos de clasificación binaria que mantengan el contrato de Spark ML utilizado. Para otros tipos de problemas o formatos de modelo será necesario adaptar, al menos, la evaluación, la métrica de promoción y la extracción de las predicciones.

## 10. Consideraciones y limitaciones

- **Ejemplo de datos y modelo:** el dataset es público y se utiliza con finalidad demostrativa. No se dispone de una estrategia completa de tratamiento de datos, optimización de hiperparámetros o validación de modelos. El conjunto de validación se genera, pero no se utiliza explícitamente para seleccionar hiperparámetros.
- **Reproducibilidad:** la separación train/validation/test se realiza mediante `randomSplit()`, cuyas proporciones son aproximadas. El notebook de promoción vuelve a generar el test; una semilla fija por sí sola no garantiza la misma partición si cambian los datos o su particionado. En un proyecto real se recomienda persistir o versionar un conjunto de evaluación estable, independiente del entrenamiento, y registrar su referencia.
- **Inferencia demostrativa:** el ejemplo utiliza hasta 100 registros del mismo dataset de origen mediante `.limit(100)`. No representa un conjunto independiente de evaluación ni garantiza un orden determinista de los registros.
- **Persistencia:** las tablas de ejemplo se escriben en modo de sobrescritura, con actualización del esquema. Para almacenar históricos de inferencia debe definirse una estrategia de escritura y trazabilidad acorde con el negocio.
- **Promoción:** el primer champion se selecciona sin un requisito mínimo absoluto de calidad. En un despliegue real conviene establecer criterios de aceptación adicionales y controlar las ejecuciones concurrentes.
- **Gestión de runs:** la implementación no garantiza el cierre del run ante cualquier error intermedio; se recomienda gestionar fallos, reintentos y estados terminales, así como propagar el run ID de forma explícita entre las etapas de entrenamiento y promoción.
- **Operación del modelo:** no se incluyen monitorización de datos o modelos en producción, detección de drift, alertas, reentrenamiento automático por degradación, rollback automático ni pruebas automatizadas.
- **Portabilidad de las exportaciones:** antes de publicar o reutilizar el repositorio, se recomienda limpiar los outputs y revisar los metadatos de los notebooks exportados, así como eliminar referencias a recursos del entorno de origen.
- **Evolución de Fabric y MLflow:** las capacidades de la plataforma, incluido el soporte de aliases y las versiones de las APIs, pueden evolucionar. Se recomienda reevaluar estas decisiones durante futuras actualizaciones.

Estas limitaciones responden al propósito de la plantilla: proporcionar una base práctica para el ciclo de vida de modelos con MLflow en Microsoft Fabric, sobre la que incorporar los requisitos técnicos y operativos de cada proyecto.
