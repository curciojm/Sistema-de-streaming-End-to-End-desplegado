# Sistema de streaming End-to-End: procesamiento de cotizaciones en tiempo real

## 1. Descripción del proyecto

Este proyecto implementa una arquitectura de procesamiento de datos en tiempo real (*streaming*) para recibir, procesar y almacenar cotizaciones financieras.

El sistema permite ingerir eventos mediante Amazon Kinesis Data Streams, procesarlos con Apache Flink utilizando ventanas basadas en tiempo de evento (*Event Time*) y almacenar los resultados agregados en un Lakehouse basado en Apache Iceberg.

En paralelo, un consumidor independiente persiste los eventos originales en PostgreSQL y construye una capa analítica con agregaciones OHLC (*Open, High, Low, Close*).

La infraestructura se ejecuta localmente mediante Docker Compose y LocalStack, lo que permite reproducir el flujo sin necesidad de una cuenta de AWS. También se incluyen módulos de Terraform para representar los recursos necesarios para una futura implementación en AWS.

## 2. Arquitectura

El sistema está compuesto por los siguientes componentes:

- **Productor Python:** genera cotizaciones simuladas y las publica en Kinesis.
- **Amazon Kinesis Data Streams:** recibe y distribuye los eventos.
- **Apache Flink:** consume los eventos, aplica marcas de agua (*Watermarks*) y calcula agregaciones OHLC en ventanas de un minuto.
- **Apache Iceberg:** almacena las agregaciones procesadas en formato Parquet.
- **Amazon Data Firehose:** entrega los eventos originales a la capa Bronze de S3.
- **Consumidor Python:** lee los eventos de Kinesis y los persiste en PostgreSQL.
- **PostgreSQL:** almacena los eventos originales y expone una vista materializada con agregaciones OHLC.
- **DuckDB:** permite consultar los archivos Parquet almacenados en el Lakehouse y contrastarlos con los resultados de PostgreSQL.
- **LocalStack:** proporciona localmente los servicios de AWS utilizados en el proyecto.

### Diagrama de arquitectura

```mermaid
flowchart TD
    P["Productor Python<br/>Cotizaciones simuladas"]

    subgraph AWS_LOCAL["Servicios AWS emulados mediante LocalStack"]
        K["Kinesis Data Streams"]
        F["Amazon Data Firehose"]
        S3B["S3 - Capa Bronze<br/>Eventos originales"]
        S3I["S3 - Lakehouse<br/>Archivos Parquet"]
        DDB["DynamoDB<br/>Metadatos del catálogo Iceberg"]
    end

    subgraph PROCESSING["Procesamiento"]
        FL["Apache Flink<br/>Event Time + Watermarks<br/>Ventanas de 1 minuto"]
        IC["Apache Iceberg<br/>Tabla stock_aggregates"]
    end

    subgraph ANALYTICS["Capa analítica"]
        C["Consumidor Python"]
        PG["PostgreSQL<br/>Eventos originales"]
        MV["Vista materializada<br/>OHLC por minuto"]
    end

    DU["DuckDB<br/>Consulta de archivos Parquet"]
    V["Validación de consistencia<br/>Iceberg vs PostgreSQL"]

    P --> K
    K --> FL
    K --> F
    K --> C
    F --> S3B
    FL --> IC
    IC --> S3I
    IC <--> DDB
    C --> PG
    PG --> MV
    S3I --> DU
    DU --> V
    MV --> V
```

El flujo principal tiene dos caminos de procesamiento independientes:

1. **Lakehouse:** Kinesis → Flink → Iceberg → archivos Parquet en S3.
2. **Capa analítica:** Kinesis → consumidor Python → PostgreSQL → vista materializada.

Firehose consume directamente desde Kinesis y entrega los eventos originales a S3, manteniendo una copia de los datos sin procesar en la capa Bronze.

## 3. Tecnologías utilizadas

| Componente | Tecnología |
|---|---|
| Lenguaje del productor y consumidor | Python |
| Infraestructura como código | Terraform |
| Emulación de servicios AWS | LocalStack |
| Ingesta de eventos | Amazon Kinesis Data Streams |
| Entrega de eventos originales | Amazon Data Firehose |
| Procesamiento en tiempo real | Apache Flink |
| Catálogo y formato de tablas | Apache Iceberg |
| Almacenamiento | Amazon S3 |
| Base de datos analítica | PostgreSQL |
| Consultas sobre Parquet | DuckDB |
| Orquestación local | Docker Compose |
| Construcción del proyecto Flink | Maven / Java |

## 4. Estructura del proyecto

```text
.
├── ingest-consumer/
│   ├── consumer.py
│   ├── database.py
│   ├── Dockerfile
│   ├── kinesis.py
│   └── requirements.txt
├── producer/
│   ├── producer.py
│   └── requirements.txt
├── flink-app/
│   ├── pom.xml
│   └── src/
├── sql/
│   ├── postgresql/
│   │   ├── 01_create_events.sql
│   │   ├── 02_create_materialized_views.sql
│   │   ├── 03_create_roles.sql
│   │   ├── 04_create_checkpoints.sql
│   │   └── 05_create_refresh_function.sql
│   └── validation/
│       ├── 01_event_counts.sql
│       ├── 02_recent_events.sql
│       ├── 03_ohlc_results.sql
│       ├── 04_ingestion_latency.sql
│       ├── 05_consumer_checkpoints.sql
│       └── 06_ohlc_invariants.sql
├── terraform/
│   ├── main.tf
│   ├── providers.tf
│   ├── variables.tf
│   ├── outputs.tf
│   ├── versions.tf
│   └── modules/
│       ├── ingest/
│       ├── storage/
│       ├── firehose/
│       ├── glue/
│       ├── managed-flink/
│       └── redshift/
├── evidence/
│   ├── 01_infrastructure/
│   ├── 02_ingestion/
│   ├── 03_processing/
│   ├── 04_lakehouse/
│   ├── 05_analytics/
│   └── 06_consistency/
├── compose.yml
└── README.md
```

## 5. Requisitos previos

Para ejecutar el proyecto localmente se necesita:

- Docker y Docker Compose.
- Terraform.
- Java 11.
- Maven.
- Python 3.
- Git.

No es necesario disponer de una cuenta de AWS. Los servicios de AWS utilizados en el entorno local se emulan mediante LocalStack.

## 6. Ejecución del proyecto

Los siguientes pasos describen el procedimiento de ejecución desde un clon limpio del repositorio.

### 6.1. Clonar el repositorio

```bash
git clone https://github.com/curciojm/Sistema-de-streaming-End-to-End-desplegado.git
cd Sistema-de-streaming-End-to-End-desplegado
```

### 6.2. Preparar la aplicación Flink

Antes de construir las imágenes Docker, es necesario compilar la aplicación Flink y preparar sus dependencias.

Desde la raíz del repositorio:

```bash
cd flink-app
mvn clean package
```

Copiar las dependencias de ejecución:

```bash
mvn dependency:copy-dependencies "-DincludeScope=runtime" "-DoutputDirectory=target/flink-lib"
```

La compilación genera el archivo JAR:

```text
flink-app/target/flink-app-1.0-SNAPSHOT.jar
```

Volver al directorio raíz:

```bash
cd ..
```

### 6.3. Iniciar LocalStack

Desde la raíz del repositorio:

```bash
docker compose up -d localstack
```

Esperar a que LocalStack esté disponible antes de continuar.

En PowerShell:

```powershell
Invoke-WebRequest http://localhost:4566/_localstack/health
```

En Linux o macOS:

```bash
curl http://localhost:4566/_localstack/health
```

Comprobar el estado del servicio:

```bash
docker compose ps
```

### 6.4. Crear la infraestructura local con Terraform

Desde la raíz del repositorio:

```bash
cd terraform
terraform init
terraform fmt -recursive
terraform validate
terraform plan
```

Revisar el plan y, si los recursos y cambios son los esperados, ejecutar:

```bash
terraform apply
```

La configuración local utiliza LocalStack como endpoint y crea los recursos necesarios para la ejecución:

- Kinesis Data Stream.
- Bucket S3.
- Configuración de almacenamiento y cifrado.
- Rol y política IAM para Firehose.
- Delivery Stream de Firehose.

Volver a la raíz:

```bash
cd ..
```

**Importante:** el directorio Terraform también contiene módulos de Glue, Managed Flink y Redshift que representan recursos de una posible implementación en AWS. La presencia de estos módulos no significa que esos servicios se hayan desplegado en AWS. La ejecución local utiliza los recursos configurados para LocalStack.

### 6.5. Iniciar los servicios Docker

Una vez que LocalStack está disponible, Terraform creó los recursos y la aplicación Flink está compilada, ejecutar desde la raíz:

```bash
docker compose up -d --build
```

Este comando construye las imágenes e inicia los servicios definidos en Docker Compose, incluyendo:

- LocalStack.
- Flink JobManager.
- Flink TaskManager.
- PostgreSQL.
- Consumidor Python.

Comprobar el estado:

```bash
docker compose ps
```

Consultar los registros:

```bash
docker compose logs --tail=100
```

La interfaz web de Flink está disponible en:

```text
http://localhost:8081
```

### 6.6. Ejecutar el trabajo Flink

Una vez iniciados JobManager y TaskManager:

1. Abrir la interfaz web de Flink en `http://localhost:8081`.
2. Acceder a la sección de envío de trabajos (*Submit New Job*).
3. Cargar el JAR generado en el paso 6.2.
4. Seleccionar la clase de entrada correspondiente a la aplicación.
5. Ejecutar el trabajo y comprobar su estado en la interfaz.

El trabajo consume eventos de Kinesis, calcula las agregaciones por ventana y las persiste en Iceberg.

### 6.7. Configurar y ejecutar el productor

Se recomienda utilizar un entorno virtual de Python.

Desde la raíz del repositorio:

```bash
python -m venv .venv
```

Activarlo en PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

En Linux o macOS:

```bash
source .venv/bin/activate
```

Instalar las dependencias:

```bash
pip install -r producer/requirements.txt
```

Verificar que la configuración del productor utilice el endpoint local de LocalStack, la región y el nombre del stream definidos en la configuración del proyecto.

Ejecutar:

```bash
python producer/producer.py
```

El productor genera eventos de cotizaciones y los publica en Kinesis Data Streams.

Cada evento contiene:

- Símbolo financiero.
- Precio.
- Marca temporal en UTC.

La clave de partición utilizada es el símbolo financiero.

## 7. Procesamiento con Apache Flink

La aplicación Flink consume los eventos de Kinesis y realiza las siguientes operaciones:

1. Deserialización de los eventos.
2. Asignación de marcas temporales a partir del campo `timestamp`.
3. Generación de Watermarks con una tolerancia de 10 segundos para eventos fuera de orden.
4. Agrupación por símbolo financiero.
5. Aplicación de ventanas temporales de un minuto basadas en Event Time.
6. Cálculo de las métricas OHLC y la cantidad de eventos.
7. Escritura de los resultados en una tabla Apache Iceberg.

La tabla de destino es:

`market_data.stock_aggregates`

Las columnas principales son:

- `symbol`
- `window_start`
- `window_end`
- `open`
- `high`
- `low`
- `close`
- `count`

El procesamiento utiliza checkpoints configurados cada 60 segundos.

## 8. Almacenamiento y capa analítica

### 8.1. Lakehouse

Los resultados generados por Flink se almacenan en una tabla Iceberg sobre S3, utilizando archivos Parquet.

En el entorno local se utiliza un catálogo basado en DynamoDB como alternativa al catálogo Glue de AWS.

### 8.2. Capa analítica PostgreSQL

En paralelo, el consumidor Python obtiene los eventos de Kinesis y los almacena en PostgreSQL.

La persistencia utiliza una clave compuesta por el identificador del shard y el número de secuencia para evitar duplicaciones durante la relectura de eventos.

La base de datos contiene:

- Una tabla de eventos originales.
- Una tabla de checkpoints del consumidor.
- Una vista materializada con agregaciones OHLC por símbolo y minuto.
- Una función para actualizar la vista materializada.

## 9. Validación de resultados

El proyecto incluye consultas SQL para validar la ingesta, los resultados analíticos y la consistencia de los datos.

Los scripts de la carpeta `sql/validation/` permiten comprobar:

| Script | Validación |
|---|---|
| `01_event_counts.sql` | Cantidad de eventos almacenados |
| `02_recent_events.sql` | Eventos recientes |
| `03_ohlc_results.sql` | Resultados OHLC |
| `04_ingestion_latency.sql` | Latencia de ingesta |
| `05_consumer_checkpoints.sql` | Checkpoints del consumidor |
| `06_ohlc_invariants.sql` | Invariantes de las agregaciones OHLC |

### Consistencia entre Iceberg y PostgreSQL

Se realizó una comparación de los resultados generados por Flink e Iceberg contra las agregaciones calculadas en PostgreSQL.

La validación comparó cinco símbolos financieros en dos ventanas temporales, obteniendo diez registros coincidentes.

Los valores de apertura, máximo, mínimo, cierre y cantidad de eventos coincidieron entre ambas capas.

Esto demuestra la consistencia semántica y numérica de los resultados para las ventanas evaluadas.

## 10. Evidencia de ejecución End-to-End

Las siguientes capturas documentan el funcionamiento de los componentes principales y permiten seguir el recorrido de los eventos desde su generación hasta su almacenamiento y validación.

### Infraestructura

![Validación de Terraform](evidence/01_infrastructure/terraform_validate.png)

### Ingesta y entrega

![Kinesis Data Streams](evidence/02_ingestion/01_kinesis_stream_active.png)

![Firehose](evidence/02_ingestion/02_firehose_stream_active.png)

![Latencia de ingesta](evidence/02_ingestion/03_ingestion_latency.png)

### Procesamiento en tiempo real

![Ejecución del trabajo Flink](evidence/03_processing/01_flink_job_running.png)

![Checkpoints de Flink](evidence/03_processing/02_flink_checkpoints.png)

### Lakehouse

![Snapshot de Iceberg](evidence/04_lakehouse/01_iceberg.png)

![Resultados consultados con DuckDB](evidence/04_lakehouse/02_iceberg_duckdb.png)

### Capa analítica

![Resultados OHLC en PostgreSQL](evidence/05_analytics/01_ohlc_results.png)

![Validación de invariantes](evidence/05_analytics/02_invariants.png)

### Consistencia entre capas

![Resultados de Iceberg, registros 1 a 8](evidence/06_consistency/10_semantic_iceberg_1-8.png)

![Resultados de Iceberg, registros 9 y 10](evidence/06_consistency/10_semantic_iceberg_9-10.png)

![Resultados de PostgreSQL, 10 registros](evidence/06_consistency/10_semantic_postgresql_10.png)

## 11. Observabilidad

Se incorporaron mecanismos de observabilidad para evaluar el comportamiento del sistema:

- Latencia entre la generación y la llegada de eventos a Kinesis.
- Latencia entre la llegada a Kinesis y la persistencia en PostgreSQL.
- Cantidad de eventos procesados por el consumidor.
- Checkpoints completados en Flink.
- Estado de ejecución del trabajo Flink.
- Actualización de los resultados analíticos.

La latencia de ingesta se calcula utilizando la marca temporal de llegada del evento a Kinesis y la marca temporal de persistencia en PostgreSQL.

## 12. Seguridad

La infraestructura contempla roles y permisos diferenciados para los componentes que interactúan con los datos.

En PostgreSQL se definieron roles separados para:

- El consumidor, con permisos de escritura y actualización de checkpoints.
- El analista, con permisos de lectura sobre los eventos y las agregaciones.

En Terraform se incluyen recursos IAM para representar los permisos requeridos por los componentes de AWS.

Las credenciales utilizadas en el entorno local son de prueba y no deben utilizarse en una implementación productiva.

## 13. Migración a AWS

La arquitectura local permite reproducir el flujo de procesamiento sin depender de servicios cloud reales.

Para una implementación en AWS, los principales cambios serían:

| Entorno local | Entorno AWS |
|---|---|
| LocalStack | Servicios AWS reales |
| S3 emulado | Amazon S3 |
| Kinesis local | Amazon Kinesis Data Streams |
| DynamoDB local para el catálogo Iceberg | AWS Glue Data Catalog |
| Flink local | Amazon Managed Service for Apache Flink |
| PostgreSQL local | PostgreSQL administrado o Amazon Redshift, según el diseño analítico |
| Credenciales de prueba | IAM Roles y políticas específicas |

Los módulos Terraform de Glue, Managed Flink y Redshift definen parte de esta infraestructura de destino. La implementación real requiere completar parámetros propios del entorno AWS, como el bucket del artefacto JAR, la red, las subredes y los grupos de seguridad.

## 14. Limitaciones y mejoras futuras

Entre las posibles mejoras para una implementación productiva se encuentran:

- Configurar almacenamiento persistente de checkpoints y recuperación de estado de Flink.
- Incorporar mecanismos de reconexión y manejo de errores transitorios en el consumidor.
- Mejorar la gestión de shards y la detección de nuevos shards.
- Incorporar métricas y alarmas centralizadas para monitorear backpressure, retrasos y errores.
- Desplegar los componentes administrados en AWS y validar su comportamiento bajo carga.
- Implementar políticas IAM específicas para cada recurso y evitar permisos excesivos.
- Evaluar estrategias de escalabilidad y particionamiento según el volumen de eventos.

## 15. Conclusión

El proyecto implementa un flujo de datos en tiempo real de extremo a extremo, desde la generación de eventos hasta su procesamiento, almacenamiento y validación analítica.

La arquitectura combina Kinesis, Apache Flink, Apache Iceberg, S3 y PostgreSQL, con una implementación local reproducible mediante Docker Compose y LocalStack.

La comparación entre los resultados de Iceberg y PostgreSQL permitió verificar la consistencia de las agregaciones OHLC para las ventanas evaluadas.

Finalmente, la infraestructura definida mediante Terraform permite representar una posible evolución del entorno local hacia una arquitectura desplegada en AWS.
