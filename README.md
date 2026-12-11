# Data Engineering — Real-Time Lakehouse (Proyecto Final)

Procesamiento de eventos en tiempo real con infraestructura como código, tres ramas de persistencia y conciliación verificable. Implementación local reproducible con Docker Compose y LocalStack, y definición declarativa para una migración a servicios administrados de AWS.

> **Cómo está organizada la documentación.** Este README presenta la implementación vigente: qué hace el sistema, por qué se diseñó así, cómo reproducirlo desde un clon limpio y qué se validó. El recorrido completo del desarrollo se conserva en dos documentos históricos:
>
> - [Historial del Capstone](docs/HISTORIAL_CAPSTONE.md): laboratorios sucesivos, incidencias, decisiones técnicas, correcciones y resultados intermedios del proyecto final.
> - [Documentación de las pre-entregas](README_PREENTREGAS.md): arquitecturas, procedimientos y evidencias de las seis etapas previas, sobre las que se construyó este proyecto.
>
> Los comandos de esos documentos registran lo ejecutado en cada etapa; para operar el sistema actual se usa la [guía de reproducción](#9-guía-de-reproducción-desde-un-clon-limpio) de este README.

## Índice

1. [Presentación y objetivo del proyecto](#1-presentación-y-objetivo-del-proyecto)
2. [Alcance y resultados principales](#2-alcance-y-resultados-principales)
3. [Arquitectura local](#3-arquitectura-local)
4. [Tecnologías y responsabilidades](#4-tecnologías-y-responsabilidades)
5. [Arquitectura propuesta en AWS](#5-arquitectura-propuesta-en-aws)
6. [Estructura del repositorio](#6-estructura-del-repositorio)
7. [Requisitos previos](#7-requisitos-previos)
8. [Configuración del entorno](#8-configuración-del-entorno)
9. [Guía de reproducción desde un clon limpio](#9-guía-de-reproducción-desde-un-clon-limpio)
10. [Procesamiento y contrato de eventos](#10-procesamiento-y-contrato-de-eventos)
11. [Consistencia, deduplicación y conciliación](#11-consistencia-deduplicación-y-conciliación)
12. [Observabilidad y recuperación](#12-observabilidad-y-recuperación)
13. [Seguridad y control de costos](#13-seguridad-y-control-de-costos)
14. [Evidencias y resultados (gen5b y gen6)](#14-evidencias-y-resultados-gen5b-y-gen6)
15. [Validación declarativa de AWS](#15-validación-declarativa-de-aws)
16. [Apagado seguro y limitaciones](#16-apagado-seguro-y-limitaciones)
17. [Documentación complementaria](#17-documentación-complementaria)

---

## 1. Presentación y objetivo del proyecto

El objetivo de este proyecto es implementar un sistema de procesamiento de datos en tiempo real, integrando infraestructura como código, procesamiento de eventos, almacenamiento analítico y controles de calidad de datos.

A lo largo de las seis preentregas fui incorporando distintos componentes de Data Engineering, desde la creación de infraestructura con Terraform hasta el procesamiento distribuido y la persistencia en un Lakehouse.

En este proyecto final consolidé esos conocimientos en una arquitectura integrada, buscando no solamente que los datos lleguen a su destino, sino también que el sistema permita verificar su consistencia, recuperarse ante fallos y reproducir su funcionamiento desde un entorno nuevo.

La implementación se ejecuta localmente mediante Docker Compose, LocalStack, Apache Flink, PostgreSQL, Apache Iceberg y DuckDB. También incluye las definiciones de infraestructura necesarias para una futura migración hacia servicios administrados de AWS, validadas mediante Terraform sin desplegar recursos reales durante el Capstone.

El proyecto contempla tres recorridos independientes de los eventos:

- Una rama de almacenamiento de datos crudos mediante Firehose y S3 Bronze.
- Una rama de procesamiento histórico mediante Flink y Apache Iceberg.
- Una rama de consulta analítica de datos recientes mediante PostgreSQL y vistas materializadas.

DuckDB permite consultar y conciliar los resultados de las dos ramas analíticas, verificando la integridad de los datos procesados dentro del alcance de las pruebas realizadas.

Cada componente se documenta con el mismo criterio: qué se implementó, por qué se eligió esa solución, cómo funciona, qué se validó y qué limitaciones conserva.

## 2. Alcance y resultados principales

**Qué incluye.**

- Infraestructura local con Terraform (módulos y backend remoto S3 en LocalStack): red, IAM, S3, Kinesis con dos shards y Firehose, desplegada desde cero con `tflocal apply` sobre un plan auditado.
- Job Java de Apache Flink con contrato de eventos, watermarks por shard, deduplicación, ventanas de event time y cuarentena de tardíos e inválidos en Iceberg.
- Consumidor continuo e idempotente hacia PostgreSQL, refresco periódico y auditado de una vista materializada, y roles de mínimo privilegio.
- Conciliación en DuckDB entre PostgreSQL e Iceberg, contrastada con resultados esperados calculados de forma independiente.
- Definición Terraform de la arquitectura AWS (Managed Service for Apache Flink, Glue Data Catalog, Redshift Serverless con Streaming Ingestion), validada estáticamente.

**Qué no incluye.** Ningún despliegue en AWS real: la variante AWS se comprobó con `terraform validate`, sin `plan`, `apply` ni credenciales. Las métricas de latencia y rendimiento provienen del emulador y no se extrapolan a AWS.

**Resultados principales** (corrida definitiva gen5b, desde un clon limpio; detalle en la [sección 14](#14-evidencias-y-resultados-gen5b-y-gen6)):

- 91 registros publicados por fases en Kinesis y 91/91 recibidos en Bronze, comparados por contenido y multiplicidad.
- 77 transacciones válidas únicas en PostgreSQL y 7 rechazadas con su motivo; en Iceberg, 70 transacciones agregadas en 11 filas de `transaction_metrics`, 5 tardías en `late_events` y 7 inválidas en `invalid_events`.
- 12 grupos de conciliación (ventana × tipo) en estado `OK`, con diferencia 0 en conteos e importes.
- Recuperación automática y manual de Flink desde checkpoint, y replay idempotente del consumidor sin filas nuevas.

**Estado técnico vigente.** Única tabla de estado del proyecto; los estados intermedios de cada etapa están en el [historial](docs/HISTORIAL_CAPSTONE.md).

| Componente | Estado | Alcance de la validación |
|---|---|---|
| Infraestructura local (Terraform, LocalStack) | ✅ Validado | Bootstrap 4/4 y modular 25/25 con `tflocal apply` literal del plan auditado; idempotencia 0 cambios (gen5b y gen6) |
| Rama cruda (Firehose → Bronze) | ✅ Validado | 91/91 en gen5b; 10/10 en gen6 con `scripts/verify_bronze.py` |
| Rama histórica (Flink → Iceberg) | ✅ Validado | Contrato, deduplicación, ventanas, tardíos e inválidos con eventos reales; checkpoints sin fallos |
| Rama analítica (consumidor → PostgreSQL → vista) | ✅ Validado | Ingesta, rechazados, refresco posterior a nuevas filas, roles efectivos |
| Conciliación DuckDB | ✅ Validado | 12 grupos OK; casos negativos `MISMATCH` sobre datos reales; `SPLIT` cubierto por pruebas |
| Recuperación y replay | ✅ Validado | Flink: falla del TaskManager y restauración manual; consumidor: replay de ambos shards |
| Observabilidad | ✅ Validado | Lag de ingesta por evento, atraso por shard, checkpoints y frescura de la vista |
| Reproducibilidad desde clon limpio | ✅ Validado | gen5b (corrida definitiva) y gen6 (procedimiento versionado con un lote de humo de 10 registros); alcance en la sección 14.1 |
| Arquitectura AWS | ✅ Validación estática | `terraform fmt`, `init -backend=false` y `validate`; sin plan ni apply |
| DAAT | ✅ Redactado | Se entrega como PDF separado del repositorio (`Gabriela_Baruzzo_Capstone_RealTime.pdf`). |
| Auditoría de secretos | ✅ Realizada | Auditoría del árbol vigente y del historial sin hallazgos de credenciales reales. |

## 3. Arquitectura local

```mermaid
flowchart LR
    P["Productor<br/>capstone_producer.py"] --> K["Kinesis (LocalStack)<br/>2 shards, retención 24 h"]

    subgraph RC ["Rama cruda"]
        FH["Firehose"] --> B["S3 lakehouse<br/>bronze/ingesta/"]
    end

    subgraph RH ["Rama histórica"]
        FL["Flink 1.20<br/>contrato, deduplicación,<br/>ventanas de event time"] --> TM["Iceberg<br/>transaction_metrics"]
        FL --> LE["Iceberg<br/>late_events"]
        FL --> IE["Iceberg<br/>invalid_events"]
        FL -.->|catálogo JDBC| CAT["PostgreSQL<br/>iceberg_tables"]
    end

    subgraph RA ["Rama analítica"]
        C["ingest-consumer"] --> KE["kinesis_events<br/>kinesis_rejected_events"]
        KE --> MV["mv_transactions"]
        R["mv-refresh"] -.->|REFRESH CONCURRENTLY| MV
    end

    K --> FH
    K --> FL
    K --> C
    TM --> D["DuckDB<br/>reconcile_batch.py"]
    LE --> D
    MV --> D
```

**Qué es.** Un mismo stream de Kinesis alimenta tres lectores independientes. Cada uno mantiene su propia posición por shard, de modo que el atraso o la falla de una rama no detiene a las otras.

Esa independencia es de **posiciones de consumo**, no de recursos: las tres ramas leen sin Enhanced Fan-Out y comparten la capacidad de lectura de cada shard. Una rama que lee con mucha frecuencia puede provocar limitaciones de cupo en las demás (sección 12.1).

**Por qué tres ramas.**

- **Bronze** conserva el payload original sin transformar: es la referencia para auditar lo que efectivamente se publicó.
- **Flink + Iceberg** produce métricas por ventana de event time, con semántica temporal explícita, estado recuperable y tablas versionadas por snapshots.
- **PostgreSQL** ofrece consulta inmediata de eventos individuales y de una vista agregada; es el equivalente local de Redshift Streaming Ingestion.

**Cómo se relacionan.** DuckDB lee en la misma sesión la vista de PostgreSQL y las tablas Iceberg, y comprueba que ambas ramas representen las mismas transacciones, distinguiendo tardíos y rechazados.

**Servicios Docker Compose** (`docker-compose.yml`):

| Servicio | Imagen | Función |
|---|---|---|
| `localstack` | `localstack/localstack` fijada por digest | Emulación de S3, Kinesis, Firehose, IAM, STS, red; `PERSISTENCE=0` |
| `postgres` | `postgres:16-alpine` fijada por digest (16.16) | Base `lakehouse`: esquema `analytics`, catálogo JDBC de Iceberg, roles |
| `checkpoint-init` | `flink:1.20.5-scala_2.12-java11` | Prepara permisos del volumen de checkpoints y termina |
| `jobmanager`, `taskmanager` | `data-engineering-capstone-flink:1.20.5-pg42.7.8` (`docker/flink/Dockerfile`) | Clúster de sesión Flink con el driver JDBC en `/opt/flink/lib` |
| `ingest-consumer`, `mv-refresh` (perfil `pipeline`) | `data-engineering-capstone-pipeline:py3.13.7-r1` (`docker/pipeline/Dockerfile`) | Consumidor continuo y refresco periódico de la vista |

Los puertos publicados (LocalStack, PostgreSQL, Flink UI) y el nombre del proyecto Compose se definen por laboratorio, siempre sobre `127.0.0.1`. Dentro de la red de Compose los servicios usan `http://localstack:4566` y `postgres:5432`.

## 4. Tecnologías y responsabilidades

| Tecnología | Versión verificada | Responsabilidad |
|---|---|---|
| Terraform / tflocal | 1.16.5 / 0.27.0 (proveedor AWS 6.68.0) | Infraestructura como código; `tflocal` aplica contra LocalStack |
| Docker Desktop / Compose v2 | 29.9.3 / 5.7.0 | Orquestación de los servicios locales |
| LocalStack | Imagen fijada por digest | Emulación de servicios AWS |
| Amazon Kinesis Data Streams (emulado) | — | Distribución de eventos, 2 shards |
| Amazon Data Firehose (emulado) | — | Persistencia de datos crudos en Bronze |
| Apache Flink | 1.20.5, Java 11.0.33, Maven 3.9.16 | Procesamiento streaming con event time |
| Conector Kinesis para Flink | 5.1.0-1.20 | Fuente `KinesisStreamsSource` con watermarks por shard |
| Apache Iceberg | 1.10.1 | Tablas históricas versionadas sobre S3 |
| PostgreSQL | 16.16 | Rama analítica y catálogo JDBC de Iceberg |
| Python | 3.13.7 (boto3, psycopg 3) | Productor, consumidor, refresco y herramientas de verificación |
| DuckDB | 2.0.1 | Consulta integrada y conciliación |

Las versiones son las registradas en las corridas de diciembre de 2026; las dependencias Python están fijadas en `requirements.txt`, `app/requirements.txt` y `requirements-dev.txt`, y las de Java en `flink-app/pom.xml`.

## 5. Arquitectura propuesta en AWS

**Qué.** La misma lógica de negocio, desplegada sobre servicios administrados. Terraform define los recursos en `terraform/environments/dev` y los módulos de `terraform/modules/`.

| Componente local | Equivalente en AWS | Cambios principales |
|---|---|---|
| Kinesis en LocalStack | Kinesis Data Streams (2 shards) | Sin endpoints; credenciales del rol de cada servicio |
| Firehose en LocalStack | Amazon Data Firehose | Prefijo Bronze con fecha estilo Hive (`firehose_hive_date_prefix`) |
| S3 en LocalStack | Amazon S3 versionado | Bucket por cuenta, cifrado y bloqueo público |
| Flink en contenedores | Managed Service for Apache Flink (`FLINK-1_20`) | Mismo JAR; configuración por propiedades de runtime |
| Catálogo JDBC de Iceberg | AWS Glue Data Catalog | `GlueCatalog` y `S3FileIO`; sin driver JDBC |
| Consumidor Python + PostgreSQL | Redshift Serverless con Streaming Ingestion | Vista materializada sobre el stream con refresco automático |

**Un solo job, dos modos.** `RuntimeConfig.java` selecciona el modo sin cambiar la lógica de negocio (contrato, deduplicación, ventanas, métricas y cuarentena):

| | LOCAL | AWS |
|---|---|---|
| Activación | Argumento: ARN del stream | Sin argumentos; `LakehouseConfig.runtime.mode = aws` |
| Configuración | Variables de entorno de Compose | `KinesisAnalyticsRuntime.getApplicationProperties()`: grupos `LakehouseConfig`, `InputStream0` y `JobSettings` |
| Catálogo y almacenamiento | JDBC en PostgreSQL; S3 de LocalStack con credenciales ficticias | Glue; Amazon S3 con el rol de ejecución, región parametrizada |
| Paralelismo y checkpoints | Por código (`FLINK_*`) | Por el servicio (`parallelism_configuration`, checkpoints de 60 s) |
| Rechazos | Endpoint externo, catálogo distinto de `jdbc`, entorno incompleto | Señales del laboratorio (endpoints, `localhost`, credenciales o JDBC, cuenta de LocalStack), región inconsistente, catálogo distinto de `glue` |

El artefacto es el mismo uber JAR de Maven, con la biblioteca `aws-kinesisanalytics-runtime` 1.2.0. Su publicación en S3 como `artifacts/flink/lakehouse-capstone.jar` está **declarada** en `terraform/environments/dev/flink_artifact.tf` (`aws_s3_object`), pero no se ejecutó durante el Capstone: requiere un `apply` en AWS, fuera del alcance del proyecto. Glue declara `transaction_metrics`; `late_events` e `invalid_events` las crea el job (`glue:CreateTable` acotado y escritura S3 en `lakehouse/*`).

Redshift Serverless usa dos subredes privadas en dos zonas de disponibilidad con Enhanced VPC Routing deshabilitado, que es lo que exige la [documentación de AWS](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-usage-considerations.html) sin EVR.

**Backend Terraform.** El entorno AWS usa configuración parcial: la plantilla `terraform/environments/dev/backend.dev.hcl.example` se copia como `backend.dev.hcl` (no versionado) con el bucket y la región del bootstrap, sin identificadores de cuenta en el código. Conserva el bloqueo histórico con DynamoDB (deprecado); el entorno local usa bloqueo nativo de S3 (`use_lockfile`). El Capstone **no** inicializa ese backend ni opera contra AWS: la validación se describe en la [sección 15](#15-validación-declarativa-de-aws) y el plan de migración se desarrolla en el DAAT.

## 6. Estructura del repositorio

| Ruta | Contenido |
|---|---|
| `docker-compose.yml` | Servicios locales y perfil `pipeline` |
| `.env.example` | Plantilla de configuración sin secretos |
| `terraform/bootstrap/` | Bucket del backend remoto (`local/` para LocalStack, `backend/` para AWS) |
| `terraform/environments/local/`, `terraform/environments/dev/` | Composición del laboratorio y de AWS |
| `terraform/modules/` | Módulos `network`, `identity`, `storage`, `kinesis`, `flink`, `lakehouse`, `redshift` |
| `flink-app/` | Job Java (`LakehouseJob`, `RuntimeConfig`, `EventContract`, `JobSettings`, `Quarantine`) y pruebas JUnit |
| `ingest-consumer/consumer_kinesis_postgres.py` | Consumidor continuo Kinesis → PostgreSQL |
| `producer/capstone_producer.py` | Productor del Capstone (solo LocalStack, lotes con huella) |
| `producer/producer_flink.py` | Generador y validador históricos; su publicación está deshabilitada |
| `common/event_contract.py` | Contrato de eventos en Python, equivalente a `EventContract.java` |
| `app/reconcile_batch.py` | Conciliación DuckDB entre PostgreSQL e Iceberg |
| `scripts/` | Sesión, bootstrap, despliegue y submit (PowerShell); refresco de la vista, esperados independientes, publicación de manifiestos, verificación de Bronze y replay (Python) |
| `sql/preentrega06.sql`, `sql/migrations/` | Esquema `analytics`, roles, vista materializada y migraciones del Capstone |
| `sql/iceberg/` | DDL de referencia de las tablas Iceberg |
| `sql/validation/` | Consultas de validación (`reconcile_batch.sql` es la vigente) |
| `docker/` | Imágenes de Flink y del perfil `pipeline` |
| `tests/` | Pruebas Python, fixture compartida del contrato y pruebas de los scripts PowerShell |
| `evidencias/proyecto-final/` | Capturas obligatorias 06a–06d y JSON de la conciliación capturada |
| `evidencias/preentrega-0*/` | Evidencias de las pre-entregas |
| `legacy/` | Implementaciones históricas (PyFlink, Kafka/Spark en Kubernetes, productores y consultas con puertos fijos) |
| `docs/HISTORIAL_CAPSTONE.md` | Desarrollo cronológico del Capstone |

**Componentes históricos.** `legacy/` conserva el código de las pre-entregas con fines de trazabilidad; no forma parte del pipeline vigente. Las consultas `legacy/app/query_iceberg.py` y `legacy/app/query_integrated.py`, el productor `legacy/producer/producer_local_test.py` y `legacy/tools/producer_lakehouse_fixed_shard.py` tenían el endpoint 4566 o puertos fijos; sus reemplazos son `app/reconcile_batch.py` y `producer/capstone_producer.py` (`--partition-key fixed` para concentrar un lote en un shard). `producer/producer_flink.py` publicaba en la Pre-entrega 04 en un stream de AWS real; hoy conserva solo `generate_event` y `validate_event` (usados por `scripts/verify_failure_recovery.py` y por sus pruebas) y su ejecución directa termina antes de crear un cliente AWS.

## 7. Requisitos previos

| Herramienta | Versión | Notas |
|---|---|---|
| Windows con PowerShell 5.1 | — | Los scripts se probaron con Windows PowerShell 5.1 |
| Docker Desktop | Compose v2 | Daemon en ejecución |
| Python | 3.13 (lanzador `py`) | Entorno virtual propio del clon |
| Java / Maven | 11 / 3.9 | Compilación del job |
| Terraform | 1.16.x | `tflocal` se instala con `requirements-dev.txt` |
| Git | — | Clon del repositorio |
| Token de LocalStack | Personal | Cada evaluador lo obtiene en su cuenta de LocalStack; no se versiona, no se imprime y no se incluye en evidencias |

**Reglas de operación en PowerShell 5.1.**

- No redirigir stderr de los scripts ni de las herramientas (`2>&1`, `*>`): PowerShell 5.1 convierte en error terminante el banner de `tflocal` y el progreso de Docker.
- Si se necesita capturar la salida de Compose, envolver toda la invocación en `cmd /c "docker compose ... 2>&1"`.
- `Initialize-CapstoneSession.ps1` configura **solo la sesión actual**: invocarlo con punto (`. .\scripts\...`) y ejecutar el resto de los pasos en la misma ventana.
- No mostrar el `.env` ni ejecutar `docker compose config` sin `--quiet`: imprimiría secretos interpolados.

## 8. Configuración del entorno

### 8.1 Laboratorio, proyecto y puertos

Cada laboratorio es un proyecto Docker Compose independiente (nombre, volúmenes, red y puertos propios) con un directorio privado de ejecución en `%LOCALAPPDATA%\DataEngineering\capstone-runs\<proyecto>`, fuera del repositorio, donde los scripts guardan estados y planes Terraform, configuración de backend y registros de submit.

LocalStack se ejecuta con `PERSISTENCE=0`. Por eso un laboratorio no se reinicia para seguir trabajando: cada ejecución usa un **nombre de proyecto nuevo** y puertos libres, sin reutilizar estados, catálogos JDBC ni checkpoints de ejecuciones anteriores. `Start-CapstoneBootstrap.ps1` rechaza un proyecto que ya tenga directorio de ejecución.

### 8.2 Archivo `.env`

Copiar `.env.example` a `.env` (está en `.gitignore`) y completar:

| Variable | Valor |
|---|---|
| `LOCALSTACK_AUTH_TOKEN` | Token personal de LocalStack |
| `POSTGRES_ADMIN_PASSWORD`, `CATALOG_DB_PASSWORD`, `INGESTION_DB_PASSWORD`, `MV_REFRESH_DB_PASSWORD`, `DUCKDB_DB_PASSWORD` | Contraseñas nuevas y distintas (las plantillas usan `REEMPLAZAR…` y, en `DUCKDB_DB_PASSWORD`, `CHANGE_ME`) |
| `INGESTION_DB_PORT`, `DUCKDB_DB_PORT` | Puerto PostgreSQL publicado del laboratorio |
| `KINESIS_ENDPOINT_URL` | `http://127.0.0.1:<puerto LocalStack>` |

El resto de las variables tiene valores por defecto coherentes con la infraestructura local: base `lakehouse`, stream `data-engineering-local-stream`, warehouse `s3://lakehouse/warehouse`, catálogo `jdbc_catalog`, base Iceberg `lakehouse_db`, roles de aplicación y paralelismo 1. Las variables `FLINK_*` comentadas permiten ajustar ventanas, watermark, idleness, TTL y checkpoints (ver la [sección 10](#10-procesamiento-y-contrato-de-eventos)).

Los puertos publicados (`LOCALSTACK_PORT`, `POSTGRES_HOST_PORT`, `FLINK_UI_PORT`) y `COMPOSE_PROJECT_NAME` no se escriben en `.env`: los fija `Initialize-CapstoneSession.ps1` en la sesión.

### 8.3 Sesión del laboratorio

`scripts/Initialize-CapstoneSession.ps1` configura solo variables de la sesión: credenciales ficticias `test`, región `us-east-1`, endpoints `http://127.0.0.1:<puerto>`, nombre del proyecto Compose y puertos. Deshabilita la metadata EC2, FIPS y dualstack, y retira perfiles y endpoints AWS heredados. No inicia servicios ni ejecuta Terraform.

### 8.4 Nombres configurables y constantes

| Tipo | Ejemplos | Dónde se define |
|---|---|---|
| Por laboratorio | Proyecto Compose, puertos de LocalStack, PostgreSQL y Flink UI, endpoints de loopback | Parámetros de los scripts y sesión |
| Recursos locales con valor por defecto | Bucket `lakehouse`, stream `data-engineering-local-stream`, Firehose, catálogo `jdbc_catalog`, base `lakehouse_db`, roles | Variables de `terraform/environments/local`, `.env`, argumentos de los scripts Python |
| Constantes del contrato y del modelo | Seis campos del evento, tipos `PURCHASE`/`REFUND`, moneda `ARS`, UTC, tablas `transaction_metrics`, `late_events`, `invalid_events` | Contrato común y `JobSettings` |
| Protección local | Cuenta STS `000000000000` | Guardas que impiden operar fuera de LocalStack |

**Alcance de los valores fijos de la verificación.** `Deploy-CapstoneInfrastructure.ps1` verifica por API el inventario local esperado (bucket `lakehouse`, stream de 2 shards y 24 h, Firehose con prefijo `bronze/ingesta/`). `app/reconcile_batch.py` lee Iceberg con alcance `s3://lakehouse/` y busca la metadata en el catálogo `jdbc_catalog`, base `lakehouse_db`. Son los valores por defecto de `.env.example` y de Terraform local: si se cambian `FLINK_WAREHOUSE_URI`, `FLINK_CATALOG_NAME` o `FLINK_ICEBERG_DATABASE`, la conciliación no los sigue. Los puertos y endpoints sí son parámetros.

## 9. Guía de reproducción desde un clon limpio

Esta guía no requiere manifiestos, estados ni artefactos de ejecuciones anteriores: todo se genera en el equipo del evaluador.

**Alcance de lo comprobado.** Conviene distinguir qué partes de esta receta se ejecutaron y cómo:

- **Procedimiento versionado (gen6).** Los scripts y herramientas que usa la guía (sesión, bootstrap, `-ApplyTool tflocal`, Submit, perfil `pipeline`, publicación por fases, `verify_bronze.py`, conciliación y apagado) se ejecutaron de punta a punta en la prueba complementaria gen6, con un **lote de humo de 10 registros** (sección 14.3).
- **Lote de ejemplo (`lote-01`, 60 registros).** Es el primer lote de la corrida definitiva gen5b. Su generación y el cálculo independiente de esperados se volvieron a ejecutar **sin red** con los comandos de la sección 9.7 (misma huella y mismos esperados).
- **Comandos auxiliares de esta guía.** Las variables de sesión, las comprobaciones de código de salida, la selección del JobID, `Show-CapstoneWatermark`, la consulta 06c mediante `docker compose exec` y la carpeta del replay se revisaron estáticamente contra el código, pero **no** se ejecutaron literalmente en una nueva corrida integral.

Por eso los resultados esperados de cada paso se apoyan en lo observado en gen5b y gen6, y la verificación de cada paso es la que decide si se continúa.

Convenciones: los valores marcados con `# EJEMPLO` deben adaptarse; los marcados con `# COMPLETAR` se toman de la salida de un paso anterior. Todos los comandos se ejecutan en **la misma ventana** de PowerShell 5.1, desde la raíz del clon.

**Códigos de salida en PowerShell 5.1.** Un comando que falla no detiene por sí solo los siguientes: si se pegan varias líneas, la consola ejecuta las demás aunque una haya terminado con error. Por eso:

- Después de un **comando nativo** (`python`, `mvn`, `docker`, `git`) se comprueba `$LASTEXITCODE`, con la función `Assert-LastExit` definida en la sección 9.1.
- Después de un **script PowerShell** del proyecto se comprueba `$?` inmediatamente (`if (-not $?) { ... }`). Los scripts terminan con `throw` o `exit 1` ante un bloqueo, lo que deja `$?` en `False`; en cambio, `$LASTEXITCODE` puede conservar el valor de un comando nativo anterior y no sirve para este control.
- Los comandos que despliegan, envían el job o publican eventos están en bloques propios: se ejecuta uno, se verifica y recién entonces se pasa al siguiente. Si una comprobación muestra un error, no se ejecuta nada más del paso.

Cada paso sigue el mismo recorrido: qué se va a hacer y, cuando no es evidente, por qué; los comandos; el resultado esperado; y la verificación antes de seguir. **Si una verificación no da el resultado esperado, no se continúa:** se revisa la causa en la salida del paso. En particular, no se reintenta un despliegue con el override modificado, no se reenvía un job con un resultado ambiguo y no se republica una fase de eventos. Como cada laboratorio es descartable, ante una duda sobre su estado la alternativa segura es detenerlo y empezar con un proyecto nuevo.

```mermaid
flowchart LR
    A["9.1–9.3<br/>Clon, entorno<br/>y sesión"] --> B["9.4<br/>Infraestructura<br/>tflocal apply"]
    B --> C["9.5–9.6<br/>Servicios, job<br/>y consumidor"]
    C --> D["9.7<br/>Lote y<br/>esperados"]
    D --> E["9.8<br/>Publicación<br/>por fases"]
    E --> F["9.9<br/>Bronze y<br/>conciliación"]
    F --> G["9.10 y 16<br/>Evidencias<br/>y apagado"]
```

### 9.1 Clonar y definir el laboratorio

**Clonar el repositorio.**

```powershell
git clone https://github.com/tunbaruzzo/data-engineering-terraform-aws.git
Set-Location data-engineering-terraform-aws
```

Después del clon, elegir **una** de estas dos alternativas; no son pasos sucesivos:

- **Versión integrada (`main`).** Es la rama predeterminada del repositorio, de modo que el clon ya queda en ella y no hace falta ningún comando adicional.
- **Versión exacta identificada en el DAAT.** Para reproducir el código tal como se evaluó, posicionarse en el commit o tag que cita el documento. Git queda en modo *detached HEAD*, adecuado para reproducir y no para desarrollar:

  ```powershell
  git switch --detach <commit-o-tag>                   # COMPLETAR: commit o tag indicado en el DAAT
  ```

La rama `feature/capstone-realtime` se conserva como registro del desarrollo del proyecto final.

**Definir el laboratorio.** Se define un nombre de proyecto y tres puertos que no estén en uso. Cada laboratorio tiene sus propios contenedores, volúmenes, estado Terraform y catálogo: así una ejecución nueva no puede mezclar datos con otra anterior.

```powershell
$Proj = 'data-engineering-capstone-eval'                # EJEMPLO: nombre nuevo (minúsculas, dígitos, - o _)
$Ls = 4590; $Pg = 5450; $Ui = 8095                      # EJEMPLO: puertos libres (LocalStack, PostgreSQL, Flink UI)
$Py = '.\.venv\Scripts\python.exe'
$FlinkApi = "http://127.0.0.1:$Ui"
$Runs = Join-Path $env:LOCALAPPDATA 'DataEngineering\capstone-runs'
$B  = Join-Path $Runs "batches\$Proj-lote-01"           # manifiesto, esperados y registros de publicación
$Ev = Join-Path $Runs "$Proj-evidencias"                # salidas de verificación
New-Item -ItemType Directory -Path $B, $Ev | Out-Null           # falla si ya existen: elegir otro $Proj

function Assert-LastExit([string]$Paso) {                        # control de comandos nativos (ver arriba)
    if ($LASTEXITCODE -ne 0) { throw "$Paso terminó con código $LASTEXITCODE. No continuar." }
}

Get-NetTCPConnection -State Listen -LocalPort $Ls, $Pg, $Ui -ErrorAction SilentlyContinue   # no debe listar nada
docker ps -a --filter "label=com.docker.compose.project=$Proj" --format '{{.Names}}'          # no debe listar nada
```

**Resultado esperado:** las dos comprobaciones finales no listan nada. Si un puerto está ocupado o el proyecto ya existe, elegir otros valores; no reutilizar un laboratorio anterior. `$B` y `$Ev` quedan fuera del repositorio y fuera del directorio privado que crea el bootstrap.

### 9.2 Entorno Python, pruebas y JAR

Se crea el entorno virtual propio del clon, se ejecutan las pruebas que no necesitan infraestructura y se compila el job. El JAR no se versiona: el Submit exige uno compilado a partir del código vigente.

```powershell
py -3.13 -m venv .venv;                                  Assert-LastExit 'Creación del entorno virtual'
.\.venv\Scripts\Activate.ps1                            # deja tflocal en el PATH de la sesión
& $Py -m pip install -r requirements-dev.txt;           Assert-LastExit 'pip install'
& $Py -B -m pytest -q tests;                            Assert-LastExit 'pytest'   # sin red; las de integración se omiten sin base efímera
mvn -B -f flink-app\pom.xml package;                    Assert-LastExit 'Maven'    # pruebas JUnit y target\lakehouse-local.jar (no se versiona)
```

**Resultado esperado:** `pip` termina sin errores, pytest sin pruebas fallidas y Maven con `BUILD SUCCESS`. Referencias registradas, de ejecuciones distintas: pytest 133 aprobadas y 16 omitidas en `4fda868`; Maven 34/34 en los clones de gen5b (`918a55b`) y gen6 (`523556b`). Maven no se repitió en `4fda868`, que no modificó el código Java. Las pruebas de integración con PostgreSQL efímero requieren `CAPSTONE_TEST_PG_EPHEMERAL=1` y se describen en la sección 14. Si alguna prueba falla, no continuar.

### 9.3 Configurar `.env` e inicializar la sesión

El `.env` contiene las contraseñas del laboratorio y el token personal de LocalStack; la sesión fija el proyecto, los puertos y las protecciones contra AWS real (sección 8).

```powershell
Copy-Item .env.example .env      # luego completar las variables de la sección 8.2 con un editor
. .\scripts\Initialize-CapstoneSession.ps1 -ProjectName $Proj -LocalStackPort $Ls -PostgresHostPort $Pg -FlinkUiPort $Ui
if (-not $?) { throw 'La sesión no quedó configurada. No continuar.' }
```

**Resultado esperado:** el script muestra el proyecto, los endpoints `http://127.0.0.1:<puerto>`, "Credenciales ficticias: CONFIGURADAS" y "SESION LOCAL CONFIGURADA".

### 9.4 Infraestructura local con `tflocal apply`

Se crea, primero, el bucket que guarda el estado remoto de Terraform y, después, la infraestructura del laboratorio: red, IAM, S3, Kinesis y Firehose.

Primero el bootstrap, y solo si terminó bien:

```powershell
.\scripts\Start-CapstoneBootstrap.ps1 -ProjectName $Proj -LocalStackPort $Ls -PostgresHostPort $Pg -FlinkUiPort $Ui
if (-not $?) { throw 'El bootstrap se detuvo. No continuar con el despliegue.' }
```

Después, el despliegue:

```powershell
.\scripts\Deploy-CapstoneInfrastructure.ps1 -Mode Deploy -ApplyTool tflocal -ProjectName $Proj -LocalStackPort $Ls -PostgresHostPort $Pg -FlinkUiPort $Ui
if (-not $?) { throw 'El despliegue se detuvo. Revisar el bloqueo informado; no reintentar con el override modificado.' }
```

**Qué hace.** El bootstrap verifica que el proyecto sea nuevo, inicia LocalStack, audita el override de tflocal y crea el bucket del backend remoto (4 recursos) desde un plan guardado. El despliegue genera el backend del laboratorio, inicializa, valida, planifica y audita el plan (25 creaciones, 0 modificaciones, 0 eliminaciones, endpoints solo locales, hash SHA256), lo aplica con la invocación literal `tflocal apply <plan>`, verifica los recursos por API y comprueba idempotencia con un segundo plan sin cambios.

**Por qué `-ApplyTool tflocal`.** La consigna pide `tflocal apply` desde cero. La opción aplica **el mismo plan auditado**: retira temporalmente el override auditado (tflocal lo regenera), inyecta el bucket del laboratorio en `backend.tf` solo durante el apply para evitar el bucket por defecto `tf-test-state` y restaura los bytes originales en un `finally`; después comprueba el SHA256 del backend y del plan. El valor por defecto, `-ApplyTool terraform`, aplica el mismo plan con Terraform y el override auditado.

**Resultado esperado:** el bootstrap termina con `BOOTSTRAP LOCAL: COMPLETADO` (4 recursos) y el despliegue con `DESPLIEGUE MODULAR AUTOMATIZADO: COMPLETADO`: plan auditado con 25 creaciones, 0 modificaciones y 0 eliminaciones; `tflocal apply` sin errores; verificación por API superada (bucket `lakehouse`, stream de 2 shards ACTIVE con retención de 24 h, Firehose con prefijo `bronze/ingesta/`) y plan de idempotencia sin cambios. Si el script se detiene en una auditoría (endpoints no locales, acciones inesperadas, hash distinto), no forzar el apply ni editar el override: el bloqueo es la protección.

`-Mode Inspect` (predeterminado) solo lee el estado existente. Prueba estática de la opción, sin ejecutar nada: `powershell -NoProfile -ExecutionPolicy Bypass -File tests\deploy\Test-DeployTflocalApply.ps1`.

### 9.5 Imágenes, servicios y job Flink

Se construyen las imágenes locales, se inician PostgreSQL y el clúster Flink, y se envía el job. El envío pasa por un modo de simulación (`Plan`) antes del envío real, para comprobar que el laboratorio, el stream y el artefacto son los esperados sin modificar nada.

**Imágenes y servicios.**

```powershell
docker compose build jobmanager taskmanager;                              Assert-LastExit 'Imagen Flink'
docker compose --profile pipeline build ingest-consumer;                  Assert-LastExit 'Imagen pipeline'   # la imagen también la usa mv-refresh
docker compose up -d --no-recreate postgres checkpoint-init jobmanager taskmanager; Assert-LastExit 'Inicio de servicios'
docker compose ps                                                         # postgres healthy; jobmanager y taskmanager en ejecución
```

**Simulación (modo Plan).** Solo lectura: no crea archivos ni envía nada.

```powershell
.\scripts\Submit-CapstoneFlinkJob.ps1 -Mode Plan -ProjectName $Proj -LocalStackPort $Ls -PostgresHostPort $Pg -FlinkUiPort $Ui
if (-not $?) { throw 'El modo Plan informó un bloqueo. No ejecutar el Submit.' }
```

**Verificación del Plan.** La salida debe terminar con `===== RESULTADO DE LA SIMULACION =====`, `Archivos creados: 0 | Submits: 0` y la cantidad de controles superados (14 en gen6), sin ninguna línea `[BLOQUEO]`. Si en lugar de eso informa `RESULTADO: SIN REENVIO (job ya activo y verificado)`, el job ya existe y no se ejecuta el Submit.

**Envío (modo Submit).** Solo después de verificar el Plan:

```powershell
.\scripts\Submit-CapstoneFlinkJob.ps1 -Mode Submit -ProjectName $Proj -LocalStackPort $Ls -PostgresHostPort $Pg -FlinkUiPort $Ui
if (-not $?) { throw 'El Submit no terminó bien. Revisar el resultado registrado en flink-submits; no reenviar.' }
```

**Identificación del job.** Se exige exactamente un job activo y que esté en RUNNING; con cero o con más de uno, el paso se detiene:

```powershell
$JobId = $null
$Activos = @((Invoke-RestMethod "$FlinkApi/jobs").jobs | Where-Object { $_.status -notin 'FINISHED', 'CANCELED', 'FAILED' })
if ($Activos.Count -ne 1 -or $Activos[0].status -ne 'RUNNING') {
    throw "Se esperaba exactamente 1 job activo en RUNNING y hay $($Activos.Count). No continuar."
}
$JobId = $Activos[0].id; $JobId
```

- `--no-recreate` evita recrear LocalStack, que perdería sus recursos con `PERSISTENCE=0`. PostgreSQL se inicializa con `sql/preentrega06.sql` y las migraciones 001 y 002.
- El modo **Plan** es de solo lectura: muestra cada control superado (aislamiento del laboratorio, ARN del stream tomado del estado remoto y contrastado con la API local, artefacto compilado vigente, ausencia de jobs e intenciones pendientes) y el primer bloqueo. El modo **Submit** persiste un registro de intención, copia el JAR al JobManager, verifica su SHA256, ejecuta `flink run` y espera RUNNING.
- Si ya hay un job activo verificado, una nueva invocación no lo duplica (`ALREADY_ACTIVE_VERIFIED`). Un resultado ambiguo (`SUBMIT_AMBIGUOUS`) bloquea nuevos submits hasta registrar una resolución manual: no reenviar.
- Pruebas del script, sin servicios: `tests\submit\Test-SubmitFlinkJobNegative.ps1`, `Test-SubmitFlinkJobLock.ps1` y `Test-SubmitFlinkJobAmbiguity.ps1`.

**Resultado esperado:** `postgres` saludable y `jobmanager`/`taskmanager` en ejecución; el modo Plan sin bloqueos; el Submit con `===== RESULTADO DEL SUBMIT =====`, `RUNNING: SI` y el JobID; la identificación del job con un único JobID. El propio Submit aclara que RUNNING no equivale a validar el procesamiento: eso se comprueba en las secciones 9.8 y 9.9.

### 9.6 Rama analítica (perfil `pipeline`)

Se inician el consumidor continuo y el refresco periódico de la vista materializada. Desde este momento el consumidor sondea ambos shards, aunque todavía no haya eventos.

```powershell
docker compose --profile pipeline up -d --no-deps ingest-consumer mv-refresh; Assert-LastExit 'Inicio del perfil pipeline'
docker compose --profile pipeline ps                              # ingest-consumer y mv-refresh: healthy
```

El perfil evita que un `docker compose up` común inicie estos servicios; `--no-deps` impide tocar los ya iniciados.

**Resultado esperado:** ambos servicios `healthy`, sin reinicios. Si el consumidor termina, su código de salida orienta el diagnóstico: 78 indica un error permanente de configuración o permisos; 75, errores transitorios agotados (sección 11.1).

### 9.7 Lote de prueba: manifiesto y esperados independientes

Se genera un lote determinista con casos controlados (válidos, duplicados, fuera de orden, tardíos, inválidos y eventos de avance) y se calcula, por separado, qué resultado debería producir. Ese cálculo independiente es la referencia de la conciliación: que PostgreSQL e Iceberg coincidan entre sí no alcanza, porque ambas ramas podrían equivocarse de la misma manera.

```powershell
$G = @('--count','40','--seed','2026','--base-time','2026-12-09T12:00:30Z','--duplicates','4','--out-of-order','4','--late','3','--invalid','7','--close-window')
$Out = & $Py -I -B producer\capstone_producer.py generate @G --output "$B\manifest.jsonl"; Assert-LastExit 'generate'
$Out | Set-Content -Encoding utf8 "$B\summary.txt"
$Summary = ($Out | Where-Object { $_ -notmatch '^MODO ' }) -join "`n" | ConvertFrom-Json
$H = $Summary.batch_fingerprint                  # 276f47d0…6542df para estos parámetros
$Summary.phases                                  # main 48, advance 2, late_invalid 10
$Summary.advance.expected_watermark_at_least     # 2026-12-09T12:02:04.999+00:00

& $Py -I -B scripts\independent_expected.py --windows 11:59,12:00,12:01 --manifest "$B\manifest.jsonl" --output "$B\expected.txt"
Assert-LastExit 'Esperados independientes'
```

- `generate` no usa la red. Con la misma semilla y base temporal produce siempre el mismo lote; la huella (SHA256 de secuencia, fase, partition key y datos) lo identifica.
- `scripts/independent_expected.py` calcula los resultados esperados **solo** a partir de los manifiestos, sin importar el productor, el job ni la conciliación: deduplica por `transaction_id`, excluye los inválidos y separa los tardíos. No usar el resumen de `generate` como `expected.txt`.
- Ventanas de este lote: tardíos en 11:59; ventanas objetivo 12:00 y 12:01; los dos eventos de avance caen en 12:02, que queda abierta y fuera de la conciliación.

### 9.8 Publicación por fases

**Por qué por fases.** Flink cierra una ventana de event time recién cuando el watermark la supera, y el watermark efectivo es el mínimo entre los dos shards. Si los tardíos se publicaran junto con el resto, podrían llegar mientras su ventana sigue abierta y se agregarían como eventos normales: la prueba no demostraría el tratamiento de tardíos. Por eso el lote se divide en tres fases y, antes de publicar los tardíos, se comprueba que el watermark haya cerrado las ventanas objetivo (sección 10.2).

Cada fase se publica por separado, con confirmación explícita (`--confirm-publish`), la huella del lote (`--expect-fingerprint`) y un registro nuevo por fase (`--publish-log`). Sin huella, una fase parcial se rechaza antes de tocar la red. Una fase se publica **solo después** de verificar la anterior.

**No reenviar.** Si una publicación termina con error o su resultado es dudoso, no repetir el comando: revisar primero el registro de esa fase (la primera línea describe el envío y cada línea siguiente, un registro enviado o el error que lo detuvo) y comprobar qué llegó al consumidor y a Bronze.

**`--allow-invalid` solo en la última fase.** El productor exige esa opción únicamente cuando la fase seleccionada contiene eventos inválidos (la comprobación se hace después de filtrar por `--phase`). En este lote los 7 inválidos pertenecen a `late_invalid`; `main` (40 válidos, 4 duplicados y 4 fuera de orden) y `advance` (2 eventos de avance) no los contienen, por lo que se publican sin esa opción.

Función auxiliar para leer el watermark de cada operador por la API REST de Flink (equivale a la pestaña *Watermarks* de la Flink UI). Distingue tres situaciones: la métrica todavía no está publicada, el operador conserva el valor inicial (`Long.MIN_VALUE`, es decir, todavía no recibió ningún watermark) o hay un watermark válido, que se muestra en UTC. Si el operador tiene más de una subtarea, toma el mínimo.

```powershell
function Show-CapstoneWatermark {
    $job = Invoke-RestMethod "$FlinkApi/jobs/$JobId"
    if ($job.state -ne 'RUNNING') { Write-Warning "El job $JobId está en estado $($job.state)." }
    foreach ($v in $job.vertices) {
        $w = @(Invoke-RestMethod "$FlinkApi/jobs/$JobId/vertices/$($v.id)/watermarks" |
               Where-Object { $_.id -like '*.currentInputWatermark' })
        if ($w.Count -eq 0) {
            $t = 'SIN METRICA (todavía no publicada)'
        } else {
            $ms = @($w | ForEach-Object { [long]$_.value } | Sort-Object)[0]
            if ($ms -eq [long]::MinValue) { $t = 'INICIAL (todavía sin watermark)' }
            elseif ($ms -le 0)            { $t = "VALOR INESPERADO ($ms)" }
            else { $t = [DateTimeOffset]::FromUnixTimeMilliseconds($ms).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ss.fffZ') }
        }
        '{0,-75} {1}' -f $v.name, $t
    }
}
```

**Fase 1 — `main`** (48 registros: válidos, duplicados y fuera de orden):

```powershell
& $Py -I -B producer\capstone_producer.py publish @G --phase main --expect-fingerprint $H `
    --project $Proj --localstack-port $Ls --confirm-publish --publish-log "$B\publish-main.jsonl"
Assert-LastExit 'Publicación de main (no reenviar: revisar el registro)'
```

**Verificación 1 — procesamiento.** Comprobar el registro de la publicación y, repitiendo las consultas hasta que se estabilicen, el consumidor y el watermark:

```powershell
(Get-Content "$B\publish-main.jsonl").Count                       # 49: encabezado + 48 envíos
Select-String -Path "$B\publish-main.jsonl" -Pattern '"error"'    # no debe listar nada
docker compose --profile pipeline logs --tail 30 ingest-consumer  # insertados 44 y duplicados 4 en total
Show-CapstoneWatermark                                            # operador de ventanas por debajo de 12:01:00: ventanas abiertas
```

**Fase 2 — `advance`** (un evento válido por shard, posterior a las ventanas objetivo):

```powershell
& $Py -I -B producer\capstone_producer.py publish @G --phase advance --expect-fingerprint $H `
    --project $Proj --localstack-port $Ls --confirm-publish --publish-log "$B\publish-advance.jsonl"
Assert-LastExit 'Publicación de advance (no reenviar: revisar el registro)'
```

**Verificación 2 — watermark efectivo.** Repetir `Show-CapstoneWatermark` hasta que el operador que contiene `Transaction metrics` muestre una fecha **mayor o igual** que `$Summary.advance.expected_watermark_at_least` (12:02:04.999). `SIN METRICA`, `INICIAL` o una fecha menor significan que las ventanas siguen abiertas. El watermark del operador es el mínimo entre los dos shards: si uno no recibió su avance, los tardíos no se clasificarían como tales. **No continuar hasta verificarlo.**

**Fase 3 — `late_invalid`** (3 tardíos y 7 inválidos; única fase que requiere `--allow-invalid`):

```powershell
& $Py -I -B producer\capstone_producer.py publish @G --phase late_invalid --expect-fingerprint $H `
    --project $Proj --localstack-port $Ls --confirm-publish --allow-invalid --publish-log "$B\publish-late_invalid.jsonl"
Assert-LastExit 'Publicación de late_invalid (no reenviar: revisar el registro)'
```

**Resultado esperado:** el consumidor registra 7 rechazados (uno por tipo de inválido) e inserta los 3 tardíos, porque PostgreSQL acepta todo evento válido; en Flink, los contadores `lateEvents` e `invalidEvents` llegan a 3 y 7, y esos eventos se escriben en `late_events` e `invalid_events` con el checkpoint siguiente. Estos valores provienen de los totales observados con este mismo lote en las corridas anteriores (gen4 y gen5b); en una ejecución nueva se confirman con la verificación de la sección 9.9.

### 9.9 Verificación de Bronze y conciliación

Se comprueba cada rama contra el manifiesto: Bronze debe contener exactamente lo publicado, y PostgreSQL e Iceberg deben coincidir entre sí y con los esperados independientes.

**Cuándo verificar.** Esperar unos 60 s después de la última fase es solo una **referencia inicial**, derivada de la configuración: el buffer de Firehose (60 s o 5 MB), el intervalo de checkpoints de Flink (60 s; Iceberg confirma los datos al completar cada checkpoint) y el refresco de la vista (cada 30 s). No es una garantía de entrega ni de actualización. Lo que habilita a dar el paso por validado son las confirmaciones efectivas:

- **Bronze:** `verify_bronze.py` informa `OK` con todos los registros del manifiesto.
- **Iceberg:** al menos un checkpoint `COMPLETED` posterior a la última publicación (`GET /jobs/<id>/checkpoints`, campo `latest.completed`), y los datos visibles en Iceberg a través de la conciliación.
- **PostgreSQL:** un refresco `OK` de la vista posterior a la llegada de las últimas filas (frescura `OK` en la conciliación).
- **Conciliación:** resultado `OK`, con lectura estable.

Si alguna confirmación todavía no se cumple, se espera y se repite la verificación; no se republica nada.

```powershell
& $Py -I -B scripts\verify_bronze.py --project $Proj --localstack-port $Ls `
    --manifest "$B\manifest.jsonl" --output "$Ev\verify_bronze-1.json"
Assert-LastExit 'Verificación de Bronze'

(Invoke-RestMethod "$FlinkApi/jobs/$JobId/checkpoints").latest.completed | Select-Object id, status, latest_ack_timestamp

& $Py -I -B app\reconcile_batch.py --pg-port $Pg --s3-endpoint "http://127.0.0.1:$Ls" `
    --window-from 2026-12-09T11:59:00Z --window-to 2026-12-09T12:02:00Z `
    --manifest "$B\manifest.jsonl" --expected-txt "$B\expected.txt" --output "$Ev\reconcile-1.json"
Assert-LastExit 'Conciliación'
```

- `verify_bronze.py` lee Bronze con el mismo aislamiento del productor. Resultado esperado: `OK`, 60/60 registros (incluidos los 4 duplicados exactos y el JSON truncado intencional). Salidas: 0 OK, 1 diferencias, 2 error.
- `latest_ack_timestamp` (milisegundos epoch) debe ser posterior a la publicación de `late_invalid`.
- `reconcile_batch.py` debe informar 5 grupos `OK` (11:59 PURCHASE solo con tardíos; 12:00 y 12:01 con PURCHASE y REFUND), diferencia 0 / 0.00, lectura estable y frescura OK. El límite superior del universo es exclusivo y no debe incluir la ventana abierta 12:02.
- **Repetir una verificación.** Ninguna de las dos herramientas sobrescribe archivos: si el archivo de salida ya existe, terminan con error. Cada repetición usa un nombre nuevo (`verify_bronze-2.json`, `reconcile-2.json`, …), de modo que queda registro de todos los intentos.
- Si el resultado es `MISMATCH`, la columna `detalle` del JSON indica qué difiere. No republicar eventos para "corregirlo": primero revisar si la ventana estaba cerrada, si la vista ya se había refrescado y qué llegó a cada rama. `UNSTABLE` indica que los datos cambiaron durante la lectura; se repite la conciliación (es de solo lectura) cuando el pipeline está en reposo.

**Caso negativo opcional** (solo lectura): sin `--manifest` y con `--window-to 2026-12-09T12:03:00Z`, el universo incluye la ventana abierta 12:02, cuyos eventos de avance están en PostgreSQL y todavía no en Iceberg: el resultado es `MISMATCH` con salida 1.

### 9.10 Observabilidad y resguardo de evidencias

```powershell
Invoke-RestMethod "$FlinkApi/jobs/$JobId/checkpoints" | ConvertTo-Json -Depth 8 | Set-Content -Encoding utf8 "$Ev\flink_checkpoints.json"
Invoke-RestMethod "$FlinkApi/jobs/$JobId/exceptions"  | ConvertTo-Json -Depth 8 | Set-Content -Encoding utf8 "$Ev\flink_exceptions.json"
docker compose --profile pipeline logs --tail 200 ingest-consumer mv-refresh | Set-Content -Encoding utf8 "$Ev\pipeline_logs.txt"
```

Consulta de llegada, lag y frescura en PostgreSQL (la misma que produjo la captura 06c), ejecutada dentro del contenedor con el usuario administrador definido en `.env`:

```powershell
$Sql = @'
\pset footer off
SELECT shard_id, count(*) AS filas,
       round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY extract(epoch FROM arrival_timestamp - approximate_arrival_timestamp))::numeric * 1000) AS p50_ms,
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM arrival_timestamp - approximate_arrival_timestamp))::numeric * 1000) AS p95_ms,
       max(arrival_timestamp) AS ultimo_arrival
FROM analytics.kinesis_events GROUP BY shard_id ORDER BY shard_id;
SELECT status, row_count AS filas_mv, max_arrival_timestamp, finished_at AS ultimo_refresco,
       date_trunc('second', now() - finished_at) AS antiguedad_refresco
FROM analytics.mv_refresh_log ORDER BY finished_at DESC LIMIT 1;
'@
$Sql | docker compose exec -T postgres sh -c 'psql -X -v ON_ERROR_STOP=1 -U $POSTGRES_USER -d $POSTGRES_DB'
```

Los manifiestos, esperados, registros de publicación y salidas ya quedan en `$B` y `$Ev`; los estados, planes y registros de submit, en el directorio privado del laboratorio. Los estados y planes de Terraform pueden contener información sensible (identificadores, configuración y valores de los recursos): deben permanecer fuera del repositorio y no se incluyen en evidencias. Antes de detener el laboratorio, seguir la [sección 16](#16-apagado-seguro-y-limitaciones).

## 10. Procesamiento y contrato de eventos

### 10.1 Contrato común

**Qué.** Un evento válido es un objeto JSON con exactamente seis campos: `transaction_id` (UUID), `user_id`, `event_type` (`PURCHASE` o `REFUND`), `amount` (numérico y dentro de rango), `currency` (`ARS`) y `timestamp` (ISO 8601 extendido con desplazamiento UTC).

**Por qué común.** La conciliación compara dos ramas que validan por separado. Si Flink y el consumidor aplicaran reglas distintas, un mismo evento podría ser válido en una rama y rechazado en la otra. `flink-app/.../EventContract.java` y `common/event_contract.py` aplican las mismas reglas en el mismo orden; la fixture `tests/fixtures/contract_cases.jsonl` (31 casos: 8 válidos y 23 inválidos, con el resultado esperado escrito a mano) la leen la prueba JUnit y las pruebas Python, con resultados idénticos.

| Motivo de rechazo | Regla |
|---|---|
| `malformed_utf8`, `malformed_json`, `not_an_object` | Bytes no UTF-8, JSON inválido (incluye `NaN`) o un valor que no es objeto |
| `field_set_mismatch` | Los campos deben ser exactamente los seis del contrato |
| `invalid_text_field` | Texto vacío o de otro tipo |
| `unknown_event_type`, `wrong_currency` | Tipo no admitido; moneda distinta de `ARS` |
| `invalid_amount_type`, `amount_out_of_range` | Importe no numérico o fuera de rango |
| `invalid_timestamp`, `timestamp_not_utc` | ISO 8601 extendido no interpretable; desplazamiento distinto de UTC |
| `invalid_transaction_id` | No es un UUID |

El parser no lanza excepciones: cada evento inválido sale con su motivo y el payload original. Python se restringe deliberadamente al formato que acepta Java (por ejemplo, rechaza `+0000` o la coma decimal).

### 10.2 Event time, watermarks y topología del job

**Qué problema resuelve.** Las métricas se calculan por el momento en que ocurrió cada transacción (*event time*), no por el momento en que llegó al sistema. En un stream los eventos pueden llegar desordenados o con retraso, y además cada shard avanza a su propio ritmo. Flink necesita entonces un criterio para decidir cuándo una ventana de un minuto está completa y puede emitirse: ese criterio es el *watermark*, una estimación de hasta qué instante de event time ya llegaron los datos.

**Cómo funciona en este job.** El watermark de cada shard es el máximo event time observado menos 10 s de desorden tolerado (menos 1 ms). Como un mismo operador recibe datos de los dos shards, su watermark es el **mínimo** entre ambos: una ventana se cierra solo cuando los dos shards la superaron. Un evento que llega con un event time cuya ventana ya cerró es *tardío*: no se pierde, sino que se desvía a `late_events` con su payload.

**Implicaciones para la integridad.** El watermark define qué datos entran en cada agregado de Iceberg. Un desorden tolerado mayor reduce los tardíos, pero demora la emisión de resultados; un shard sin datos podría frenar todas las ventanas, y por eso, tras 30 s de inactividad (*idleness*), deja de contar para el mínimo, a costa de que un evento retrasado de ese shard se vuelva tardío. Este equilibrio se analiza en el DAAT.

Ejemplo con el lote de la sección 9 (ventanas de 60 s):

```text
event time       11:59         12:00         12:01         12:02
                 └─ ventana ─┘ └─ ventana ─┘ └─ ventana ─┘ └─ ventana ─┘
main             (tardíos       ■■■■■■■■■■■■  ■■■■■■■       watermark ≈ 12:00:58 → 12:00 y 12:01 abiertas
                  todavía no)
advance                                                      ■ un evento por shard → watermark ≥ 12:02:04.999
                                                               → se emiten 12:00 y 12:01
late_invalid     ■■■ (11:59)    ventana ya cerrada → late_events; los inválidos → invalid_events
```

**Evolución.** En las primeras versiones, la fuente no generaba watermarks y la estrategia se aplicaba después del parseo, con un único generador para ambos shards. Ahora se pasa a `fromSource`, de modo que el conector mantiene un watermark por shard; además, solo los eventos válidos lo adelantan, y un timestamp inválido no puede cerrar ventanas.

```text
Kinesis (2 shards, watermark por shard)
  -> validate-contract ──(inválidos)──────────────> invalid_events
  -> keyBy(transaction_id) deduplicate-classify
       ├─ duplicado: se cuenta y se descarta
       └─ tardío ───────────────────────────────────> late_events
  -> keyBy(eventType) ventana tumbling transaction-metrics
       └─ sideOutputLateData (respaldo) ────────────> late_events
  -> transaction_metrics
```

**Watermarks por shard.** El watermark del operador es el mínimo entre los shards activos. Un shard sin datos durante 30 s deja de frenar el avance; si vuelve con eventos antiguos, el watermark combinado no retrocede, esos eventos se clasifican como tardíos y el shard vuelve a contar en el mínimo cuando su propio watermark alcanza a los demás. Un shard que nunca emitió no participa del mínimo.

**Tardíos.** Un evento es tardío cuando el fin de su ventana (menos 1 ms) más el allowed lateness es menor o igual que el watermark actual: la misma regla del operador de ventanas. La clasificación se hace en la deduplicación para conservar motivo y payload; `sideOutputLateData` queda como respaldo. Con allowed lateness 0 no hay reemisión de ventanas.

**Cierre de ventanas en las pruebas.** Flink emite una ventana cuando el watermark (máximo event time − desorden − 1 ms, mínimo entre shards) la supera. Al terminar un lote, la última ventana queda abierta. `--close-window` agrega un evento válido de avance temporal por shard, y la publicación por fases (sección 9.8) garantiza que los tardíos lleguen con las ventanas ya cerradas.

### 10.3 Tablas Iceberg

- `transaction_metrics`: una fila por ventana de 60 s y tipo de evento, con conteo, importe total y promedio. La declara Glue en AWS y el job la crea en el catálogo JDBC local.
- `late_events` e `invalid_events`: mismo esquema, particionadas por `day(processed_at)`. Se usan dos tablas para separar los dos motivos de cuarentena.

| Columna | Tipo | Contenido |
|---|---|---|
| `kind` | string, obligatorio | `late` o `invalid` |
| `reason` | string, obligatorio | Motivo del rechazo |
| `transaction_id` | string, opcional | Nulo si el payload no lo trae válido |
| `event_time` | timestamp, opcional | Event time UTC, si se pudo parsear |
| `processed_at` | timestamp, obligatorio | Momento de procesamiento |
| `raw_payload` | string, obligatorio | Payload original |
| `event_type` | string, opcional | Tipo, si se pudo leer |
| `amount` | double, opcional | Importe, si se pudo leer |

`sql/iceberg/01_transaction_metrics.sql` y `sql/iceberg/02_quarantine_tables.sql` documentan el DDL equivalente en Spark SQL. Una prueba (`tests/test_iceberg_ddl.py`) lo contrasta con los esquemas Java; el DDL no se ejecutó, porque las tablas las crea el job.

### 10.4 Configuración del job

`JobSettings.java` lee variables opcionales; vacías, rigen los valores por defecto. Compose las pasa a ambos servicios Flink; se leen al ejecutar `flink run`, por lo que un cambio exige recrear el JobManager y reenviar el job.

| Variable | Por defecto | Uso |
|---|---|---|
| `FLINK_WINDOW_SECONDS` | 60 | Ventana tumbling |
| `FLINK_WATERMARK_SECONDS` | 10 | Desorden tolerado |
| `FLINK_IDLENESS_SECONDS` | 30 | Inactividad de un shard |
| `FLINK_ALLOWED_LATENESS_SECONDS` | 0 | Tolerancia después del cierre |
| `FLINK_DEDUP_TTL_HOURS` | 24 | Horizonte de deduplicación |
| `FLINK_CHECKPOINT_INTERVAL_SECONDS` | 60 | Intervalo de checkpoints |
| `FLINK_LATE_TABLE`, `FLINK_INVALID_TABLE` | `late_events`, `invalid_events` | Tablas de cuarentena |

Paralelismo 1 (fuente, operadores y sinks), backend de estado HashMap, checkpoints `exactly_once` cada 60 s (timeout 120 s, uno concurrente) en el volumen `flink_checkpoints`, retenidos al cancelar. El dimensionamiento (2 shards, 24 h de retención, paralelismo) se justifica en el DAAT. Los productores generan el mismo contrato con `--window-seconds`, `--watermark-seconds` y `--late-margin-seconds`, que deben coincidir con estos valores.

**Métricas del job.** `validEvents`, `invalidEvents`, `duplicateEventsDiscarded` y `lateEvents`, visibles en la Flink UI y en la API REST.

### 10.5 Productor

`producer/capstone_producer.py` genera lotes deterministas (`--seed`, `--base-time`) con casos controlados: válidos, duplicados exactos, fuera de orden dentro del desorden tolerado, tardíos, siete tipos de inválidos y eventos de avance. `--partition-key` reparte por `transaction_id` (ambos shards), por `user_id` o concentra en un shard (`fixed`).

En modo `publish`, el endpoint se construye como `http://127.0.0.1:<puerto>`; se rechazan proyectos históricos protegidos, perfiles y tokens AWS heredados, credenciales no ficticias y región o endpoints discordantes; se exige un único contenedor LocalStack saludable del proyecto y la cuenta STS local. No hay reintentos automáticos. `scripts/publish_manifest.py` publica un manifiesto ya generado (por ejemplo, el duplicado exacto de una transacción) con los mismos controles.

## 11. Consistencia, deduplicación y conciliación

### 11.1 Rama analítica: consumidor continuo

**Qué problema resuelve.** La rama analítica necesita que cada evento válido llegue a PostgreSQL una sola vez, aunque el consumidor se detenga, falle a mitad de un lote o vuelva a leer registros. En la Pre-entrega 06 esta rama era un script por lotes; para el Capstone se convirtió en un servicio continuo, capaz de reintentar ante errores transitorios, detenerse ordenadamente y retomar desde donde quedó.

**Cómo funciona.** El consumidor lee cada shard con GetRecords y, por cada respuesta, abre **una sola transacción** que guarda los eventos válidos, los rechazados con su motivo y la posición del último registro leído (checkpoint). Si algo falla antes del commit, no queda nada a medias: ni eventos sin checkpoint ni checkpoint sin eventos. Al reiniciarse, retoma desde el checkpoint persistido y, si vuelve a leer registros ya guardados, las restricciones únicas de PostgreSQL los descartan.

**Implicación para la integridad.** La lectura de Kinesis es *al menos una vez* (un registro puede leerse más de una vez), pero la escritura es idempotente: el resultado en PostgreSQL es el mismo que si cada registro se hubiera procesado una única vez. Los inválidos no se descartan en silencio: quedan en `kinesis_rejected_events` con los bytes originales, para auditarlos.

| Aspecto | Implementación |
|---|---|
| Bucle | Un proceso recorre todos los shards y reutiliza `NextShardIterator`; pausa configurable ≥ 0,2 s; shards redescubiertos periódicamente |
| Posición inicial | `AFTER_SEQUENCE_NUMBER` desde el checkpoint persistido; `TRIM_HORIZON` si no existe |
| Transacción | Por cada respuesta de GetRecords: válidos (`kinesis_events`), inválidos con motivo, bytes crudos y posición (`kinesis_rejected_events`) y checkpoint del último registro, en una sola transacción; checkpoint monótono con `FOR UPDATE` |
| Fallo o resultado incierto | Se descarta la posición en memoria y se relee el checkpoint persistido; lo ya confirmado se omite y el resto se reinserta sin duplicar |
| Idempotencia | `ON CONFLICT DO NOTHING` por (stream, shard, secuencia) y por (stream, `transaction_id`) |
| Reintentos | Errores transitorios: backoff exponencial con jitter y límite de intentos consecutivos; al agotarse, salida 75. Límite de cupo de GetRecords: backoff solo para ese shard |
| Errores permanentes | Stream inexistente, acceso denegado, SQLSTATE 28/42/22/23, configuración: salida 78, sin descartar registros |
| Detención | SIGTERM: termina la transacción en curso y sale con 0 (`stop_grace_period` 30 s) |
| Instancia única | Candado consultivo por stream (`pg_try_advisory_lock`) |
| Aislamiento | Solo loopback con puerto explícito o red Compose; rechaza otros destinos, HTTPS, credenciales en la URL, proxies o un usuario distinto de `ingestion_app`; verifica la cuenta STS local |

El JSONB conserva todos los campos; `transaction_id` y `timestamp` se guardan en forma canónica (UUID en minúsculas, UTC truncado a microsegundos), igual que en el contrato, para que la vista y Flink agrupen igual.

**Vista y refresco.** `analytics.mv_transactions` se refresca con `REFRESH MATERIALIZED VIEW CONCURRENTLY` cada 30 s (`scripts/refresh_materialized_view.py`, rol `mv_refresh_app`), con un candado consultivo que evita refrescos simultáneos. El refresco y su fila `OK` en `analytics.mv_refresh_log` (filas y máximo `arrival_timestamp`) ocurren en la misma transacción; un fallo se registra como `FAILED` con su SQLSTATE.

### 11.2 Deduplicación y sus límites

**Qué problema resuelve.** Un mismo evento puede aparecer más de una vez: porque el productor lo reenvía (duplicado de origen) o porque un lector vuelve a procesar registros tras una falla (relectura). Si no se controla, una transacción se contaría dos veces en los importes agregados.

**Cómo se resuelve en cada rama.** Las dos ramas deduplican por `transaction_id`, pero con mecanismos distintos. Flink recuerda los identificadores vistos en su estado, antes de agregar, y protege ese estado con checkpoints. PostgreSQL lo resuelve con restricciones únicas que no vencen. La diferencia de alcance entre ambos mecanismos es la principal limitación a tener en cuenta:

| Mecanismo | Alcance | Límite |
|---|---|---|
| Flink: `ValueState` por `transaction_id` | Descarta duplicados antes de agregar y antes de la cuarentena de tardíos | TTL de 24 h en **tiempo de procesamiento** desde la última escritura (`OnCreateAndWrite`, `NeverReturnExpired`) |
| Checkpoints de Flink | El estado de deduplicación y el de las ventanas abiertas se restauran con el checkpoint | Un reinicio **sin** restaurar estado pierde el historial y vuelve a aceptar los eventos releídos |
| PostgreSQL: restricción única (stream, `transaction_id`) | Persistente; no vence | Solo protege la rama analítica |
| PostgreSQL: restricción única (stream, shard, secuencia) | Hace idempotente la relectura del mismo registro | — |

**Qué significa el TTL de 24 h.** La retención de Kinesis (24 h) limita cuánto tiempo puede **releerse** un registro desde el stream; no impide que un productor **vuelva a publicar** el mismo `transaction_id` más tarde. Si eso ocurre después de que venció la entrada en el estado de Flink, Flink lo agrega como nuevo mientras PostgreSQL lo descarta por su restricción única: las ramas divergen y la conciliación lo informa como `MISMATCH`. Igualar ambos horizontes exigiría un estado de duración ilimitada o una deduplicación persistente en el sink de Iceberg (por ejemplo, con upsert); se analiza en el DAAT.

**Qué garantiza el sistema.** Iceberg confirma los archivos de datos en cada checkpoint completado (modo `exactly_once`), de modo que una recuperación desde checkpoint no duplica filas; PostgreSQL es un sink idempotente por sus restricciones y su checkpoint transaccional. Con estos mecanismos, las pruebas de duplicados, fallas y replay no produjeron pérdidas ni duplicaciones. No se afirma un exactly-once global e ilimitado: los límites son el horizonte del TTL, el watermark no restaurado (sección 12.3) y la ausencia de transacciones entre ramas.

### 11.3 Conciliación híbrida (`app/reconcile_batch.py`)

**Qué es.** Una comparación, ventana por ventana y tipo por tipo, entre la rama analítica (PostgreSQL) y la rama histórica (Iceberg), hecha en DuckDB, que lee las dos fuentes en la misma sesión. Si se le da el manifiesto del lote, compara además ambas ramas contra los resultados esperados calculados de forma independiente. Que las ramas coincidan entre sí no alcanza: podrían estar mal las dos de la misma manera.

**Por qué es necesaria.** Las dos ramas procesan el mismo stream con tecnologías, ritmos y reglas de cierre distintos. La conciliación es la forma de demostrar, con datos y no solo con la ausencia de errores, que ambas representan las mismas transacciones, y de detectar cuándo no lo hacen.

**Regla**, para cada ventana cerrada y cada tipo de evento:

```text
PostgreSQL = Iceberg transaction_metrics + Iceberg late_events
```

**Por qué se suman los tardíos.** PostgreSQL inserta todo evento válido, llegue cuando llegue. Flink, en cambio, no reabre una ventana que el watermark ya cerró, y desvía esos eventos a `late_events`. Sin sumarlos, cualquier ventana con tardíos daría una diferencia que no es un error. Por la misma razón solo se concilian ventanas cerradas: en una ventana abierta, PostgreSQL ya tiene eventos que Iceberg todavía no emitió.

**Cómo funciona.**

- **Fuentes.** PostgreSQL con el rol `duckdb_app`, ATTACH `READ_ONLY` y sesión de solo lectura (contraseña tomada solo de `.env`). Iceberg desde la metadata vigente registrada en el catálogo JDBC, con credenciales S3 ficticias explícitas. Solo se aceptan endpoints loopback.
- **Ventanas.** Tumbling de 60 s alineadas al epoch en UTC, como en Flink. El universo `[--window-from, --window-to)` debe terminar antes de la primera ventana abierta.
- **Contra lo esperado.** Con `--manifest` y `--expected-txt`, compara ambas ramas con el cálculo independiente: que coincidan entre sí no alcanza, porque podrían estar mal las dos de la misma manera. Los eventos de avance se excluyen por `transaction_id` mientras su ventana sigue abierta.
- **Grupos ausentes.** Las claves salen de la unión de todas las fuentes, nunca de un INNER JOIN; una ausencia prevista (por ejemplo, una ventana solo con tardíos) no es error.
- **Importes y promedios.** Cada importe `double` de Iceberg se redondea a centavos y se convierte a `DECIMAL(18,2)` antes de sumar. Los promedios son ponderados (importe total / conteo total, nunca promedio de promedios) y se comparan a centavos.
- **Frescura y estabilidad.** Informa el último refresco OK de la vista y lo compara con las filas y el máximo `arrival_timestamp` visibles. Compara los snapshots y la vista antes y después de leer.

| Estado | Significado | Salida |
|---|---|---|
| `OK` | Diferencia 0 en conteo e importe, presencia coherente y, con manifiesto, igual al esperado | 0 |
| `MISMATCH` | Diferencia entre ramas, contra el esperado, de presencia, de frescura o en un evento de avance | 1 |
| `UNSTABLE` o error | Datos cambiando durante la lectura, configuración o conexión inválida | 2 |
| `SPLIT` | Las ramas coinciden, pero una ventana y tipo tiene más de una fila en `transaction_metrics` (agregado parcial) | 3 |

El estado global sigue la precedencia `UNSTABLE` > `MISMATCH` > `SPLIT` > `OK`. Un agregado parcial no siempre se informa como `SPLIT`: si las filas adicionales suman lo mismo que PostgreSQL, el grupo queda en `SPLIT`; si además falla alguna regla de conteo, importe, promedio, presencia o esperado (por ejemplo, porque parte de los eventos de esa ventana todavía no se emitió), el grupo se informa como `MISMATCH`, que tiene precedencia. En ambos casos el JSON conserva la cantidad de filas (`metrics_rows`).

El JSON de salida registra versiones de DuckDB y extensiones, universo, snapshots y archivos de metadata, estado de la vista, hash de los manifiestos y cada grupo comparado.

**Cómo comprobar que la conciliación detecta errores**, sin modificar el laboratorio (con el lote de la sección 9):

1. **Caso OK:** el comando de la sección 9.9.
2. **Otra selección UTC:** `--window-from 2026-12-09T09:00:00-03:00` equivale a 12:00 UTC y deja fuera la ventana 11:59; las fechas se aceptan con cualquier zona y se normalizan a UTC.
3. **MISMATCH sobre datos reales:** sin `--manifest` y con `--window-to 2026-12-09T12:03:00Z`, el universo incluye la ventana abierta 12:02, cuyos eventos de avance están en PostgreSQL y no en Iceberg.
4. **Grupo ausente, grupo adicional, diferencia de conteo o de un centavo y `SPLIT`:** se simulan en `tests/test_reconcile_batch.py` sobre tablas temporales de DuckDB, con la misma consulta SQL (`sql/validation/reconcile_batch.sql`).

### 11.4 Granularidad de los datos

Las cantidades de cada nivel no son equivalentes. En la corrida definitiva gen5b:

| Nivel | Cantidad | Observación |
|---|---|---|
| Registros publicados en Kinesis | 91 | 4 manifiestos: `lote-01` 60, `lote-02` 16, duplicado de recuperación 1, `lote-03` 14 |
| Registros crudos en Bronze | 91 en 19 objetos | Incluye duplicados e inválidos; 16243 bytes, igual a los manifiestos |
| Composición de lo publicado | 60 válidos, 6 fuera de orden, 5 tardíos, 6 de avance, 7 duplicados, 7 inválidos | Casos del manifiesto |
| Transacciones válidas únicas (`kinesis_events`) | 77 | 60 + 6 + 5 + 6; los 7 duplicados no generan filas |
| Registros rechazados (`kinesis_rejected_events` / `invalid_events`) | 7 / 7 | Uno por tipo de inválido |
| Eventos tardíos (`late_events`) | 5 | Ventanas ya cerradas por el watermark |
| Transacciones agregadas en `transaction_metrics` | 70 | Representadas en **11 filas** (una por ventana y tipo) |
| Grupos de conciliación | 12 | 11 con agregado y uno (11:59 PURCHASE) solo con tardíos |
| PostgreSQL dentro del universo conciliado | 75 | 77 menos los 2 eventos de avance de la ventana abierta 12:06 |

Totales conciliados: PostgreSQL 75 / 199800.51 = Iceberg 70 / 186103.89 + tardíos 5 / 13696.62.

## 12. Observabilidad y recuperación

### 12.1 Medidas

| Medida | Qué mide | Dónde |
|---|---|---|
| Lag de ingesta | `arrival_timestamp` (instante del INSERT en PostgreSQL) − `ApproximateArrivalTimestamp` de Kinesis, por evento | `kinesis_events`; `ingestion_lag_seconds` en la vista; consulta de la sección 9.10 |
| Atraso del consumidor | Distancia a la punta de cada shard (`MillisBehindLatest`) | Log JSON del consumidor, cada 30 s por shard |
| Checkpoints de Flink | Completados, fallidos, en curso, duración y tamaño | Flink UI y `GET /jobs/<id>/checkpoints` |
| Excepciones y reinicios de Flink | Historial de excepciones del job | Flink UI y `GET /jobs/<id>/exceptions` |
| Frescura de la vista | Fin del refresco − máximo `arrival_timestamp` visible | `mv_refresh_log`, log del refresco y conciliación |
| Latencia de extremo a extremo | `arrival_timestamp` − event time | Log del consumidor; `end_to_end_latency_seconds` en la vista |

**Cómo se genera `arrival_timestamp`.** No lo envía el consumidor: es el valor por defecto de la columna, `DEFAULT clock_timestamp()` (`sql/preentrega06.sql`), es decir, el reloj del servidor PostgreSQL en el instante en que se ejecuta cada INSERT. Ese INSERT ocurre dentro de la transacción del lote, que también guarda los rechazados y el checkpoint; la fila se vuelve visible para otras sesiones recién con el **commit**, unos instantes después. Por eso el lag de ingesta mide hasta la inserción, no hasta el commit efectivo, y la diferencia entre ambos es la duración del resto de la transacción.

El consumidor registra por lote y cada 30 s por shard: leídos, insertados, duplicados, rechazados, checkpoint, `MillisBehindLatest`, reintentos, errores, limitaciones de cupo, iteradores vencidos y resincronizaciones. Nunca registra payloads, `transaction_id` ni credenciales.

`end_to_end_latency_seconds` incluye el atraso deliberado de los eventos sintéticos (fuera de orden, tardíos y fechas fijas del lote): en estas pruebas no mide la latencia del pipeline. La medida representativa es el lag de ingesta.

**Lectura compartida del stream.** Flink, Firehose y el consumidor leen el mismo stream sin Enhanced Fan-Out y comparten el cupo de lectura por shard (en Kinesis Data Streams, 5 GetRecords/s y 2 MB/s por shard). El consumidor trata la limitación por shard sin cortar la vuelta. La limitación es esperable también en AWS; sus frecuencias medidas en LocalStack no se extrapolan. El análisis de saturación y hot shards se desarrolla en el DAAT.

### 12.2 Recuperación de Flink

**Qué problema resuelve.** El job guarda en memoria información que no está en ninguna tabla: las ventanas todavía abiertas y los identificadores ya vistos para deduplicar. Si el proceso falla y arranca de cero, esas ventanas se perderían o quedarían incompletas, y los eventos releídos volverían a contarse.

**Cómo funciona.** Cada 60 s Flink toma un checkpoint: una copia consistente del estado y de la posición de lectura en cada shard, guardada en un volumen persistente. Iceberg confirma los archivos de datos en ese mismo momento. Ante una falla, el job vuelve al último checkpoint completado y relee el stream desde la posición registrada, de modo que ni pierde ni duplica lo ya confirmado. Las pruebas de la sección 14 demostraron ambos caminos: la recuperación automática tras la caída del TaskManager y la restauración manual en un job nuevo.

- **Estrategia de reinicio** (configurada en el JobManager): `exponential-delay` de 5 s a 60 s, multiplicador 2.0, jitter 0.1, hasta 5 reintentos consecutivos; tras 5 min sin fallas, el contador vuelve a cero.
- **Falla del TaskManager.** El job pasa por RESTARTING y se recupera solo desde el último checkpoint completado, con el mismo JobID. Sin HA del JobManager y con un único TaskManager, espera hasta que el TaskManager vuelve.
- **Restauración manual.** Para reemplazar el job conservando su estado:
  1. Tomar el último checkpoint completado (`GET /jobs/<id>/checkpoints`) y confirmar que se retiene al cancelar.
  2. Cancelar solo el job del laboratorio (`PATCH /jobs/<id>?mode=cancel`).
  3. Verificar que `chk-<n>/_metadata` sea legible en el volumen.
  4. Ejecutar `Submit-CapstoneFlinkJob.ps1` en modo `Plan` y luego `Submit`, ambos con `-RestoreFromCheckpoint /opt/flink/checkpoints/<id>/chk-<n>`.

  El script acepta solo rutas `chk-<n>` con metadatos legibles, usa el modo `no_claim`, nunca habilita `allowNonRestoredState` y rechaza la restauración si hay un job activo.

### 12.3 Watermark después de restaurar

El estado de deduplicación y el de las ventanas abiertas se restauran; **el watermark no**: se regenera a partir de los registros nuevos. Hasta que vuelve a avanzar, un evento de una ventana ya emitida no se clasifica como tardío y genera otra fila en `transaction_metrics`. La conciliación lo detecta como `SPLIT` si los totales coinciden, o como `MISMATCH` si además hay diferencias (sección 11.3).

Procedimiento obligatorio en las pruebas después de una restauración: publicar eventos válidos de avance en ambos shards antes de cualquier tardío intencional, verificar que el watermark alcance el umbral que cierra las ventanas correspondientes, contabilizar esos eventos en el manifiesto y en los esperados, y usar `SPLIT` como control adicional. Este procedimiento controla el escenario de prueba, pero no elimina el riesgo en producción; las alternativas se analizan en el DAAT.

### 12.4 Recuperación y replay del consumidor

En la rama analítica, la recuperación descansa en el diseño descrito en la sección 11.1: como los datos y el checkpoint se confirman juntos, reiniciar el consumidor es seguro. La prueba de replay va un paso más allá: fuerza deliberadamente la relectura de registros ya procesados y comprueba que no generen filas nuevas.

- **Reinicio o terminación abrupta.** El consumidor retoma con `AFTER_SEQUENCE_NUMBER` desde los checkpoints persistidos.
- **Replay controlado.** `scripts/verify_idempotent_replay.py` exige el consumidor detenido (toma su mismo candado), respalda los checkpoints en `--backup-dir` (fuera del repositorio), relee desde la posición de cada checkpoint con `AT_SEQUENCE_NUMBER` y aprueba solo si ambos shards no generan filas nuevas. Los conteos se hacen con una conexión de auditoría separada, de solo lectura, con el usuario administrador local; `ingestion_app` conserva únicamente sus permisos de inserción.

**Prerrequisitos del replay.**

- Sesión del laboratorio inicializada (sección 9.3) y `.env` completo: el script toma de allí el endpoint, el puerto y las credenciales de `ingestion_app` y del usuario administrador para la conexión de auditoría.
- Consumidor detenido: si sigue activo, el script no obtiene el candado y termina sin leer ni escribir.
- `--backup-dir` debe ser una carpeta **existente** y **fuera del repositorio**; en caso contrario el script termina con código 1 antes de conectarse. El respaldo se escribe en un archivo nuevo con fecha (`replay-checkpoints-backup-<UTC>.json`) y nunca sobrescribe uno anterior. `New-Item` sin `-Force` falla si la carpeta ya existe: para un segundo replay se usa otra carpeta.

```powershell
docker compose --profile pipeline stop ingest-consumer;           Assert-LastExit 'Detención del consumidor'
New-Item -ItemType Directory -Path "$Ev\replay-backup-1" | Out-Null
& $Py -I -B scripts\verify_idempotent_replay.py --backup-dir "$Ev\replay-backup-1"
$ReplayCode = $LASTEXITCODE                                       # 0 = idempotencia validada; 1 = fallo
docker compose --profile pipeline start ingest-consumer;          Assert-LastExit 'Reinicio del consumidor'
if ($ReplayCode -ne 0) { throw "El replay terminó con código $ReplayCode. Revisar su salida antes de continuar." }
```

El consumidor se reinicia aunque el replay falle, porque el script libera su candado al terminar; el código del replay se evalúa después.

## 13. Seguridad y control de costos

A lo largo de las pre-entregas, la documentación incluyó, además del funcionamiento, la gestión de costos, la limpieza del entorno y el manejo de credenciales. En el Capstone se mantienen tres preocupaciones: no exponer credenciales, no operar por accidente sobre una cuenta AWS real y no dejar servicios facturables encendidos. Se traducen en estos criterios:

- **Laboratorio aislado.** Todo se ejecuta en LocalStack y en contenedores locales, con endpoints de loopback, credenciales ficticias y un proyecto Docker independiente por ejecución.
- **Protección contra AWS real.** Los scripts y herramientas rechazan perfiles, tokens o endpoints AWS heredados y exigen la cuenta local de LocalStack antes de operar; el despliegue audita cada URL del plan. Las definiciones AWS solo se validan con `terraform validate`, sin backend remoto ni credenciales (sección 15).
- **Nada sensible en el repositorio.** `.env`, estados y planes Terraform, credenciales, JAR, `.venv` y cachés están excluidos; los registros de ejecución se guardan fuera del repositorio. Los estados y planes se tratan como potencialmente sensibles: pueden contener identificadores, configuración y valores de los recursos. La auditoría de secretos del árbol vigente y del historial del repositorio no detectó credenciales reales; algunas capturas históricas de las pre-entregas muestran identificadores de cuenta AWS e información personal, que no constituyen secretos.
- **Mínimo privilegio.** Roles PostgreSQL separados por función y políticas IAM acotadas a recursos concretos, con las excepciones justificadas más abajo.
- **Validar no es desplegar.** Que Terraform valide la arquitectura AWS no implica que funcione en una cuenta real ni que tenga costo cero: un `apply` sobre `terraform/environments/dev` crearía recursos facturables mientras permanezcan activos, como la aplicación de Managed Service for Apache Flink, el workgroup de Redshift Serverless, los shards de Kinesis, Firehose y el almacenamiento en S3. Antes de cualquier despliegue futuro habría que revisar el plan completo y planificar la detención o eliminación de esos recursos al terminar. El análisis de costos se desarrolla en el DAAT, con fuentes vigentes.
- **Recursos de etapas anteriores.** El Capstone no creó recursos en AWS. Los recursos conservados de las pre-entregas se describen en [README_PREENTREGAS.md](README_PREENTREGAS.md) y su facturación se revisa de manera independiente; no se afirma un costo AWS nulo.
- **Evidencias primero, apagado después.** Antes de detener un laboratorio se resguardan sus evidencias fuera de Docker, y se detiene con `stop`, nunca con `down -v` (sección 16).

**Secretos y artefactos.** `.env`, estados y planes Terraform, archivos de credenciales, JAR, `.venv` y cachés están excluidos del control de versiones. Las contraseñas llegan a los contenedores en tiempo de ejecución; los scripts y herramientas no las aceptan como argumentos ni las registran. Los estados, planes y registros de ejecución se guardan fuera del repositorio.

**Aislamiento del laboratorio.** Los scripts y herramientas Python operan solo contra `127.0.0.1` con puerto explícito o contra la red Compose, con credenciales ficticias, metadata EC2, FIPS y dualstack deshabilitados, perfiles y endpoints AWS heredados retirados, y la cuenta STS local `000000000000` como condición previa. El despliegue audita cada URL del override y del plan antes de aplicar; ninguna operación del laboratorio admite un fallback a AWS real.

**Roles de PostgreSQL** (8 roles, 4 con login, ninguno superusuario):

| Rol de login (hereda de) | Uso | Permisos efectivos comprobados |
|---|---|---|
| `ingestion_app` (`ingestion_writer`) | Consumidor | INSERT en `kinesis_events` y `kinesis_rejected_events`; SELECT solo de las columnas de posición (stream, shard, secuencia) de `kinesis_events`; SELECT, INSERT y UPDATE en `kinesis_checkpoints`; sin lectura del payload ni de los rechazados |
| `mv_refresh_app` (`mv_refresh_owner`) | Refresco de la vista | REFRESH de `mv_transactions` (propietario heredado), lectura de `kinesis_events` necesaria para el REFRESH e INSERT en `mv_refresh_log`; no puede `SET ROLE` al propietario |
| `duckdb_app` (`duckdb_reader`) | Conciliación | SELECT de `mv_transactions`, `mv_refresh_log` y del catálogo `public.iceberg_tables`; denegado sobre tablas de ingesta, escritura, REFRESH y CREATE |
| `lakehouse_user` | Catálogo JDBC de Flink | SELECT, INSERT, UPDATE y DELETE en `public.iceberg_tables` y `public.iceberg_namespace_properties`; sin CREATE en `public` |

`analytics_reader` es un rol de lectura sin login (`mv_transactions` y `mv_refresh_log`). El usuario administrador solo inicializa la base y, localmente, ejecuta la conexión de auditoría del replay.

**Contenedores del perfil `pipeline`.** Usuario sin privilegios (uid 10001), sistema de archivos de solo lectura con `/tmp` en tmpfs, `cap_drop: ALL`, `no-new-privileges`, sin puertos publicados y contexto de construcción por lista blanca. Las imágenes base (LocalStack, PostgreSQL, Flink de la imagen propia y Python) están fijadas por digest, y el driver JDBC se descarga con SHA256 verificado.

**IAM en AWS (mínimo privilegio).** Las políticas se acotan a ARN concretos (stream, bucket y prefijos, base y tablas de Glue, aplicación de Flink). Se conservan **cinco declaraciones** con `Resource = "*"`, que suman **seis acciones**:

| Declaración | Acciones | Política / destinatario | Justificación |
|---|---|---|---|
| `KinesisListStreams` | `kinesis:ListStreams` | Rol de servicio de Redshift (`terraform/modules/redshift/iam.tf`) | Listado sin tipo de recurso; figura en la política oficial de Streaming Ingestion. La lectura de datos está acotada al ARN del stream |
| `AthenaConsoleLists` | `athena:ListWorkGroups`, `athena:ListDataCatalogs` | Grupo humano `data-engineering-lab` (`terraform/environments/dev/athena_query_iam.tf`) | Listados de consola sin tipo de recurso |
| `ListFlinkApplications` | `kinesisanalytics:ListApplications` | Grupo de gestión de Flink (`terraform/environments/dev/flink_management_iam.tf`) | Listado sin tipo de recurso |
| `CreateFlinkApplication` | `kinesisanalytics:CreateApplication` | Grupo de gestión de Flink | Sin ARN aplicable antes de crear; acotada por `aws:RequestTag` (Project, Environment) y `aws:TagKeys` |
| `ReadCostExplorer` | `ce:GetCostAndUsage` | Grupo humano de consulta de costos (`billing_readonly`) | Admite el recurso `billingview`, pero se mantiene `*` en una política de lectura de costos para personas, sin acceso a datos |

Son cuatro acciones de listado, una creación acotada por etiquetas y una consulta de costos. El único componente del pipeline con un comodín es el rol de Redshift, y solo para `kinesis:ListStreams`. Esta revisión es estática: los permisos efectivos en AWS no se comprobaron en ejecución.

## 14. Evidencias y resultados (gen5b y gen6)

### 14.1 Qué valida cada ejecución

| Ejecución | Código | Qué acredita |
|---|---|---|
| **gen5b — corrida definitiva** (9–10/12) | Clon limpio en `ae1ab8d`, actualizado con `pull --ff-only` a `918a55b` y `52119e0` (correcciones publicadas durante la corrida) | Funcionamiento integral, recuperación, replay, observabilidad y conciliación; origen de las capturas obligatorias |
| **gen6 — prueba complementaria** (10/12) | Clon limpio en `523556b` | Que el procedimiento versionado (scripts, `-ApplyTool tflocal`, herramientas auxiliares y apagado) funciona de punta a punta en un laboratorio nuevo, con un lote de humo de 10 registros |
| **Lote de ejemplo de la sección 9** (10/12) | Sin infraestructura | Generación del `lote-01` (60 registros) y cálculo independiente de esperados, ejecutados sin red: misma huella y mismos esperados que en la corrida definitiva |
| **Validación declarativa AWS** (10/12) | Código `terraform/` idéntico al de gen5b; repetida sobre `4fda868` | `fmt`, `init -backend=false` y `validate`; estática y posterior a la corrida |
| **Correcciones posteriores** (`4fda868`) | Sin infraestructura | Retiro de la publicación a AWS real de `producer_flink.py`, traslado de auxiliares a `legacy/`, imagen PostgreSQL por digest, DDL de cuarentena y comentario IAM; probadas sin red con pytest (133 aprobadas y 16 omitidas). Maven no se repitió: el código Java no cambió |

**Alcance de la reproducibilidad.** gen6 validó el procedimiento versionado, pero con un lote de humo de 10 registros, no con el `lote-01` de 60 registros que usa hoy la sección 9. De ese lote se verificaron sin red la generación y los esperados; su publicación y conciliación completas se ejecutaron en gen4 y gen5b. Los comandos auxiliares que la guía agrega para operar y verificar (variables de sesión, controles de código de salida, selección del JobID, `Show-CapstoneWatermark`, consulta 06c mediante `docker compose exec` y carpeta del replay) se revisaron estáticamente contra el código, pero no se ejecutaron literalmente en una nueva corrida integral. Por lo tanto, no se afirma que la receta actual se haya ejecutado completa tal como está escrita.

**Resultados de pruebas por commit.** Maven 34/34 corresponde a los clones de gen5b (`918a55b`; `52119e0` no modificó código Java) y gen6 (`523556b`); pytest 133 aprobadas y 16 omitidas, a `4fda868`; pytest 128 aprobadas y 16 omitidas, a gen6.

Ningún commit posterior a `523556b` se ejecutó de punta a punta. `4fda868` no cambia el job, el consumidor, la conciliación ni la infraestructura local: sus cambios en Terraform son solo comentarios.

### 14.2 Corrida definitiva gen5b

Laboratorio `data-engineering-capstone-gen5b` (LocalStack 4572, PostgreSQL 5437, Flink UI 8085), con `.env`, `.venv`, JAR e imágenes propios del clon.

| Etapa | Resultado |
|---|---|
| Infraestructura | Bootstrap 4/4; modular 25/25 con `tflocal apply` literal del plan auditado; idempotencia 0 cambios |
| Compilación y job | Maven 34/34 en el clon; Submit controlado; un único job RUNNING |
| Integración | 3 lotes y un duplicado, publicados por fases (91 registros); ver la tabla de granularidad (11.4) |
| Bronze | 91/91 por contenido y multiplicidad en 19 objetos; 0 faltantes, 0 sobrantes, sin duplicaciones de entrega |
| Recuperación automática de Flink | Falla del TaskManager; restauración desde `chk-8` con el mismo JobID; la ventana abierta se completó y un duplicado posterior se descartó |
| Restauración manual de Flink | Cancelación y Submit con `-RestoreFromCheckpoint` (`chk-11`, `no_claim`): job `161fbf3c98a3713b4de4ad4858f446bb`; avance verificado (watermark ≥ 12:06:04.999) antes de los tardíos de `lote-03` |
| Replay del consumidor | Ambos shards; 0 filas válidas o rechazadas nuevas; checkpoints sin cambios |
| Observabilidad | `millis_behind_latest` 0; lag Kinesis→PostgreSQL p50 ≈ 440 ms y p95 768–821 ms por shard (máximo 2,2 s); publicación → commit en Iceberg 16–56 s (checkpoint de 60 s); frescura de la vista OK |
| Conciliación | 12 grupos `OK`, diferencia 0 / 0.00, lectura estable; negativos `MISMATCH` sobre datos reales (ventana abierta incluida y lote omitido); `SPLIT` cubierto por 26 pruebas del SQL real en DuckDB |

**Capturas obligatorias** (en `evidencias/proyecto-final/`, de la misma ejecución):

| Captura | Muestra |
|---|---|
| [06a — Flink UI: job](evidencias/proyecto-final/06a_flink_ui_job_gen5b.png) | Job `161fbf3c…` RUNNING con sus tareas |
| [06b — Flink UI: checkpoints](evidencias/proyecto-final/06b_flink_ui_checkpoints_gen5b.png) | Checkpoints completados, 0 fallidos y `Restored: 1` (la restauración manual) |
| [06c — PostgreSQL: llegada y lag](evidencias/proyecto-final/06c_postgresql_arrival_lag_gen5b.png) | `arrival_timestamp`, lag por shard, checkpoints del consumidor y frescura de la vista |
| [06d — DuckDB sobre Iceberg](evidencias/proyecto-final/06d_duckdb_iceberg_conciliacion_gen5b.png) | Datos persistidos en Iceberg y conciliación de 12 grupos `OK`; salida completa en [`06d_reconcile_captura.json`](evidencias/proyecto-final/06d_reconcile_captura.json) |

**Excepciones de Flink.** Las capturas no muestran la pestaña *Exceptions*. La ausencia de excepciones del job `161fbf3c…` se respalda con dos registros textuales de la API REST: la evidencia 13 (0 excepciones inmediatamente después de la restauración) y la evidencia 18 (0 excepciones al cierre de las pruebas). Son medidas distintas: 0 checkpoints fallidos no implica 0 reinicios ni 0 excepciones. El job anterior, `c2e28c0e…`, registró las dos excepciones esperadas de la falla inducida del TaskManager y su recuperación automática.

**Evidencias textuales.** Las salidas completas (conciliaciones, recuperación, replay, observabilidad, Bronze, validación de Terraform) se conservan fuera del repositorio, en el directorio privado de la corrida, con su SHA256. Sus resultados se transcriben en esta sección y en el DAAT.

### 14.3 Prueba complementaria gen6

Laboratorio `data-engineering-capstone-gen6` (LocalStack 4573, PostgreSQL 5438, Flink UI 8086), clon nuevo, siguiendo el procedimiento versionado en `523556b` con un lote de humo propio (no el `lote-01` de la sección 9).

| Etapa | Resultado |
|---|---|
| Entorno | `pip install -r requirements-dev.txt` código 0; pytest 128 aprobadas y 16 omitidas; Maven 34/34 |
| Infraestructura | Bootstrap 4/4; plan 25/0/0 aplicado con `-ApplyTool tflocal` (`tflocal apply` literal, código 0); hash del plan intacto; idempotencia 0 cambios |
| Servicios y job | Imágenes construidas desde el clon; Submit Plan con 14 controles; un job RUNNING; perfil `pipeline` saludable; checkpoints sin fallos ni excepciones |
| Lote de humo | 10 registros: 6 válidos, 2 avances, 1 JSON truncado y 1 duplicado exacto (`publish_manifest.py duplicate`); rechazos de huella incorrecta y de falta de confirmación comprobados antes de la red; watermark verificado antes de `late_invalid` |
| Bronze | `OK`: 10/10 en 6 objetos |
| PostgreSQL | 8 filas únicas y 1 rechazado; `millis_behind_latest` 0 |
| Conciliación | Ventana 13:30: 2 grupos `OK`, diferencia 0 / 0.00, frescura OK |
| Apagado | `stop` ordenado de los servicios; contenedores y volúmenes conservados |

gen6 no reemplaza a gen5b ni repite su recuperación y replay.

### 14.4 Pruebas sin infraestructura

| Suite | Cubre |
|---|---|
| `mvn -B -f flink-app\pom.xml package` (34) | Contrato con la fixture compartida, watermarks, deduplicación, tardíos, TTL, cuarentena, construcción del grafo, `RuntimeConfig` y propiedades de Terraform |
| `tests/test_event_contract.py`, `test_capstone_producer.py`, `test_producer_flink.py` | Contrato común, productor (cierre de ventanas, fases, huella, aislamiento) y bloqueo de la publicación histórica |
| `tests/test_ingest_consumer.py` | Bucle con Kinesis simulado y, con base efímera, persistencia atómica, rollback, idempotencia, refresco y matriz de permisos |
| `tests/test_reconcile_batch.py` | OK, MISMATCH, SPLIT, ausencias, promedios y frescura sobre tablas temporales de DuckDB con el SQL real |
| `tests/test_verify_idempotent_replay.py`, `test_verify_idempotent_replay_pg.py` | Replay y su conexión de auditoría (la segunda, sobre PostgreSQL efímero) |
| `tests/test_reproducibility_tools.py` | Esperados independientes, publicador de manifiestos y verificación de Bronze, con los lotes de la corrida |
| `tests/test_iceberg_ddl.py` | DDL de referencia contra los esquemas Java |
| `tests/submit/*.ps1`, `tests/deploy/*.ps1` | Controles del submit y de `-ApplyTool tflocal` |

Las pruebas de integración se omiten salvo `CAPSTONE_TEST_PG_EPHEMERAL=1`: entonces corren sobre un PostgreSQL 16 efímero (`--rm`, tmpfs, puerto aleatorio) inicializado con los mismos scripts del Compose, y rechazan los puertos de los laboratorios.

## 15. Validación declarativa de AWS

Sin backend remoto, sin credenciales y sin `plan`, `apply` ni consultas a AWS, con un directorio de datos de Terraform aislado:

```powershell
$env:TF_DATA_DIR = Join-Path $env:TEMP 'tf-dev-validate'      # directorio nuevo, fuera del repositorio
terraform fmt -check -recursive terraform
terraform -chdir=terraform/environments/dev init -backend=false -input=false -lockfile=readonly
terraform -chdir=terraform/environments/dev validate
Remove-Item Env:\TF_DATA_DIR
```

| Control | Resultado (Terraform 1.16.5, proveedor AWS 6.68.0) |
|---|---|
| `terraform fmt -check -recursive` | Código 0 |
| `init -backend=false -lockfile=readonly` (`dev` y `local`) | Código 0; lock files sin cambios |
| `terraform validate` (`dev` y `local`) | `Success! The configuration is valid.` |

`validate` cubre la sintaxis, los tipos y las referencias de todos los recursos, incluidos `aws_kinesisanalyticsv2_application`, `aws_glue_catalog_database`, `aws_glue_catalog_table`, `aws_redshiftserverless_namespace` y `aws_redshiftserverless_workgroup`. No comprueba cuotas, permisos efectivos, disponibilidad de servicios por región ni el comportamiento en ejecución.

**Verificaciones AWS pendientes**, fuera del alcance del Capstone y necesarias antes de habilitar un despliegue real: plan revisado en una cuenta autorizada, conectividad de red, permisos efectivos de Glue, S3 y KMS, arranque de la aplicación de Managed Flink con el JAR y Streaming Ingestion de Redshift sobre el stream.

## 16. Apagado seguro y limitaciones

### 16.1 Apagado

LocalStack corre con `PERSISTENCE=0` y el JobManager no tiene HA. Al detener el laboratorio se pierden los recursos emulados (stream, Firehose, Bronze y warehouse Iceberg en S3) y el historial REST de los jobs. Los contenedores y los volúmenes de PostgreSQL y de checkpoints se conservan, pero **no permiten reanudar** el laboratorio: no debe asumirse que los recursos emulados sobreviven a un apagado. Para continuar se reconstruye con un proyecto nuevo. Por eso se resguarda primero y se detiene después.

1. **Confirmar que no hay operaciones en curso:** ninguna publicación, Terraform ni Maven ejecutándose; sin intenciones de submit pendientes en `flink-submits\`; checkpoints del job sin ejecución en curso (`counts.in_progress` = 0); `millis_behind_latest` 0 en ambos shards.
2. **Resguardar fuera de Docker** lo indicado en la sección 9.10.
3. **Detener en orden** con `stop`, en la sesión del laboratorio. Nunca `down -v`, `rm -v` ni `destroy`.

```powershell
docker compose --profile pipeline stop ingest-consumer mv-refresh   # SIGTERM: cierre ordenado (plazo de 30 s definido en Compose)
docker compose stop -t 30 taskmanager jobmanager                   # checkpoints retenidos en el volumen
docker compose stop postgres
docker compose stop localstack                                      # con PERSISTENCE=0, los recursos emulados se pierden
```

**Resultado validado en gen6.** Los servicios se detuvieron en este orden y los contenedores y volúmenes quedaron conservados (`chk-4` en el volumen de checkpoints). Con el plazo predeterminado de `stop` (10 s), el JobManager y LocalStack terminaron con código 137 (SIGKILL). El plazo de 30 s recomendado para Flink no se probó.

**Detener antes de cerrar Docker Desktop.** Si Docker se cierra con el laboratorio en marcha, al volver a abrirlo el daemon reinicia `ingest-consumer` y `mv-refresh` (política `on-failure`) sin sus dependencias: no escriben datos, pero reintentan hasta agotar sus 5 reinicios. Un `stop` explícito lo evita.

### 16.2 Limitaciones

- **Solo laboratorio local.** La arquitectura AWS se validó estáticamente; no hay pruebas de despliegue, permisos efectivos ni rendimiento en AWS.
- **Emulador.** LocalStack no reproduce cuotas, latencias ni comportamiento de escalado de AWS; las cifras de lag, latencia y limitación de cupo no se extrapolan. `MillisBehindLatest` y `ApproximateArrivalTimestamp` provienen del emulador; Iterator Age de CloudWatch no está disponible.
- **Persistencia y alta disponibilidad.** `PERSISTENCE=0`, un único TaskManager y JobManager sin HA.
- **Watermark tras restaurar.** No forma parte del checkpoint; en producción puede generar agregados parciales hasta que vuelve a avanzar; la conciliación los informa como `SPLIT` o, si hay diferencias, como `MISMATCH`.
- **Deduplicación.** Flink deduplica dentro de un horizonte de 24 h en tiempo de procesamiento; PostgreSQL, sin vencimiento. No hay exactly-once global entre ramas.
- **Importes.** `transaction_metrics` guarda importes y promedios como `double`; la conciliación redondea a centavos antes de comparar. El redondeo de valores en el límite (por ejemplo, un promedio de 1896.195) depende de la representación binaria y se documenta en el DAAT.
- **Snapshots de Iceberg.** El sink confirma snapshots también en checkpoints sin filas nuevas; no afecta los resultados, pero aumenta la metadata.
- **Medidas sintéticas.** `end_to_end_latency_seconds` incluye el atraso deliberado de los eventos de prueba.
- **Artefactos.** El JAR no es reproducible byte a byte entre compilaciones (mismo tamaño, hash distinto).
- **Alcance de las pruebas.** Distribución entre dos shards con `--partition-key transaction_id`; la concentración en un shard está disponible en el productor, pero no se ejecutó una prueba de saturación. El consumidor no ordena shards padre e hijo tras un resharding, que no se usa en el laboratorio.
- **DDL Iceberg.** Los scripts de `sql/iceberg/` son documentales y no se ejecutaron.

## 17. Documentación complementaria

| Documento | Contenido |
|---|---|
| [docs/HISTORIAL_CAPSTONE.md](docs/HISTORIAL_CAPSTONE.md) | Desarrollo cronológico del Capstone: laboratorios gen3 a gen6, incidencias (colisión de UID, classloader del driver JDBC, defectos corregidos durante la corrida), decisiones, resultados intermedios y procedimientos históricos |
| [README_PREENTREGAS.md](README_PREENTREGAS.md) | Arquitecturas, procedimientos y evidencias de las seis pre-entregas, con rutas y comandos de cada etapa |
| DAAT (`Gabriela_Baruzzo_Capstone_RealTime.pdf`) | Documento de arquitectura y auditoría técnica: diagramas, configuración crítica, análisis de fallos, trade-offs y plan de migración a AWS. Se presenta como PDF separado del repositorio |
