# Data Engineering — Real-Time Lakehouse Capstone

## Objetivo

Implementar una arquitectura de procesamiento de datos
en tiempo real, reproducible y auditable, integrando
infraestructura como código, procesamiento streaming,
persistencia analítica y validación de consistencia.

## Arquitectura objetivo

La arquitectura utiliza un mismo stream de Amazon Kinesis
como fuente de tres caminos de procesamiento independientes:

- Procesamiento histórico mediante Apache Flink e Iceberg.
- Persistencia analítica mediante un consumidor idempotente
  y PostgreSQL.
- Persistencia de datos crudos mediante Amazon Data Firehose.

DuckDB permite consultar y conciliar los resultados de
las ramas analíticas histórica y caliente.

```mermaid
flowchart TD
    P[Productor de eventos sintéticos] --> K[Amazon Kinesis]

    K --> F[Apache Flink]
    F --> ET[Event Time y Watermarks]
    ET --> I[Apache Iceberg sobre S3]

    K --> C[Consumidor idempotente]
    C --> PG[PostgreSQL]
    PG --> MV[Vista materializada]

    K --> FH[Amazon Data Firehose]
    FH --> RAW[S3 - Datos crudos]

    I --> D[DuckDB]
    MV --> D

    D --> V[Validación de consistencia]
```

El diagrama representa la arquitectura objetivo del
Capstone, incluyendo componentes pendientes de
implementación y validación integral.

## Tecnologías

| Tecnología | Responsabilidad |
|---|---|
| Terraform | Infraestructura como código. |
| Docker Compose | Orquestación de servicios locales. |
| LocalStack | Emulación local de servicios AWS. |
| Amazon Kinesis | Distribución de eventos en tiempo real. |
| Amazon Data Firehose | Persistencia de datos crudos. |
| Apache Flink | Procesamiento streaming y Event Time. |
| Apache Iceberg | Almacenamiento analítico histórico. |
| Amazon S3 | Persistencia de datos y metadatos. |
| PostgreSQL | Persistencia y consulta analítica caliente. |
| DuckDB | Consulta integrada y conciliación de datos. |

## Arquitectura objetivo en AWS

La arquitectura contempla una estrategia de migración
desde el laboratorio local hacia servicios administrados
de AWS.

| Componente local | Equivalente en AWS |
|---|---|
| Kinesis en LocalStack | Amazon Kinesis Data Streams |
| Firehose en LocalStack | Amazon Data Firehose |
| S3 en LocalStack | Amazon S3 |
| Apache Flink en contenedores | Amazon Managed Service for Apache Flink |
| Catálogo JDBC de Iceberg | AWS Glue Data Catalog |
| Consumidor Python y PostgreSQL | Amazon Redshift Serverless con Streaming Ingestion |

La migración requiere adaptar la configuración,
las credenciales, los catálogos y los mecanismos
de ingesta de cada componente.

Las definiciones Terraform de AWS se validarán sin
requerir el despliegue de recursos reales.

## Estructura del repositorio

| Directorio o archivo | Responsabilidad |
|---|---|
| `terraform/bootstrap/` | Inicialización de infraestructura de backend. |
| `terraform/environments/dev/` | Configuración de infraestructura AWS. |
| `terraform/modules/` | Módulos reutilizables de infraestructura. |
| `flink-app/` | Código fuente Java y configuración Maven de Apache Flink. |
| `ingest-consumer/` | Consumidor de eventos Kinesis hacia PostgreSQL. |
| `producer/` | Generación y publicación de eventos sintéticos. |
| `sql/iceberg/` | Definiciones SQL de tablas Iceberg. |
| `sql/postgres/` | Scripts auxiliares de inicialización PostgreSQL. |
| `sql/validation/` | Consultas de validación y consistencia. |
| `sql/preentrega06.sql` | Inicialización consolidada de PostgreSQL. |
| `app/` | Aplicaciones de consulta analítica y dependencias Python. |
| `scripts/` | Scripts de auditoría y validación. |
| `tests/` | Pruebas automatizadas y herramientas de prueba. |
| `evidencias/` | Evidencias históricas y futuras evidencias del Capstone. |
| `legacy/` | Implementaciones históricas de las pre-entregas. |

## Archivos principales

- `docker-compose.yml`: definición de servicios locales.
- `flink-app/pom.xml`: configuración de compilación Java.
- `flink-app/src/main/java/com/dataengineering/LakehouseJob.java`:
  aplicación de procesamiento streaming.
- `ingest-consumer/consumer_kinesis_postgres.py`:
  consumidor Kinesis hacia PostgreSQL.
- `app/query_iceberg.py`: consulta de datos históricos.
- `app/query_integrated.py`: consulta analítica integrada.
- `CHECKLIST_FINAL.md`: seguimiento de criterios de aceptación,
  controles técnicos y evidencias.

## Seguridad y control de costos

Los estados de Terraform, archivos de credenciales,
variables sensibles y artefactos compilados se excluyen
del control de versiones.

El entorno local debe operar exclusivamente contra
los servicios de LocalStack y los contenedores definidos
para el laboratorio.

Las definiciones de infraestructura AWS se mantienen
separadas del entorno local.

La arquitectura contempla la aplicación del principio
de mínimo privilegio tanto en las políticas IAM como
en los roles de PostgreSQL.

La validación de Terraform no implica el despliegue
de recursos en AWS.

## Configuración del backend Terraform

### Entorno local

El laboratorio utiliza un bucket S3 independiente para
almacenar el estado remoto, creado mediante
`terraform/bootstrap/local/`.

La configuración del backend se externaliza en
`terraform/environments/local/backend.local.hcl`.

Se utiliza bloqueo nativo S3 mediante `use_lockfile`.

El comando previsto de inicialización, una vez ejecutado
el bootstrap local, es:

```powershell
tflocal -chdir=terraform/environments/local init -backend-config=backend.local.hcl
```

Terraform se ejecuta desde el host mediante tflocal,
con credenciales ficticias y endpoints de LocalStack.

El endpoint configurable del provider está restringido
a la interfaz loopback 127.0.0.1. Los endpoints explícitos
del provider y los overrides de tflocal deben apuntar
al mismo laboratorio.

### Entorno AWS

El backend AWS utiliza configuración parcial para evitar
incorporar identificadores de cuenta fijos al código.

La plantilla `terraform/environments/dev/backend.dev.hcl.example`
debe copiarse como `backend.dev.hcl` y completarse con
el nombre del bucket obtenido del bootstrap y la región
correspondiente.

Para una futura inicialización autorizada en AWS:

```powershell
terraform -chdir=terraform/environments/dev init -backend-config=backend.dev.hcl -input=false
```

Se conserva el bloqueo histórico mediante DynamoDB,
aunque este mecanismo se encuentra deprecado.
Su migración a bloqueo nativo S3 queda fuera del
alcance del despliegue actual.

El Capstone no contempla operaciones de despliegue
contra AWS real ni migraciones de estados históricos.

## Estado de implementación

Los componentes provenientes de las pre-entregas
constituyen la base técnica del Capstone.

Su funcionamiento previo no sustituye las pruebas
de aceptación correspondientes al Proyecto Final.

| Componente | Estado |
|---|---|
| Reorganización del repositorio | ✅ Validación estructural completada |
| Módulos Terraform AWS | ✅ Implementación base existente |
| Entorno modular Terraform LocalStack | ⏳ Pendiente |
| Backend remoto y parametrización | 🔄 En curso |
| Docker Compose | ✅ Implementación base existente |
| Productor de eventos sintéticos | 🔄 En consolidación |
| Aplicación Java Flink | ✅ Implementación base existente |
| Event Time y Watermarks | ✅ Implementación base existente |
| Persistencia Iceberg | ✅ Implementación base existente |
| Consumidor idempotente PostgreSQL | ✅ Implementación base existente |
| Vista materializada PostgreSQL | ✅ Implementación base existente |
| Consulta integrada DuckDB | ✅ Implementación base existente |
| Contrato de eventos compartido | ⏳ Pendiente |
| Deduplicación en Flink | ⏳ Pendiente |
| Persistencia de eventos tardíos | ⏳ Pendiente |
| Firehose en el entorno local modular | ⏳ Pendiente |
| Conciliación integral de ventanas cerradas | ⏳ Pendiente |
| Auditoría de latencia y frescura | ⏳ Pendiente |
| Pruebas integrales de recuperación | ⏳ Pendiente |
| Análisis de distribución y Hot Shards | ⏳ Pendiente |
| Despliegue reproducible desde cero | ⏳ Pendiente |
| Validación integral de Terraform AWS | ⏳ Pendiente |
| Documento de Arquitectura y Auditoría Técnica | ⏳ Pendiente |

El seguimiento detallado de los criterios de aceptación
y sus evidencias se mantiene en:

[Checklist del Proyecto Final](CHECKLIST_FINAL.md)

## Evidencias

El directorio `evidencias/` conserva las evidencias
técnicas de las pre-entregas anteriores.

Las evidencias específicas del Capstone se organizarán
de manera independiente en:

`evidencias/proyecto-final/`

## Documentación histórica

La evolución técnica de las pre-entregas anteriores,
incluyendo sus arquitecturas, pruebas y evidencias,
se conserva en:

[Documentación de pre-entregas](README_PREENTREGAS.md)

Las rutas y comandos de esa documentación corresponden
a la estructura del repositorio utilizada en cada etapa
y no constituyen las instrucciones vigentes del Capstone.