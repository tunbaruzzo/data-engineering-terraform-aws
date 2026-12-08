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

## Operación del laboratorio local

### Qué es un laboratorio y por qué se aísla

Cada laboratorio es un proyecto Docker Compose independiente
(nombre, volúmenes, red y puertos propios) con su directorio
privado de ejecución en
`%LOCALAPPDATA%\DataEngineering\capstone-runs\<proyecto>`,
fuera del repositorio, donde quedan estados, planes y registros.

LocalStack se ejecuta con `PERSISTENCE=0`: después de un apagado
no se asume que los recursos sigan existiendo. Por eso cada
reconstrucción usa un proyecto nuevo, sin reutilizar estados,
catálogos JDBC ni checkpoints de generaciones anteriores, que
se conservan intactas.

### Secuencia operativa

Los scripts de `scripts/` encadenan las protecciones necesarias:
credenciales ficticias, endpoints explícitos de loopback,
eliminación de perfiles y endpoints AWS heredados, verificación
de proyecto, puertos y volúmenes, y planes Terraform auditados
antes de aplicarlos. Se ejecutan desde PowerShell 5.1 en la raíz
del repositorio, con el entorno virtual `.venv` disponible.

| Paso | Script | Qué hace | Estado |
|---|---|---|---|
| 1 | `Initialize-CapstoneSession.ps1` | Configura solo la sesión PowerShell actual: credenciales `test`, endpoints `127.0.0.1:<puerto>` y variables del proyecto. No inicia servicios ni ejecuta Terraform. | Validado en laboratorios del Capstone |
| 2 | `Start-CapstoneBootstrap.ps1` | Verifica que el proyecto sea nuevo, inicia LocalStack, audita el override de tflocal y crea el bucket del backend remoto (4 recursos) con un plan guardado. | Validado; reproducido en gen3 |
| 3 | `Deploy-CapstoneInfrastructure.ps1 -Mode Deploy` | Genera y audita el override, inicializa el backend S3, valida, planifica y aplica exactamente el plan auditado (25 recursos, solo creaciones), verifica por API y comprueba idempotencia. `-Mode Inspect` solo lee el estado existente. | Validado; reproducido en gen3 |
| 4 | `docker compose up -d --no-recreate postgres checkpoint-init jobmanager taskmanager` | Inicia PostgreSQL (esquema y roles por scripts de inicialización), el preparador de permisos de checkpoints, JobManager y TaskManager. `--no-recreate` evita recrear LocalStack, que perdería sus recursos con `PERSISTENCE=0`. | Servicios iniciados y verificados en gen3; procesamiento pendiente |
| 5 | `Submit-CapstoneFlinkJob.ps1` | Envía el job Java con controles de aislamiento, ARN tomado del estado remoto y contrastado con el stream, prevención de jobs duplicados y registro operativo. | Modo Plan verificado en gen3; submit real pendiente |

El paso 4 se ejecuta en una sesión inicializada con el paso 1
para el mismo laboratorio, por ejemplo:

```powershell
.\scripts\Initialize-CapstoneSession.ps1 -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
docker compose -f docker-compose.yml -p data-engineering-capstone-gen3 up -d --no-recreate postgres checkpoint-init jobmanager taskmanager
```

Ejemplo para un laboratorio `data-engineering-capstone-gen3`:

```powershell
.\scripts\Start-CapstoneBootstrap.ps1 -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
.\scripts\Deploy-CapstoneInfrastructure.ps1 -Mode Deploy -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
```

Los scripts deben invocarse sin redirigir stderr (`2>&1`):
en PowerShell 5.1 esa redirección convierte las advertencias
que tflocal escribe en stderr en errores terminantes.

`terraform/environments/local/backend.local.hcl` corresponde a la
inicialización manual con el puerto 4566. Los scripts generan su
propia configuración de backend para el puerto de cada laboratorio
dentro del directorio privado de ejecución.

### Submit controlado del job Flink

`scripts/Submit-CapstoneFlinkJob.ps1` tiene dos modos:

- **Plan** (predeterminado): simulación estrictamente de solo
  lectura. No es un `terraform plan`: no compila, no envía jobs
  ni crea archivos. Muestra cada control superado y el primer
  bloqueo encontrado.
- **Submit**: copia temporalmente el JAR al JobManager, verifica
  su SHA256 y ejecuta `flink run` en modo detached. Captura el
  JobID, espera el estado RUNNING y deja un registro sin secretos
  en `capstone-runs\<proyecto>\flink-submits\`.

Por qué estos controles:

- **Aislamiento:** contenedores identificados por etiquetas Compose
  (uno por servicio), puertos publicados del laboratorio elegido y
  variables de JobManager y TaskManager verificadas sin exponer
  secretos.
- **ARN verificable:** se obtiene de los outputs del estado remoto y
  se contrasta con el stream local y con la cuenta informada por STS
  local; no se asume un identificador de cuenta fijo.
- **Idempotencia:** si ya existe un job activo con procedencia,
  artefacto y configuración verificados, no se reenvía; ante jobs
  sin procedencia, duplicados o estados desconocidos, aborta. Nunca
  cancela jobs. Un mutex por laboratorio evita ejecuciones
  concurrentes del script en el mismo host (no protege frente a
  submits externos realizados directamente contra Flink).
- **Intención previa:** antes de cualquier operación externa se
  persiste un registro de intención; ver "Registro de intención y
  primer submit real" más abajo.
- **Incertidumbre:** si el submit queda ambiguo (timeout o sin
  JobID), se registra `SUBMIT_AMBIGUOUS`, se conserva la copia
  temporal y se bloquean nuevos submits hasta registrar una
  resolución explícita (`resolution-<registro>.json` con
  `decision`, `resolvedBy`, `verified` y `utc`), después de
  inspeccionar Flink y sus logs.
- **Restauración:** `-RestoreFromCheckpoint` acepta solo rutas
  `/opt/flink/checkpoints/<jobId>/chk-<n>` con metadatos legibles;
  usa el modo `no_claim` y no habilita `allowNonRestoredState`.

```powershell
.\scripts\Initialize-CapstoneSession.ps1 -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
.\scripts\Submit-CapstoneFlinkJob.ps1 -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
```

Pruebas del script, en `tests/submit/` (no inician servicios ni envían jobs):

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File tests\submit\Test-SubmitFlinkJobNegative.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File tests\submit\Test-SubmitFlinkJobLock.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File tests\submit\Test-SubmitFlinkJobAmbiguity.ps1
```

Estas pruebas validan rechazos y controles internos; no sustituyen
la ejecución funcional del submit contra un laboratorio en marcha.

### Reconstrucción gen3 (8 de diciembre de 2026)

Qué se hizo: se reconstruyó el laboratorio completo en un proyecto
nuevo, `data-engineering-capstone-gen3` (LocalStack 4570,
PostgreSQL 5435, Flink UI 8083), sin reutilizar estados, volúmenes,
catálogos ni checkpoints de generaciones anteriores, que se
conservan.

Por qué: con `PERSISTENCE=0` no puede asumirse que los recursos
de laboratorios anteriores sigan existiendo tras un apagado, y el
nuevo prefijo de Firehose debía quedar aplicado desde el inicio.

Resultados comprobados:

| Componente | Resultado | Evidencia |
|---|---|---|
| Bootstrap del backend | 4/4 recursos; versionado, AES256 y bloqueo público | Plan SHA256 `55E4BF81…D75F` |
| Infraestructura modular | 25/25 recursos; plan auditado con 25 creaciones, 0 modificaciones y 0 eliminaciones; override con 110 URLs, todas locales | Plan SHA256 `63512FEE…9B89`; estado remoto serial 2, SHA256 `CAEB1AF7…F258`, respaldado |
| Idempotencia | Plan posterior sin cambios | Salida del script de despliegue |
| Kinesis | ACTIVE, 2 shards abiertos que cubren todo el rango de hash, retención 24 h | Consulta API local |
| Firehose | ACTIVE, origen en el stream, destino `lakehouse` con prefijo `bronze/ingesta/` | Consulta API local (solo configuración) |
| Red e IAM | VPC con 2 subredes privadas, endpoint S3 de tipo Gateway, sin Internet Gateway; 3 roles, 2 políticas y 2 alarmas | Consulta API local |
| PostgreSQL 16.16 | Saludable; 8 roles (4 con login, ninguno superusuario), 3 tablas y la vista materializada en `analytics`, sin errores de inicialización | Consultas de catálogo y logs |
| Flink 1.20.5 | JobManager y TaskManager activos; 2 slots libres; 0 jobs; checkpoints `filesystem` en `file:///opt/flink/checkpoints`, retención al cancelar, reinicio fixed-delay (3 intentos, 10 s); volumen `flink:flink 770` y escribible por `flink` | API REST y configuración efectiva |
| Submit en modo Plan | 13 controles superados, sin bloqueos y sin escrituras | Salida del script |

Qué todavía no está validado: la entrega de eventos nuevos a
Bronze en gen3 (solo se verificó la configuración de Firehose),
el procesamiento del job Flink, los checkpoints del job, la
persistencia en Iceberg y PostgreSQL, y el procesamiento integral
del pipeline. El submit y el primer checkpoint se registran en la
sección siguiente.

### Registro de intención y primer submit real (8 de diciembre de 2026)

**Qué hacemos.** Antes de copiar el JAR al JobManager o ejecutar
`flink run`, el script persiste
`capstone-runs\<proyecto>\flink-submits\intent-<utc>-<intentId>.json`.
Ese registro identifica el laboratorio (proyecto, puertos e IDs de
contenedores), el artefacto (SHA256 y tamaño), el ARN del stream,
la configuración del job y su huella, el estado Terraform (bucket,
clave, lineage y serial) y la ruta temporal prevista
`/tmp/capstone-submit-<sha16>-<intentId>.jar`. No contiene
secretos. Cada resultado final (`submit-*.json`) referencia el
`intentId`.

**Por qué.** Si la ventana se cierra, el proceso se termina o se
interrumpe con Ctrl+C entre el submit y su registro, antes no
quedaba rastro: un submit posterior podía duplicar el job si
Flink todavía no lo mostraba. Ahora una intención sin resultado
concluyente bloquea Plan y Submit aunque no haya jobs visibles,
y la copia temporal queda asociada a su intención por el nombre.

**Cómo.** La escritura usa un archivo `.partial` creado con
`CreateNew` (nunca sobrescribe), `Flush(true)` hacia el disco,
renombrado sin sobrescritura y relectura verificada. Si algo
falla, el script aborta antes de cualquier operación externa.
Bloquean una intención sin resultado, un `SUBMIT_AMBIGUOUS` sin
resolución, un `.partial` remanente, registros corruptos o
inconsistentes y más de un resultado por intención. Cierran la
intención un JobID confirmado o un fallo comprobado antes del
comando remoto (`ABORTED_BEFORE_SUBMIT`). Nada se resuelve de
forma automática: la resolución manual
(`resolution-<archivo>.json`) exige `decision`, `resolvedBy`,
`verified` y `utc`, y los registros originales se conservan. Los
modos Plan y Submit informan las copias `/tmp/capstone-submit-*.jar`
que encuentren en el JobManager y su intención, sin eliminarlas.

Limitación: el flush protege frente a la terminación del proceso;
ante cortes de energía o caídas del sistema, la durabilidad final
depende del sistema de archivos, la caché del disco y el hardware.
Un renombrado perdido deja un `.partial`, que bloquea.

**Procedimiento ejecutado** (sesión inicializada para gen3; sin
`-Build`, con la configuración REST por defecto):

```powershell
.\scripts\Submit-CapstoneFlinkJob.ps1 -Mode Plan -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
.\scripts\Submit-CapstoneFlinkJob.ps1 -Mode Submit -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083 -TimeoutSeconds 300
```

Validación del checkpoint, de solo lectura, con la API REST de
Flink 1.20 (`GET /jobs/:jobid/checkpoints`): se considera válido
solo un checkpoint con estado `COMPLETED`, no uno iniciado. Los
metadatos se comprueban en el volumen sin modificarlos.

Prueba de idempotencia: con el job RUNNING, se repite el mismo
comando en modo Submit. El resultado esperado es `SIN REENVIO`,
con un registro `ALREADY_ACTIVE_VERIFIED`, sin nuevas intenciones,
copias ni jobs.

Resultados comprobados:

| Control | Resultado |
|---|---|
| Pruebas del script | Intenciones y submits ambiguos 35/35; negativas 20/20; exclusión mutua 5/5; parser de PowerShell 5.1 sin errores |
| Modo Plan | 14 controles superados; 0 copias temporales, 0 intenciones pendientes, 0 jobs, 2/2 slots; sin escrituras |
| Submit | Intención persistida antes de la copia; SHA256 de la copia igual al del JAR (`f5b37b09…be5b`); JobID `362d87f83680ff11fb4b86498d57243d`; RUNNING con los 4 vértices; único job activo; resultado `SUBMIT_RUNNING` asociado a la intención; copia temporal retirada; sin error por el tamaño del JAR (162383354 bytes) |
| Primer checkpoint | chk-1 `COMPLETED` en 112 ms, 5572 bytes de estado, 0 fallidos; modo `exactly_once`, intervalo 60 s, timeout 120 s, externalización sin borrado al cancelar; `_metadata` (8542 bytes) visible desde JobManager y TaskManager; 0 excepciones |
| Idempotencia | Segunda invocación: `ALREADY_ACTIVE_VERIFIED`; mismo JobID; un único job activo |

Evidencia: registros en `flink-submits\` y respuestas REST de
Flink guardadas en `capstone-runs\data-engineering-capstone-gen3\evidence-b3\`,
fuera del repositorio; capturas intermedias 05o–05t propuestas en
`CHECKLIST_FINAL.md`.

Limitaciones: el checkpoint se completó en reposo, sin eventos.
Valida el mecanismo de checkpointing y el almacenamiento
persistente, pero no el procesamiento, la consistencia, la
escritura en Iceberg ni la recuperación desde checkpoint, que
siguen pendientes. La idempotencia protege frente a ejecuciones
del script, no frente a submits externos hechos directamente
contra Flink.

### Productor consolidado del Capstone

**Qué hace.** `producer/capstone_producer.py` genera lotes
deterministas de transacciones `PURCHASE` y `REFUND` y, cuando se
autoriza, los publica en el Kinesis de un laboratorio LocalStack.
Un mismo lote alimenta las tres ramas del pipeline (Bronze, Flink
e Iceberg, PostgreSQL).

**Por qué existe.** Los productores anteriores se conservan como
históricos, pero no sirven para el Capstone: `producer_flink.py`
publica en AWS real con un perfil, y los de prueba tienen el
puerto 4566 fijo. Además, la validación de deduplicación,
ventanas, tardíos e inválidos necesita casos controlados y
reproducibles. El productor reutiliza `validate_event`, el mismo
contrato que aplica el consumidor PostgreSQL, y agrega el formato
UUID de `transaction_id` que el consumidor exige al persistir.

**Casos que genera:**

| Caso | Qué produce |
|---|---|
| `valid` | Transacción válida con UUID determinista; proporción de reembolsos configurable |
| `duplicate` | Copia exacta (mismo `transaction_id` y contenido), posterior al original |
| `out_of_order` | Event time anterior al máximo previo, dentro del límite de desorden |
| `late` | Event time cuya ventana ya cerró: máximo previo − watermark − ventana − margen |
| `invalid` | Siete tipos rotativos: JSON mal formado, campo faltante, tipo desconocido, importe negativo, timestamp sin zona, id no UUID, moneda distinta |

**Cómo se ejecuta.** Generar y validar sin red (no publica, no
consulta Docker ni AWS):

```powershell
.\.venv\Scripts\python.exe -I -B producer\capstone_producer.py generate --count 40 --seed 2026 --base-time 2026-12-08T12:00:00+00:00 --duplicates 4 --out-of-order 4 --late 3 --invalid 7
```

Con `--output <archivo>.jsonl` se guarda cada registro con su
caso, partition key y datos; el archivo debe ser nuevo. La
publicación usa el modo `publish` con `--project`,
`--localstack-port`, `--confirm-publish` y `--publish-log`, y
exige además `--allow-invalid` si el lote contiene inválidos.

**Configuración relevante:**

| Parámetro | Uso |
|---|---|
| `--seed`, `--base-time` | Reproducibilidad: los mismos valores generan el mismo lote |
| `--count`, `--interval-ms`, `--send-interval-ms` | Volumen, separación de tiempos de evento y pausa entre envíos |
| `--refund-ratio` | Proporción de `REFUND` |
| `--duplicates`, `--out-of-order`, `--late`, `--invalid` | Cantidad de cada caso controlado |
| `--window-seconds`, `--watermark-seconds`, `--late-margin-seconds` | Parámetros temporales; deben coincidir con los definitivos del job Flink |
| `--partition-key` | `transaction_id` (reparto entre shards), `user_id` o `fixed` (concentración en un shard) |

**Aislamiento en `publish`.** El endpoint se construye como
`http://127.0.0.1:<puerto>`: no se acepta un endpoint libre. Se
rechazan proyectos históricos protegidos, perfiles y tokens AWS
heredados, credenciales no ficticias y región o
`AWS_ENDPOINT_URL*` discordantes. Se anulan los archivos AWS del
usuario, los proxies y la metadata EC2. Se exige un único
contenedor LocalStack del proyecto, saludable y publicado en ese
puerto, y la cuenta STS local `000000000000`. No hay reintentos
automáticos: ante un error, la publicación se detiene y el
registro indica qué se envió.

**Resultados comprobados.** `tests/test_capstone_producer.py`
20/20, sin red; la regresión del contrato
(`tests/test_producer_flink.py`) también pasa. El modo `generate`
produjo un lote de 58 registros sin inconsistencias. No se
publicaron eventos: el stream de gen3 se mantiene vacío hasta que
el procesamiento de Flink y el consumidor puedan validar los
resultados.

```powershell
.\.venv\Scripts\python.exe -B -m unittest discover -s tests -p "test_capstone_producer.py" -v
```

**Limitaciones.** La publicación todavía no se ejercitó. El
reparto por shard es una estimación por MD5 que supone 2 shards de
rango uniforme. La tardanza se calcula sobre la secuencia del
lote; en Flink depende además del watermark mínimo entre shards y
de la idleness. Los parámetros temporales son provisorios. Los
inválidos no deben publicarse hasta que Flink y el consumidor los
traten: hoy un JSON mal formado provoca una excepción en el parser
del job.

### Procesamiento Flink: contrato, event time y deduplicación

Este bloque prepara el job Java para recibir el lote controlado del
productor sin fallar y con una semántica temporal explícita. El
código está compilado y probado con pruebas unitarias; todavía no
se ejecutó en gen3 (ver "Reemplazo del job en gen3" al final de
esta sección).

**Topología.**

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

**Contrato.** `EventContract.java` replica `validate_event` del
productor más el control de UUID: exactamente seis campos
(`transaction_id`, `user_id`, `event_type`, `amount`, `currency`,
`timestamp`), tipos y montos permitidos, moneda `ARS` y timestamp
ISO 8601 con offset cero. El parser no lanza excepciones: cada
evento inválido sale con un motivo explícito (`malformed_json`,
`field_set_mismatch`, `unknown_event_type`, `amount_out_of_range`,
`timestamp_not_utc`, `invalid_transaction_id`, entre otros) y el
payload original. Una prueba Java clasifica una muestra real del
productor (46 registros, 7 inválidos) igual que la validación
Python.

**Watermarks por shard.** Antes, la fuente usaba
`noWatermarks()` y la estrategia se aplicaba después del parseo,
con un único generador para ambos shards. Ahora la estrategia se
pasa a `fromSource`. El lector del conector
`flink-connector-aws-kinesis-streams` 5.1.0-1.20 mantiene una
salida de watermark por shard; el watermark del operador es el
mínimo entre los shards activos. Solo los eventos válidos
adelantan el watermark: un timestamp inválido no puede cerrar
ventanas. Un shard sin datos durante 30 s se marca como inactivo y
deja de frenar el avance. Si ese shard vuelve con eventos
antiguos, el watermark combinado no retrocede: los eventos cuya
ventana ya cerró se clasifican como tardíos, y el shard vuelve a
contar en el mínimo cuando su propio watermark alcanza a los demás.
Un shard que nunca emitió no participa del mínimo.

**Tardíos.** Un evento es tardío cuando el fin de su ventana
(menos 1 ms) más el allowed lateness es menor o igual que el
watermark actual. Es la misma regla que aplica el operador de
ventanas. La clasificación se hace en la deduplicación, para que
el tardío conserve su motivo y su payload. `sideOutputLateData`
queda como respaldo para el caso en que el watermark avance entre
ambos operadores (solo posible con paralelismo mayor que 1). Con
allowed lateness 0 no hay reemisión de ventanas.

**Deduplicación.** Antes de agregar, el flujo se particiona por
`transaction_id` y un `ValueState` registra los identificadores
vistos. Se conserva el primer evento; los duplicados se cuentan y
se descartan sin llegar a los agregados ni a la cuarentena de
tardíos. El estado tiene un TTL de 24 h, igual a la retención del
stream: un duplicado no puede reaparecer en Kinesis después de que
el original expiró. Límites:

- El TTL corre en tiempo de procesamiento y se renueva al crear o
  escribir el estado (`OnCreateAndWrite`); un valor vencido no se
  devuelve (`NeverReturnExpired`).
- Un replay sin restaurar checkpoint o savepoint pierde el
  historial y vuelve a aceptar los eventos.
- La deduplicación cubre duplicados de origen; la consistencia ante
  fallos depende de los checkpoints y del commit transaccional de
  Iceberg, que se validarán en 1.7.

**Cuarentena en Iceberg.** Los tardíos y los inválidos se guardan
en dos tablas con el mismo esquema, `late_events` e
`invalid_events`. Se usan dos tablas para conservar el nombre
`late_events` que exige el checklist. Ambas se particionan por
`day(processed_at)`.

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

**Métricas.** Contadores Flink `validEvents`, `invalidEvents`,
`duplicateEventsDiscarded` y `lateEvents`, visibles en la Web UI y
en la API REST.

**Configuración.** `JobSettings.java` lee variables opcionales;
vacías, rigen los valores por defecto. Compose las pasa a ambos
servicios Flink y `.env.example` las documenta comentadas. Se leen
al ejecutar `flink run`: un cambio exige recrear el JobManager y
reenviar el job.

| Variable | Por defecto | Uso |
|---|---|---|
| `FLINK_WINDOW_SECONDS` | 60 | Ventana tumbling |
| `FLINK_WATERMARK_SECONDS` | 10 | Desorden tolerado |
| `FLINK_IDLENESS_SECONDS` | 30 | Inactividad de un shard |
| `FLINK_ALLOWED_LATENESS_SECONDS` | 0 | Tolerancia después del cierre |
| `FLINK_DEDUP_TTL_HOURS` | 24 | Horizonte de deduplicación |
| `FLINK_CHECKPOINT_INTERVAL_SECONDS` | 60 | Intervalo de checkpoints |
| `FLINK_LATE_TABLE` | `late_events` | Tabla de tardíos |
| `FLINK_INVALID_TABLE` | `invalid_events` | Tabla de inválidos |

Las ventanas y los timestamps se expresan en UTC. El paralelismo
(1) y el backend de estado (HashMap) no cambiaron.

**Reproducibilidad.**

```powershell
cd flink-app
mvn -B test      # 17 pruebas: contrato, watermarks, deduplicación, tardíos, TTL y cuarentena
mvn -B package   # genera target/lakehouse-local.jar (no se versiona)
```

**Resultados comprobados.** `mvn test` 17/17. `mvn package`
generó un JAR de 162403411 bytes sin clases de prueba. El JAR
anterior se respaldó fuera del repositorio.

**Compatibilidad y limitaciones.** El JAR nuevo no puede restaurar
los checkpoints del job anterior: cambió el tipo de salida de la
fuente y el estado de la ventana. Como el stream de gen3 está
vacío, el reemplazo previsto es cancelar el job y hacer un submit
nuevo sin restaurar. Los inválidos cuentan como actividad para la
idleness. Un evento válido con fecha futura adelanta el watermark,
porque el contrato no limita el event time.

**Reemplazo del job en gen3 (primer intento).** Motivo: la nueva
topología cambia el tipo de salida de la fuente y el estado de la
ventana, así que no puede restaurar el estado anterior. Como el
stream estaba vacío, se decidió cancelar el job y enviar el nuevo
JAR sin restaurar. Resultado:

- El job anterior quedó `CANCELED` y conserva su último checkpoint,
  `chk-42`, con `_metadata` en el volumen.
- El submit nuevo falló en el cliente, al construir el grafo y
  antes de crear un job: el sink de métricas recibió
  `uidSuffix("transaction-metrics")`, que Iceberg 1.10.1 usa como
  UID del sink y que choca con el UID de la ventana.
- El script registró `SUBMIT_AMBIGUOUS`, conservó la copia temporal
  y no reenvió.
- Antes del fallo, el job alcanzó a crear las tablas vacías
  `late_events` e `invalid_events`; `transaction_metrics` no cambió.

Las pruebas unitarias no detectaron el problema porque no construyen
el grafo completo.

**Corrección y segundo intento.** Los sinks pasaron a usar los UID
`transaction-metrics-sink`, `late-events-sink` e
`invalid-events-sink`. Con el intento fallido resuelto manualmente,
el JAR corregido (SHA256 `e7d8a9f8…ae1ff3`) arrancó como job
`31c63d44fb53b281abcb58d84fdcce68`.

- El job está RUNNING, con los tres sinks y la configuración
  acordada.
- Los checkpoints se completan en reposo.
- Las métricas nuevas están disponibles, en 0.

En el arranque, el sink de `late_events` no encontró el driver
JDBC de PostgreSQL y Flink reinició el job automáticamente. El
driver viaja dentro del JAR de la aplicación, y en un clúster de
sesión que ya ejecutó otro job el registro de `DriverManager` queda
asociado al classloader anterior. Se resolvió ubicando el driver
en `/opt/flink/lib`; ver la sección siguiente.

Este arranque valida la topología y el checkpointing en reposo. No
valida todavía el procesamiento de eventos, la deduplicación, la
clasificación de tardíos ni la consistencia entre ramas.

### Imagen Flink del laboratorio y estrategia de reinicio

**Qué hacemos.** JobManager y TaskManager usan la imagen
`data-engineering-capstone-flink:1.20.5-pg42.7.8`, construida
desde `docker/flink/Dockerfile`. Es la imagen oficial
`flink:1.20.5-scala_2.12-java11`, fijada por digest, más el driver
JDBC de PostgreSQL 42.7.8 en `/opt/flink/lib`.

- **Driver.** Se descarga de Maven Central durante la construcción,
  con `ADD --checksum` (SHA256 fijo `2a32a9dc…ab7c7`), y queda
  con permisos de lectura para el usuario `flink`.
- **`pom.xml`.** Declara el driver como `provided`: el JAR del job
  ya no lo incluye.
- **Resto de la imagen.** Usuario, entrypoint y configuración de
  la imagen base no cambian.

**Por qué.** El catálogo Iceberg usa `DriverManager`. Si el driver
viaja en el JAR del job, en un clúster de sesión queda registrado
con el classloader del primer job, y los siguientes pueden fallar
con `No suitable driver found`. Flink recomienda cargar los drivers
JDBC desde `lib/`
([classloading](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/debugging/debugging_classloading/)).

**Estrategia de reinicio.** Se definió una sola vez, en el
JobManager, y el job no la sobrescribe por código:

- `exponential-delay`, de 5 s a 60 s.
- Multiplicador 2.0 y jitter 0.1.
- Hasta 5 reintentos consecutivos; si se agotan, el job pasa a
  FAILED.
- Tras 5 min sin fallas, el backoff y el contador de reintentos
  vuelven a su valor inicial.

A diferencia del `fixed-delay` anterior (3 intentos en total), no
agota un cupo fijo de reinicios a lo largo de la vida del job:
solo falla ante 5 fallas seguidas sin un período estable
([recuperación ante fallas](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/task_failure_recovery/)).

**Cómo se reproduce desde un clon limpio.** No hace falta copiar
dependencias al host: `up` construye la imagen si no existe.

```powershell
.\scripts\Initialize-CapstoneSession.ps1 -ProjectName <proyecto> -LocalStackPort <puerto> -PostgresHostPort <puerto> -FlinkUiPort <puerto>
docker compose build jobmanager taskmanager
docker compose up -d
```

Para reemplazar solo los servicios Flink de un laboratorio existente
sin tocar sus dependencias:

```powershell
docker compose up -d --no-deps --no-build --pull never --force-recreate jobmanager taskmanager
```

**Resultados comprobados en gen3.**

- Se recrearon solo el JobManager y el TaskManager. LocalStack,
  PostgreSQL y los checkpoints anteriores se conservaron.
- Hay un solo driver en cada contenedor, con el SHA256 esperado y
  legible por `flink`.
- La estrategia de reinicio aparece en la configuración efectiva
  del JobManager.

**Regresión del classloader.** El primer job sobre la JVM nueva
arrancó sin errores. Se canceló y se envió de nuevo el mismo JAR
sobre la **misma JVM** del TaskManager (mismo ResourceID y mismo
arranque del proceso): la condición que había originado el fallo.

- El segundo job (`5c476467cc247c9f67f391d8c8654b26`) quedó
  RUNNING, con su primer checkpoint completado.
- 0 excepciones, 0 reinicios y 0 errores JDBC.
- La invocación idempotente del submit no lo duplicó.

Esto valida el arranque y el checkpointing en reposo. El
procesamiento de eventos sigue pendiente.

### Estado vigente del Capstone

La tabla de la sección "Estado de implementación" refleja el
cierre de la consolidación del repositorio y se conserva como
registro. El estado vigente es el siguiente:

| Componente | Estado vigente |
|---|---|
| Entorno modular Terraform LocalStack | ✅ Validado en laboratorios del Capstone y reproducido en gen3 (25 recursos, idempotencia); auditoría integral pendiente |
| Backend remoto y bootstrap | ✅ Validado y reproducido en gen3; `tflocal apply` literal desde clon limpio pendiente |
| Docker Compose | 🔄 Servicios de gen3 iniciados con checkpoints persistentes y parametrización de Flink; primer checkpoint del job escrito en el volumen; procesamiento pendiente |
| Firehose en el entorno local modular | ✅ Entrega a Bronze validada en un laboratorio de reconstrucción anterior; en gen3 solo se verificó la configuración (`bronze/ingesta/`) |
| Submit automatizado del job Flink | ✅ Submit real en gen3: job RUNNING, primer checkpoint completado en reposo e idempotencia comprobada; compilación integrada y recuperación desde checkpoint pendientes |
| Productor consolidado | 🔄 Implementado y probado sin red (casos controlados, reproducible, aislamiento); publicación pendiente |
| Procesamiento Flink (contrato, watermarks por shard, deduplicación, cuarentena) | 🔄 Compilado y probado (17/17); job en gen3 con imagen Flink propia (driver JDBC en `lib/`), checkpoints en reposo y regresión del classloader superada; validación con eventos pendiente |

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