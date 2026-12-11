# Historial técnico del Capstone — Real-Time Lakehouse

> **Documento histórico.** Registra, en orden de desarrollo, los laboratorios, reconstrucciones, incidencias, decisiones y resultados intermedios del proyecto final. Los comandos, proyectos Docker, puertos, rutas y cantidades corresponden a la etapa en que se ejecutaron y **no constituyen instrucciones vigentes**. Para comprender y reproducir el sistema actual, consultar el [README principal](../README.md).

## Cómo leer este documento

- **Origen.** Las secciones siguientes se trasladaron sin cambios de texto desde el `README.md` vigente hasta el commit `e972041`, durante la consolidación editorial de la documentación. Solo se ajustaron los enlaces relativos (por la ubicación en `docs/`) y se agregó un aviso antes de cada bloque de comandos.
- **Referencias internas.** Expresiones como "este README", "más abajo" o "la sección siguiente" se refieren a ese documento original. Los estados "pendiente" de cada sección reflejan el momento en que se escribieron; la columna "Superado en" de la cronología indica dónde se resolvieron.
- **Laboratorios.** Cada generación (gen3, gen4, gen5b, gen6) es un proyecto Docker Compose independiente. Con `PERSISTENCE=0` y sin HA de Flink, ninguno se reinició para continuar: cada etapa nueva se reconstruyó desde cero y las anteriores se conservaron sin modificar. Sus evidencias están fuera del repositorio, en el directorio privado de ejecución de cada laboratorio.
- **Pre-entregas.** La evolución de las seis pre-entregas está en [README_PREENTREGAS.md](../README_PREENTREGAS.md).
- **Checklist interno.** Las menciones a `CHECKLIST_FINAL.md` corresponden al seguimiento interno de requisitos y evidencias usado durante el desarrollo. Ese archivo dejó de publicarse en el repositorio vigente al cerrar el proyecto; sus versiones anteriores permanecen en el historial de Git. Los resultados y las evidencias que registraba se presentan en el [README](../README.md) y en el DAAT.

## Cronología resumida

| Fecha (2026) | Etapa | Laboratorio | Resultado | Commit | Superado en |
|---|---|---|---|---|---|
| 01/12 | Consolidación del repositorio y Terraform modular para LocalStack | — | Estructura `terraform/`, `flink-app/`, `legacy/`; backend parametrizado | `80f25f4` … `64d7ccb` | — |
| 05/12 | Despliegue local automatizado y prefijo Bronze | L4568, L4569 | 25/25 recursos, idempotencia; prefijo `bronze/ingesta/` | `203582d`, `18ab283` | — |
| 08/12 | Reconstrucción gen3, registro de intención y primer submit | gen3 (4570/5435/8083) | Job RUNNING, checkpoint en reposo, idempotencia del submit | `65264ae` | gen4 (procesamiento con eventos) |
| 08/12 | Procesamiento Flink (contrato, watermarks por shard, deduplicación, cuarentena) | gen3 | Colisión de UID corregida; `No suitable driver found` resuelto con el driver en `/opt/flink/lib` | `1a31033` | — |
| 08–09/12 | Consumidor continuo, contrato común y refresco de la vista | gen3 | Servicios saludables sin eventos; límite de cupo de GetRecords observado | `4dbfe37` | gen4 (ingesta real) |
| 09/12 | Primer lote integrado | gen4 (4571/5436/8084) | `lote-01` por fases: Bronze 60, PostgreSQL 49 + 7, Iceberg 44 + 3 + 7 | `492fca1` | gen5b (corrida definitiva) |
| 09/12 | Conciliación híbrida reproducible | gen4 | 5 grupos OK contra ambas ramas y el esperado | `5c4f4f8` | — |
| 09/12 | Recuperación, idempotencia, frescura y promedios | gen4 | Recuperación automática y manual de Flink; SIGKILL y replay del consumidor; 8 grupos OK | `bb36040` | — |
| 09/12 | Coherencia de la arquitectura AWS (1.4.C) | — (validación estática) | Modo AWS del job, artefacto JAR, IAM revisado, SPLIT y replay endurecido | `ae1ab8d` | — |
| 09–10/12 | Corrida definitiva 1.7 desde clon limpio | gen5b (4572/5437/8085) | 91 registros, 12 grupos OK, recuperación, replay, capturas 06a–06d | `918a55b`, `52119e0` (correcciones durante la corrida), `2720bb3` (registro) | — |
| 10/12 | Auxiliares de reproducibilidad y `-ApplyTool tflocal` | — (sin infraestructura) | Herramientas versionadas y probadas sin red | `523556b` | — |
| 10/12 | Prueba complementaria de reproducibilidad | gen6 (4573/5438/8086) | Secuencia versionada ejecutada de punta a punta; apagado ordenado | `7a95f33` | — |
| 10/12 | Correcciones posteriores y auditoría contra la consigna | — (sin infraestructura) | Publicación a AWS real retirada, auxiliares a `legacy/`, imagen PostgreSQL por digest; checklist consolidado | `4fda868`, `e972041` | — |

## Índice del contenido trasladado

- [Configuración del backend Terraform](#configuración-del-backend-terraform)
- [Operación del laboratorio local](#operación-del-laboratorio-local) — secuencia operativa de gen3, submit controlado, reconstrucción gen3, registro de intención, productor, procesamiento Flink, imagen Flink, rama analítica continua, primer lote en gen4, conciliación, recuperación, coherencia AWS, corrida 1.7, reproducción desde clon limpio (versión previa), gen6 y estado vigente anterior.
- [Estado de implementación](#estado-de-implementación) — tabla de la consolidación estructural (01/12).
- [Evidencias](#evidencias) y [Documentación histórica](#documentación-histórica) — secciones finales del README anterior.
- [Apéndice A — Presentación del README anterior a la consolidación](#apéndice-a--presentación-del-readme-anterior-a-la-consolidación)

---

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\scripts\Initialize-CapstoneSession.ps1 -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
docker compose -f docker-compose.yml -p data-engineering-capstone-gen3 up -d --no-recreate postgres checkpoint-init jobmanager taskmanager
```

Ejemplo para un laboratorio `data-engineering-capstone-gen3`:

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\scripts\Initialize-CapstoneSession.ps1 -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
.\scripts\Submit-CapstoneFlinkJob.ps1 -ProjectName data-engineering-capstone-gen3 -LocalStackPort 4570 -PostgresHostPort 5435 -FlinkUiPort 8083
```

Pruebas del script, en `tests/submit/` (no inician servicios ni envían jobs):

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\scripts\Initialize-CapstoneSession.ps1 -ProjectName <proyecto> -LocalStackPort <puerto> -PostgresHostPort <puerto> -FlinkUiPort <puerto>
docker compose build jobmanager taskmanager
docker compose up -d
```

Para reemplazar solo los servicios Flink de un laboratorio existente
sin tocar sus dependencias:

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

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

### Rama analítica continua: consumidor, contrato común y refresco de la vista

**Qué cambia.** La rama Kinesis → PostgreSQL deja de ser un script
por lotes de la Pre-entrega 06 y pasa a ser un servicio continuo
(recomendaciones F06-04 y F06-05). Se suman un refresco periódico y
auditado de `analytics.mv_transactions` y un contrato de eventos
único para Flink y Python. El productor incorpora el cierre
controlado de ventanas. Los cuatro componentes se diseñaron para
validar juntos el primer lote integrado.

#### Contrato común de eventos

- `common/event_contract.py` implementa en Python las mismas
  reglas, en el mismo orden, que `EventContract.java`. Lo usan el
  consumidor y el productor.
- `tests/fixtures/contract_cases.jsonl` contiene 31 casos: 8 válidos
  y 23 inválidos, entre ellos los 7 tipos que genera el productor.
  Cada caso declara su resultado esperado escrito a mano (válido,
  motivo, `transaction_id` canónico y event time en ms). Ese
  resultado no lo calcula el validador bajo prueba.
- El mismo archivo lo leen la prueba JUnit
  (`EventContractTest.sharedContractFixtureMatchesExpectedResults`,
  vía `testResources` del `pom.xml`), `tests/test_event_contract.py`
  y `tests/test_ingest_consumer.py`.
- Los 31 casos coinciden en ambos lenguajes. No hizo falta modificar
  la lógica Java validada.

| Motivo de rechazo | Regla |
|---|---|
| `malformed_utf8`, `malformed_json`, `not_an_object` | Bytes no UTF-8, JSON inválido (incluye `NaN`) o un valor que no es objeto |
| `field_set_mismatch` | Los campos deben ser exactamente los seis del contrato |
| `invalid_text_field` | Texto vacío o de otro tipo |
| `unknown_event_type`, `wrong_currency` | Tipo no admitido; moneda distinta de `ARS` |
| `invalid_amount_type`, `amount_out_of_range` | Importe no numérico o fuera de rango |
| `invalid_timestamp`, `timestamp_not_utc` | ISO 8601 extendido no interpretable; desplazamiento distinto de UTC |
| `invalid_transaction_id` | No es un UUID |

Python se restringe deliberadamente al formato extendido que
acepta Java. `fromisoformat` aceptaría variantes como `+0000` o la
coma decimal, y `uuid.UUID` aceptaría un entero; ambos lenguajes
las rechazan.

#### Cierre de ventanas en el productor

**Por qué.** Flink emite una ventana de evento solo cuando el
watermark la supera:

- Watermark = máximo event time − desorden − 1 ms.
- Se toma el **mínimo entre los dos shards**.

Al terminar un lote, la última ventana queda abierta y los
tardíos no se pueden clasificar como tales. Por eso
`--close-window` agrega eventos válidos de **avance temporal**,
uno por mitad del espacio de hash (ambos shards), con
`event_time ≥ fin de la última ventana objetivo + watermark +
margen`.

**Fases.** El lote se separa en fases que se publican por
separado, en este orden:

1. `main`: válidos, duplicados y fuera de orden.
2. `advance`: eventos de avance temporal.
3. Verificación del watermark en Flink (paso manual entre fases).
4. `late_invalid`: tardíos e inválidos.

- Cada fase se publica con `--phase <fase>` y
  `--expect-fingerprint <huella>`.
- La huella (SHA256 de secuencia, fase, partition key y datos) la
  informa `generate`. Garantiza que cada invocación regenera
  exactamente el mismo lote; sin ella, una fase parcial se
  rechaza.

**Cómo se informa.** Los eventos de avance:

- se identifican por UUID en el manifiesto (`advance.transaction_ids`);
- cuentan como registros publicados y llegan a Bronze;
- quedan **fuera** de las ventanas objetivo (`target_windows`).

El resumen informa además:

- `late_event_windows`: las ventanas de los tardíos;
- `expected_watermark_at_least`: el watermark mínimo esperado.

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\.venv\Scripts\python.exe -I -B producer\capstone_producer.py generate --count 40 --seed 2026 --base-time 2026-12-08T12:00:00+00:00 --duplicates 4 --out-of-order 4 --late 3 --invalid 7 --close-window
```

#### Consumidor continuo (`ingest-consumer/consumer_kinesis_postgres.py`)

| Aspecto | Implementación |
|---|---|
| Bucle | Un único proceso recorre todos los shards, sin hilos ni frameworks, y reutiliza `NextShardIterator`. Pausa configurable ≥ 0,2 s (límite de 5 GetRecords/s por shard). Shards redescubiertos periódicamente |
| Posición inicial | `AFTER_SEQUENCE_NUMBER` desde el checkpoint persistido; `TRIM_HORIZON` si no existe |
| Iterador vencido | `ExpiredIteratorException` → nuevo iterador desde el checkpoint **persistido**, nunca desde memoria |
| Transacción | Por cada respuesta de GetRecords, una transacción: válidos (`kinesis_events`) + inválidos (`kinesis_rejected_events`, con motivo, bytes crudos y stream/shard/secuencia) + checkpoint del último registro. La fila del checkpoint se bloquea (`FOR UPDATE`) y el checkpoint es monótono |
| Rollback o resultado incierto | Si la transacción falla, incluso durante el COMMIT, la posición en memoria se descarta y se relee el checkpoint persistido. Lo ya confirmado se omite por secuencia y lo demás se reinserta sin duplicar |
| Idempotencia | `ON CONFLICT DO NOTHING` por (stream, shard, secuencia) y por (stream, `transaction_id`) |
| Reintentos | Errores transitorios (red, PostgreSQL clase 08/40/53/57P, fallos internos de Kinesis): backoff exponencial con jitter completo y límite de intentos consecutivos (8 por defecto); al agotarse, sale con código 75 |
| Límite de cupo | `ProvisionedThroughputExceededException`: backoff solo para ese shard, contador `throttled`, sin cortar la vuelta ni contar para el límite |
| Errores permanentes | Stream inexistente, acceso denegado, SQLSTATE 28/42/22/23, configuración: salida inmediata con código 78, sin descartar registros |
| Detención | Ctrl+C o SIGTERM: termina la transacción en curso, registra estadísticas finales y sale con 0 |
| Instancia única | Candado consultivo de sesión por stream (`pg_try_advisory_lock`) |
| Aislamiento | Solo dos topologías: equipo local (loopback, puerto explícito) o red Compose (`localstack:4566`, `postgres:5432`), y no se pueden mezclar. Rechaza otro destino, HTTPS, credenciales en la URL, proxies o un usuario distinto de `ingestion_app`. Usa credenciales ficticias, metadata EC2 deshabilitada y verifica la cuenta STS `000000000000` antes de leer |

**Payload almacenado.** El JSONB conserva todos los campos del
evento. Solo `transaction_id` y `timestamp` se guardan en forma
canónica: UUID en minúsculas e ISO 8601 UTC truncado a
microsegundos, como en el contrato. Así los casts de
`mv_transactions` nunca fallan ni redondean distinto que Flink. El
payload original íntegro queda en Bronze.

**Deduplicación: alcance distinto al de Flink.** En PostgreSQL la
restricción única por `transaction_id` **no vence**. Flink
deduplica con un TTL de 24 h en tiempo de procesamiento. Son
equivalentes solo si un duplicado llega dentro de ese TTL. Un
duplicado más tardío sería descartado por PostgreSQL y agregado por
Flink.

#### Refresco periódico de la vista (`scripts/refresh_materialized_view.py`)

- Es un proceso independiente que se conecta con `mv_refresh_app`
  (hereda `mv_refresh_owner`, propietario de la vista). Ingesta y
  refresco usan roles separados.
- Cada intervalo (30 s por defecto, configurable entre 5 y 3600 s)
  ejecuta `REFRESH MATERIALIZED VIEW CONCURRENTLY`. Los lectores
  siguen viendo la versión anterior mientras se recalcula.

**Requisitos de PostgreSQL 16.** La migración los comprueba antes
de aplicarse:

- vista poblada;
- índice único sin expresiones ni predicado
  (`idx_mv_transactions_unique`);
- refresco por el propietario o un rol que lo herede.

**Auditoría.** El REFRESH, el conteo de filas, el máximo
`arrival_timestamp` y la fila `OK` en `analytics.mv_refresh_log`
ocurren en **una misma transacción**. Si cualquiera falla, se
revierte todo: nunca queda un OK sin refresco. El fallo se registra
como `FAILED` en otra transacción, con clase de error y SQLSTATE.

**Concurrencia.** Un candado consultivo de transacción evita
refrescos simultáneos. Si otro refresco está en curso, el intento
se omite y no se registra en la bitácora.

| Permiso efectivo (comprobado) | `ingestion_app` | `mv_refresh_app` | `analytics_reader` |
|---|---|---|---|
| INSERT en `kinesis_events` / `kinesis_rejected_events` | ✅ | ❌ | ❌ |
| SELECT del payload o de los rechazados | ❌ | payload sí (heredado: lo necesita el REFRESH) | ❌ |
| REFRESH de `mv_transactions` | ❌ | ✅ | ❌ |
| INSERT en `mv_refresh_log` | ❌ | ✅ | ❌ |
| SELECT / UPDATE / DELETE en `mv_refresh_log` | ❌ | ❌ | SELECT ✅ |
| `SET ROLE mv_refresh_owner` | — | ❌ | — |

#### Migración incremental (`sql/migrations/001_capstone_pipeline.sql`)

- **Qué hace.** Crea `analytics.mv_refresh_log`: restricciones de
  estado y de resultado, e índice por inicio. Otorga INSERT a
  `mv_refresh_owner` y SELECT a `analytics_reader`. Lleva
  comentarios SQL de cada bloque (F06-02).
- **Alcance.** Es idempotente y no destructiva: no borra, no
  reescribe datos y no recrea la vista. El consumidor no recibe
  permisos nuevos. La columna identidad no requiere permisos sobre
  su secuencia; se comprobó en PostgreSQL 16.
- **Instalación nueva.** Compose la monta como
  `/docker-entrypoint-initdb.d/02_capstone_pipeline.sql`, después
  del init de la PE06 y antes de las contraseñas.
- **Base existente.** Los scripts de init no vuelven a correr. Se
  aplica solo la migración, sin repetir el init:

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```bash
docker exec -i <proyecto>-postgres-1 sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < sql/migrations/001_capstone_pipeline.sql
```

#### Observabilidad

El consumidor emite líneas JSON, solo con metadatos: nunca
payloads, `transaction_id` ni credenciales.

- Por lote confirmado: leídos, insertados, duplicados, rechazados,
  relecturas y checkpoint.
- Cada 30 s, por shard: leídos, válidos, duplicados, inválidos,
  último checkpoint, `MillisBehindLatest`, reintentos, errores,
  limitaciones de cupo, iteradores vencidos y resincronizaciones.

Las cuatro medidas temporales se distinguen:

| Medida | Qué mide | Dónde |
|---|---|---|
| Atraso del consumidor | Distancia a la punta del shard (`MillisBehindLatest`) | Log del consumidor |
| Llegada | Commit en PostgreSQL − `ApproximateArrivalTimestamp` del último registro del lote | Log del consumidor; `ingestion_lag_seconds` en la vista |
| Latencia de extremo a extremo | Commit − event time del evento más reciente del lote | Log del consumidor; `end_to_end_latency_seconds` en la vista |
| Frescura de la vista | Fin del refresco − máximo `arrival_timestamp` visible | `mv_refresh_log` y log del refresco |

En la vista, `end_to_end_latency_seconds` incluye el atraso
deliberado de los eventos fuera de orden y tardíos: no mide solo el
pipeline.

#### Servicios Compose del perfil `pipeline`

Los servicios `ingest-consumer` y `mv-refresh` usan la imagen
`data-engineering-capstone-pipeline:py3.13.7-r1`
(`docker/pipeline/Dockerfile`).

**Imagen.**

- Base `python:3.13.7-slim` fijada por digest.
- Dependencias de `requirements.txt` con versiones fijadas, solo
  ruedas binarias.
- El contexto se acota con la lista blanca
  `docker/pipeline/Dockerfile.dockerignore`: solo el contrato, los
  dos scripts y `requirements.txt`. No entran `.env`, `.venv`,
  estados ni JAR.
- Usuario sin privilegios (uid 10001).

**Contenedores.**

- Sistema de archivos de solo lectura, con `/tmp` en tmpfs.
- `cap_drop: ALL` y `no-new-privileges`.
- Sin puertos publicados; solo la red del proyecto.

**Ciclo de vida.**

- Healthcheck por latido.
- `stop_grace_period` de 30 s.
- `restart: on-failure:5`.

Las credenciales llegan en tiempo de ejecución desde `.env`.

**Prerrequisitos.**

1. Laboratorio iniciado: LocalStack con el stream creado (Terraform
   local) y PostgreSQL saludable con la migración 001 aplicada.
2. Sesión del laboratorio inicializada.

**Arranque.** El perfil impide que un `docker compose up` común los
inicie. `--no-deps` evita tocar los servicios existentes. Antes
conviene un `--dry-run`:

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
. .\scripts\Initialize-CapstoneSession.ps1 -ProjectName <proyecto> -LocalStackPort <puerto> -PostgresHostPort <puerto> -FlinkUiPort <puerto>
docker compose --profile pipeline build ingest-consumer
docker compose --profile pipeline --dry-run up -d --no-deps ingest-consumer mv-refresh
docker compose --profile pipeline up -d --no-deps ingest-consumer mv-refresh
docker compose logs -f ingest-consumer mv-refresh
docker compose --profile pipeline stop ingest-consumer mv-refresh   # SIGTERM, cierre ordenado
```

Desde el equipo local, sin Compose, se puede verificar la conexión
sin leer registros:

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\.venv\Scripts\python.exe -B ingest-consumer\consumer_kinesis_postgres.py --check
```

#### Pruebas y resultados (8 de diciembre de 2026)

**Pruebas Python: 74 en total.**

| Corrida | Aprobadas | Omitidas | Fallidas |
|---|---|---|---|
| Versión final del código, sin base efímera | 65 | 9 (integración: sin `CAPSTONE_TEST_PG_EPHEMERAL`) | 0 |
| Versión anterior, con base efímera | 73 (incluidas las 9 de integración) | 0 | 0 |

Las dos versiones difieren solo en la ruta de lectura de Kinesis:
el manejo del límite de cupo por shard y su prueba unitaria. No hay
cambios de SQL ni de persistencia. Por lo tanto, las 9 pruebas de
integración no se ejecutaron sobre la versión final; su resultado
9/9 corresponde a la versión anterior.

| Suite | Resultado | Qué cubre |
|---|---|---|
| `tests/test_capstone_producer.py` | 28/28 | Cierre de ventanas: ambos shards, umbral del watermark verificado con un cálculo independiente, fases, huella reproducible, publicación parcial rechazada antes de la red |
| `tests/test_event_contract.py` | 5/5 | Contrato común con la fixture compartida |
| `tests/test_producer_flink.py` | 10/10 | Regresión del contrato histórico |
| `tests/test_ingest_consumer.py`, unitarias | 22/22 | Bucle con Kinesis simulado: reutilización del iterador, resincronización desde el checkpoint tras un commit fallido, iterador vencido, backoff y agotamiento, límite de cupo por shard, error permanente, detención ordenada, instancia única, ausencia de payloads en logs, aislamiento de la configuración, servicio de refresco |
| `tests/test_ingest_consumer.py`, integración | 9/9 | Lote atómico con duplicado y rechazados, rollback sin avance del checkpoint, relectura idempotente, checkpoint monótono por shard, evento no canónico que mantiene refrescable la vista, bucle contra la base, candado de instancia, refresco OK/FAILED/omitido y matriz de permisos positivos y negativos |

**Base efímera.** Las 9 de integración corrieron contra un
PostgreSQL 16 efímero:

- contenedor `--rm` sobre tmpfs, en un puerto de loopback
  aleatorio, fuera de cualquier proyecto Compose;
- inicializado con los mismos scripts de init montados, que
  ejercitaron también la ruta de instalación nueva;
- contraseñas aleatorias solo de prueba;
- un `stream_name` único por prueba, sin borrar ni truncar nada.

Se omiten si no se declara `CAPSTONE_TEST_PG_EPHEMERAL=1` y se
niegan a correr en los puertos 5432 a 5435. `mvn test` dio 17/17
con la fixture compartida.

**Activación en gen3.**

1. Verificaciones previas: LocalStack y PostgreSQL saludables; job
   `5c476467…` RUNNING con checkpoints completados y 0
   excepciones; stream vacío en ambos shards (cuenta
   `000000000000`).
2. Migración 001 aplicada sola (SHA256 `e4b1637a…3fdd43`) y
   reaplicada para comprobar idempotencia.
3. Imagen construida; `--dry-run` y arranque con `--no-deps` de
   los dos servicios.

**Resultado.** Ambos contenedores quedaron saludables:

- proyecto `data-engineering-capstone-gen3`, uid 10001, raíz de
  solo lectura, sin puertos y 0 reinicios;
- LocalStack, PostgreSQL y Flink conservaron su tiempo de actividad
  (no se recrearon);
- el consumidor creó iteradores `TRIM_HORIZON` en ambos shards y
  sondea sin registros;
- el refresco registra `OK` con `mv_refresh_app` (0 filas);
- `docker compose stop` produjo SIGTERM, estadísticas finales y
  salida 0 en los dos servicios.

**Límite de cupo observado.** Con Flink, Firehose y el consumidor
leyendo el mismo stream, LocalStack respondió
`ProvisionedThroughputExceededException` al consumidor (25 veces en
77 s). Desde entonces se trata por shard, como se describe arriba:
después del ajuste hubo 41 limitaciones en 92 s, con 0 errores y 0
reintentos. Flink siguió RUNNING, sin checkpoints fallidos ni
excepciones.

**Qué es real y qué es del emulador.** El límite no es un artefacto
de LocalStack. En Kinesis Data Streams, los consumidores estándar
(sin Enhanced Fan-Out) **comparten por shard** el cupo de lectura:
5 llamadas GetRecords por segundo y 2 MB/s. Con tres lectores
(Flink, Firehose y el consumidor), la limitación es esperable
también en AWS. Lo que no se traslada son los valores cuantitativos
observados (frecuencia, proporción y duración de las limitaciones):
dependen de cómo el emulador aplica el cupo y de la cadencia de
sondeo de cada lector. Estos resultados se conservan como insumo
para el análisis del DAAT: lectura compartida frente a Enhanced
Fan-Out (cupo dedicado por consumidor), más shards o menos lectores
por shard, con sus costos. Enhanced Fan-Out no se implementa en esta
etapa.

**Limitaciones.**

- No se publicaron eventos: la ingesta real, los rechazados con
  datos, el refresco posterior a nuevas filas (F06-04) y la
  conciliación se validan con el primer lote integrado.
- El cupo compartido de GetRecords es una restricción real de
  Kinesis; las cifras de limitación medidas en LocalStack no se
  extrapolan a AWS (ver "Qué es real y qué es del emulador").
- `MillisBehindLatest` y `ApproximateArrivalTimestamp` provienen
  del emulador.
- El consumidor no ordena shards padre e hijo tras un resharding,
  que no se usa en el laboratorio.

### Primer lote integrado en gen4 (9 de diciembre de 2026)

Qué se hizo: se reconstruyó una generación nueva del laboratorio,
`data-engineering-capstone-gen4` (LocalStack 4571, PostgreSQL 5436,
Flink UI 8084), y se publicó en ella el primer lote integrado
(`lote-01`) por las tres ramas a la vez.

Por qué una generación nueva: Docker Desktop se había cerrado con
gen3 en ejecución. Con `PERSISTENCE=0` existe riesgo de que los
recursos de LocalStack de gen3 no hayan sobrevivido, y el job Flink
no se conserva sin HA. En lugar de reiniciar gen3 y reutilizar su
estado y su catálogo, se siguió el mismo procedimiento descrito en
"Reconstrucción gen3": sesión, bootstrap y despliegue modular con
planes auditados por SHA256. gen3 se conserva sin cambios.

Particularidades de gen4:

| Componente | Resultado |
|---|---|
| Bootstrap | Plan auditado con 4 creaciones, aplicado 4/4 |
| Infraestructura modular | Plan auditado con 25 creaciones, 0 modificaciones y 0 eliminaciones; aplicado 25/25; idempotencia con 0 cambios |
| PostgreSQL 16.16 | Inicializado con la migración 001 montada en el init |
| Flink | `mvn package` (17/17) antes del submit, como exige el control de frescura; submit sin restaurar checkpoints; job `74c5d561745bd1f795095df9a04e1e00` |
| Perfil `pipeline` | `ingest-consumer` y `mv-refresh` saludables, sin reinicios |

Cómo se publicó el lote: con `producer/capstone_producer.py` en modo
`publish`, los mismos argumentos de generación del manifiesto (semilla
2026, base `2026-12-09T12:00:30Z`, `--close-window`) y
`--expect-fingerprint`, fase por fase. La huella del lote regenerado
coincidió con el manifiesto original. Cada fase dejó un archivo de
resultados por registro (`--publish-log`), fuera del repositorio.

| Fase | Registros | Control antes de pasar a la siguiente |
|---|---|---|
| `main` | 48 (25 + 23 por shard) | Consumidor con 44 insertados y 4 duplicados; Flink con 44 tras la deduplicación; watermark `12:00:57.999`, ventanas todavía abiertas |
| `advance` | 2 (uno por shard) | Watermark efectivo `12:02:04.999`; agregados de 12:00 y 12:01 visibles en Iceberg tras el checkpoint siguiente |
| `late_invalid` | 10 | Solo después de comprobar el cierre de las ventanas |

Resultados (todos coinciden con los esperados calculados de forma
independiente a partir del manifiesto):

- Bronze: 60 registros en 6 objetos bajo `bronze/ingesta/AAAA/MM/DD/HH/`.
  Firehose concatena los registros sin separador. Cada objeto se
  segmentó de forma unívoca en payloads del manifiesto, y el
  multiconjunto resultante es idéntico al original, incluidos los 4
  duplicados exactos con multiplicidad 2.
- PostgreSQL: 49 eventos, 7 rechazados (uno por motivo), checkpoints
  en los dos shards y un refresco de `mv_transactions` con 49 filas
  posterior a las nuevas filas.
- Iceberg: `transaction_metrics` con 44 transacciones en 4 grupos,
  `late_events` con 3 y `invalid_events` con 7.
- Duplicados descartados: 4, tanto en Flink como en el consumidor.
- Job Flink RUNNING, con checkpoints completados, 0 fallidos, 0
  excepciones y 0 errores JDBC.

Conciliación de ventanas cerradas (`PostgreSQL = Iceberg +
late_events`, conteo / importe):

| Ventana UTC | Tipo | PostgreSQL | Iceberg | `late_events` |
|---|---|---|---|---|
| 11:59 | PURCHASE | 3 / 8350.45 | sin grupo | 3 / 8350.45 |
| 12:00 | PURCHASE | 29 / 79211.29 | 29 / 79211.29 | 0 |
| 12:00 | REFUND | 4 / 11587.00 | 4 / 11587.00 | 0 |
| 12:01 | PURCHASE | 7 / 19980.68 | 7 / 19980.68 | 0 |
| 12:01 | REFUND | 4 / 12286.03 | 4 / 12286.03 | 0 |

La ventana 11:59 existe solo en PostgreSQL y en `late_events`: sus
eventos llegaron después de cerrarse la ventana. La ventana 12:02,
que contiene los eventos de avance, sigue abierta y se excluye.
`total_amount` es `double` en Iceberg, así que la comparación se hace
redondeando a centavos.

**Limitaciones.**

- Primera ejecución integrada; todavía no es la corrida definitiva
  de evidencias. Faltan la recuperación de Flink desde checkpoint, el
  replay del consumidor, la consulta de conciliación versionada en
  DuckDB y la auditoría desde un clon limpio.
- La latencia de ingesta observada (media de 4.3 s, máximo de 8.1 s
  entre `ApproximateArrivalTimestamp` y `arrival_timestamp`) incluye
  el intervalo de sondeo del consumidor, la espera ante el cupo
  compartido de GetRecords del emulador y la confirmación
  transaccional. No se midió cuánto aporta cada parte, y no se
  extrapola a AWS.
- `app/query_iceberg.py` apunta a un endpoint histórico fijo; la
  lectura de Iceberg en gen4 se hizo con DuckDB desde un script
  temporal fuera del repositorio. La conciliación reproducible se
  describe en la sección siguiente.

### Conciliación híbrida reproducible (`app/reconcile_batch.py`)

Qué es: una comparación, ventana por ventana y tipo por tipo, entre
la rama analítica (PostgreSQL) y la rama histórica (Iceberg), hecha
en DuckDB, que lee las dos fuentes en la misma sesión. Si se le da
el manifiesto del lote, compara además ambas ramas contra los
resultados esperados calculados de forma independiente. Que las
ramas coincidan entre sí no alcanza: podrían estar mal las dos de la
misma manera.

Regla, para cada ventana cerrada y cada tipo:

```text
PostgreSQL = Iceberg transaction_metrics + Iceberg late_events
```

Por qué se suman los tardíos: PostgreSQL inserta todo evento válido,
llegue cuando llegue. Flink, en cambio, no reabre una ventana que el
watermark ya cerró, y desvía esos eventos a `late_events`. Sin
sumarlos, cualquier ventana con tardíos daría una diferencia que no
es un error.

Cómo funciona:

- **Fuentes.**
  - PostgreSQL: `analytics.mv_transactions`, con el rol `duckdb_app`,
    ATTACH `READ_ONLY` y sesión de solo lectura. La contraseña sale
    solo de `DUCKDB_DB_PASSWORD` (`.env`), nunca de un argumento.
  - Iceberg: `transaction_metrics` y `late_events`, desde la metadata
    vigente que registra el catálogo JDBC, con credenciales S3
    ficticias explícitas.
  - Solo se aceptan endpoints loopback con puerto explícito. Las
    tablas de trabajo son temporales y en memoria; nada se escribe en
    PostgreSQL ni en Iceberg.
- **Ventanas.** Tumbling de `--window-seconds` (60) alineadas al
  epoch en UTC, la misma semántica que Flink. El universo es
  `[--window-from, --window-to)`: el límite superior es exclusivo y
  tiene que ser menor o igual que el inicio de la primera ventana
  todavía abierta. Las fechas se aceptan con cualquier zona y se
  normalizan a UTC.
- **Grupos ausentes.** Las claves salen de la unión de PostgreSQL,
  Iceberg, `late_events` y el esperado; nunca de un INNER JOIN. Los
  indicadores de presencia se calculan antes de completar con cero:
  - Una ausencia prevista por el manifiesto no es error; por ejemplo,
    PURCHASE 11:59 sin agregado en Iceberg porque solo tuvo tardíos.
  - Una ausencia imprevista, o un grupo que el manifiesto no tiene, da
    MISMATCH.
- **Importes.** Iceberg los guarda como `double`. Cada valor se
  redondea a centavos y se convierte a `DECIMAL(18,2)` antes de sumar
  o restar; las diferencias son decimales exactos. Para una versión
  productiva se recomienda `DECIMAL` también en Iceberg.
- **Eventos de avance.** Se excluyen por `transaction_id` (tomados del
  manifiesto). Además se verifica que estén en PostgreSQL y fuera del
  universo.
- **Lectura estable.** Antes y después de leer se comparan los
  registros totales del snapshot vigente de Iceberg y las filas y el
  `max(arrival_timestamp)` de la vista. Si cambian, el estado es
  `UNSTABLE`.

Qué significa cada estado:

| Estado | Significado | Salida |
|---|---|---|
| `OK` | Diferencia 0 en conteo e importe, presencia coherente y, si hay manifiesto, igual al esperado | 0 |
| `MISMATCH` | Alguna diferencia entre ramas, contra el esperado, de presencia o en un evento de avance; la columna `detalle` dice cuál | 1 |
| `UNSTABLE` o error | Lectura con datos cambiando, configuración o conexión inválida | 2 |

Ejecución (PowerShell, laboratorio gen4):

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
$B = Join-Path $env:LOCALAPPDATA "DataEngineering\capstone-runs\batches\lote-01"
$E = Join-Path $env:LOCALAPPDATA "DataEngineering\capstone-runs\data-engineering-capstone-gen4\evidence-reconcile"
.\.venv\Scripts\python.exe -B app\reconcile_batch.py `
  --pg-port 5436 --s3-endpoint http://127.0.0.1:4571 `
  --window-from 2026-12-09T11:59:00Z --window-to 2026-12-09T12:02:00Z `
  --manifest "$B\manifest.jsonl" --expected-txt "$B\expected.txt" `
  --output "$E\reconcile-lote-01.json"
```

El JSON de salida es un archivo nuevo (la herramienta no
sobrescribe). Registra la versión de DuckDB y de las extensiones, el
universo UTC, los snapshots y archivos de metadata leídos, el estado
de la vista, el hash del manifiesto y cada grupo comparado.

Procedimiento de prueba híbrida (F06-07), sin modificar el
laboratorio:

1. **Caso OK:** el comando anterior.
2. **Otra selección UTC:** `--window-from 2026-12-09T09:00:00-03:00`
   equivale a 12:00 UTC y deja fuera la ventana 11:59.
3. **Caso MISMATCH sobre datos reales:** sin `--manifest` y con
   `--window-to 2026-12-09T12:03:00Z`, el universo incluye la ventana
   abierta 12:02. Sus 2 eventos de avance están en PostgreSQL y no en
   Iceberg, así que da MISMATCH y salida 1.
4. **Grupo ausente, grupo adicional, diferencias de conteo y de un
   centavo:** se simulan en las pruebas (`tests/test_reconcile_batch.py`)
   sobre tablas temporales de DuckDB, con la misma consulta SQL.

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\.venv\Scripts\python.exe -B -m unittest tests.test_reconcile_batch -v
```

Resultado en gen4 con `lote-01` (DuckDB 2.0.1; universo
`[2026-12-09T11:59:00Z, 2026-12-09T12:02:00Z)`; snapshots
`7086784629911831925` de `transaction_metrics` y
`1875030776468605517` de `late_events`):

| Ventana UTC | Tipo | PostgreSQL | Iceberg | `late_events` | Diferencia | Estado |
|---|---|---|---|---|---|---|
| 11:59 | PURCHASE | 3 / 8350.45 | ausente (previsto) | 3 / 8350.45 | 0 / 0.00 | OK |
| 12:00 | PURCHASE | 29 / 79211.29 | 29 / 79211.29 | 0 | 0 / 0.00 | OK |
| 12:00 | REFUND | 4 / 11587.00 | 4 / 11587.00 | 0 | 0 / 0.00 | OK |
| 12:01 | PURCHASE | 7 / 19980.68 | 7 / 19980.68 | 0 | 0 / 0.00 | OK |
| 12:01 | REFUND | 4 / 12286.03 | 4 / 12286.03 | 0 | 0 / 0.00 | OK |
| **Total** | | **47 / 131415.45** | **44 / 123065.00** | **3 / 8350.45** | **0 / 0.00** | **OK** |

`expected.txt` coincidió con el manifiesto, la lectura fue estable y
no hubo publicaciones durante la lectura.

Permisos efectivos de `duckdb_app` (hereda de `duckdb_reader`), con
13/13 pruebas superadas en gen4:

| Operación | Resultado |
|---|---|
| SELECT de `analytics.mv_transactions` y `public.iceberg_tables` | Permitido |
| SELECT de `kinesis_events`, `kinesis_rejected_events`, `kinesis_checkpoints` y `mv_refresh_log` | Denegado |
| INSERT o UPDATE en `public.iceberg_tables`, REFRESH de la vista, CREATE en `public` | Denegado |
| Escritura desde DuckDB sobre la base adjunta `READ_ONLY` | Rechazada por DuckDB y por la transacción de solo lectura |

**Limitaciones.**

- La rama PostgreSQL se lee de la vista materializada: refleja el
  último refresco, cada 30 s. `duckdb_app` no puede leer
  `mv_refresh_log`, así que la frescura la comprueba el operador. Un
  `GRANT SELECT ON analytics.mv_refresh_log TO duckdb_reader` (no
  aplicado) permitiría informarla.
- No se comparan todavía los promedios (`average_amount`).
- Sin manifiesto, solo se comparan las ramas entre sí: un grupo que
  falte en ambas no se detecta.
- La comparación con `expected.txt` usa etiquetas HH:MM; exige un
  universo menor a 24 horas y ventanas múltiplo de 60 s.

### Recuperación, idempotencia, frescura y promedios (9 de diciembre de 2026)

Qué se hizo: en gen4 se demostró que el pipeline se recupera de
fallas de Flink y del consumidor sin perder ni duplicar datos. Se
usó un segundo lote (`lote-02`) y se concilió el acumulado de los dos
lotes después de cada prueba. Además, la conciliación incorporó la
frescura de la vista y los promedios, que eran las dos primeras
limitaciones de la sección anterior.

**Frescura y promedios.**

- La migración `sql/migrations/002_duckdb_refresh_freshness.sql`
  otorga `SELECT` sobre `analytics.mv_refresh_log` a `duckdb_reader`.
  Se aplica sola en una base existente, igual que la 001 (ver
  "Migración incremental"), y Compose la monta como `03_` para las
  instalaciones nuevas. `duckdb_app` puede leer la bitácora, pero no
  escribirla.
- `app/reconcile_batch.py` informa el último refresco OK y lo compara
  con las filas y el máximo `arrival_timestamp` que muestra la vista.
  Si se le pasan manifiestos, compara también con las filas que
  esos lotes exigen. Una vista desactualizada da MISMATCH.
- Los promedios son siempre ponderados: importe total dividido por
  conteo total del grupo, nunca un promedio de promedios. Se calculan
  para PostgreSQL, para Iceberg más tardíos y para el esperado, y se
  comparan a centavos. Un grupo sin transacciones en una fuente tiene
  promedio nulo, no cero. También se controla que el `average_amount`
  almacenado por Flink coincida con su propio importe y conteo.
- `--manifest` y `--expected-txt` se pueden repetir para conciliar el
  acumulado de varios lotes. Un evento de avance cuenta como válido
  cuando su ventana ya está dentro del universo (un lote posterior la
  cerró) y se excluye cuando sigue abierta.

**Secuencia de pruebas.**

| Paso | Qué se hizo | Resultado |
|---|---|---|
| `lote-02` MAIN | 14 registros en la ventana 12:03 | La ventana 12:02 se cerró con los 2 avances de `lote-01`, como se esperaba; la 12:03 quedó abierta en el estado del checkpoint |
| Falla del TaskManager | `docker stop` y `docker start` del mismo contenedor | Mismo JobID; restaurado desde `chk-66`; RUNNING en ~81 s; checkpoints nuevos, sin relectura de la fuente |
| Duplicado de `lote-01` | Payload y `transaction_id` originales, después de la recuperación | Descartado en Flink (`duplicateEventsDiscarded` 1, `lateEvents` 0) y en PostgreSQL (1 fila por `transaction_id`) |
| `lote-02` ADVANCE | 1 evento por shard | Ventana 12:03 completa (9 PURCHASE y 4 REFUND), así que el estado sobrevivió a la falla |
| Restauración manual | Cancelación del job, Submit con `-RestoreFromCheckpoint .../chk-71` (`no_claim`, sin descartar estado, mismo JAR) | Nuevo job `82d67a56…` restaurado desde `chk-71`, sin excepciones ni relectura |
| SIGKILL del consumidor | `docker kill --signal KILL` y arranque del mismo contenedor | Retoma con `AFTER_SEQUENCE_NUMBER` desde los checkpoints persistidos; sin filas nuevas |
| Replay del consumidor | Respaldo y borrado de la fila de checkpoint del shard 1; arranque | 38 registros releídos desde `TRIM_HORIZON`; 0 válidos y 0 rechazados nuevos; checkpoint restablecido en la posición respaldada |

Después de cada paso se ejecutó la conciliación acumulada, sobre el
universo `[11:59, 12:04)` con los manifiestos de `lote-01`,
`lote-02` y el duplicado. Los 8 grupos dieron OK en conteo, importe,
promedios, presencia y frescura:

```text
PostgreSQL 62 / 169278.50 = Iceberg 59 / 160928.05 + tardíos 3 / 8350.45
```

Procedimiento de restauración manual de Flink:

1. Tomar el último checkpoint completado (`/jobs/<id>/checkpoints`) y
   confirmar `delete_on_cancellation: false`.
2. Cancelar solo el job del laboratorio (`PATCH /jobs/<id>?mode=cancel`).
3. Verificar que `chk-<n>/_metadata` sea legible.
4. Ejecutar `Submit-CapstoneFlinkJob.ps1` primero en modo `Plan` y
   después en modo `Submit`, en ambos casos con
   `-RestoreFromCheckpoint /opt/flink/checkpoints/<id>/chk-<n>`.

El script rechaza la restauración si hay un job activo y nunca usa
`allowNonRestoredState`. Si la restauración falla, no se envía un job
vacío.

**Qué aprendimos (insumo del DAAT).**

- El estado de deduplicación y el de las ventanas abiertas se
  restauran con el checkpoint. El watermark no: se regenera con los
  registros nuevos. Hasta que vuelve a avanzar, un evento de una
  ventana ya emitida no se clasifica como tardío y produce una fila
  adicional en Iceberg. La conciliación lo detecta, porque informa
  `metrics_rows`.
- El `idleness` de 30 s deja avanzar el watermark con el shard activo
  cuando el otro no recibe datos. Baja la latencia de cierre, pero
  convierte en tardío a un evento retrasado del shard inactivo.
- En el laboratorio no hay HA del JobManager y hay un único
  TaskManager: el job espera en RESTARTING hasta que vuelve un
  TaskManager.

**Limitaciones.**

- El SIGKILL del consumidor ocurrió sin trabajo pendiente, así que no
  se afirma que haya cortado una transacción en curso. La reversión
  de una transacción interrumpida está cubierta por las pruebas de
  integración sobre base efímera.
- Durante el replay, los válidos releídos se cuentan como `duplicates`
  y no como `replayed`. Es una cuestión de cómo se nombra la métrica;
  los datos no cambian.
- Pruebas hechas en LocalStack con un único TaskManager; los tiempos
  no se extrapolan a AWS.

### Coherencia de la arquitectura AWS (1.4.C, 9 de diciembre de 2026)

**Qué:** la definición Terraform de AWS quedó alineada con la
aplicación Java real del Capstone y con mínimo privilegio. **Alcance:**
validación estática (`terraform fmt -check`, `init -backend=false`,
`validate`) y pruebas unitarias; **sin** plan, apply ni conexión a AWS.
La compatibilidad con AWS no está comprobada en ejecución.

**Un solo job, dos modos.** `LakehouseJob` comparte toda la lógica de
negocio (contrato, deduplicación, ventanas, UID, métricas y
cuarentenas). `RuntimeConfig` solo decide el catálogo, el
almacenamiento y la fuente de configuración, y rechaza las señales del
otro modo antes de conectarse:

| | LOCAL (laboratorio) | AWS (Managed Service for Apache Flink) |
|---|---|---|
| Activación | Un argumento: ARN del stream | Sin argumentos; `LakehouseConfig.runtime.mode = aws` |
| Configuración | Variables de entorno (Compose) | `KinesisAnalyticsRuntime.getApplicationProperties()`: grupos `LakehouseConfig`, `InputStream0` y `JobSettings` |
| Catálogo | JDBC (PostgreSQL; driver `provided` en la imagen) | AWS Glue (`GlueCatalog`); no necesita el driver JDBC |
| Almacenamiento | S3 de LocalStack, endpoint `http://localstack:4566`, credenciales `test` | Amazon S3 (`S3FileIO`), región parametrizada, rol de ejecución, sin endpoints |
| Paralelismo y checkpoints | Por código (`FLINK_*`) | Por el servicio (`parallelism_configuration`, `checkpoint_configuration` de 60 s y snapshots) |
| Rechazos | Endpoint distinto del interno, catálogo distinto de `jdbc`, entorno incompleto | Variables del laboratorio presentes, claves `endpoint`/credenciales/JDBC, valores `localhost`/`localstack`/`http://`, ARN de la cuenta de LocalStack, región inconsistente, catálogo distinto de `glue`, intervalo de checkpoints por propiedad |

El artefacto AWS es el mismo uber JAR de Maven
(`flink-app/target/lakehouse-local.jar`): `environments/dev/flink_artifact.tf`
lo publica como `artifacts/flink/lakehouse-capstone.jar` (`source_hash`
y `object_version` del bucket versionado), con validación de extensión
`.jar`. El módulo activo ya no declara opciones PyFlink; el artefacto
PyFlink de las preentregas se conserva como histórico. Runtime
`FLINK-1_20`; biblioteca `aws-kinesisanalytics-runtime` 1.2.0 (versión
indicada por AWS para Flink 1.20). La tabla `transaction_metrics` la
declara Terraform en Glue (`s3://<bucket>/lakehouse/transaction_metrics/`);
`late_events` e `invalid_events` las crea el job en
`s3://<bucket>/lakehouse/<tabla>/`, con los permisos `glue:CreateTable`
y S3 `lakehouse/*` del rol de Flink.

**Mínimo privilegio (F06-01).** Se retiró la lectura de Glue del rol de
Redshift: ningún SQL de Redshift la usaba (la consulta del Lakehouse en
AWS corresponde a Athena). Los permisos de despliegue de Glue usan
`var.aws_region`. Comodines `Resource = "*"` que se conservan, todos sin
tipo de recurso en la Service Authorization Reference:

| Acción | Archivo | Condición | Justificación |
|---|---|---|---|
| `kinesis:ListStreams` | `modules/redshift/iam.tf` | — | Sin tipo de recurso; incluida en la política oficial de Streaming Ingestion; solo lista nombres. La lectura de datos queda limitada al ARN del stream |
| `kinesisanalytics:CreateApplication` | `environments/dev/flink_management_iam.tf` | `aws:RequestTag` (Project, Environment) y `aws:TagKeys` (las 4 etiquetas del módulo) | Sin tipo de recurso; admite solo condiciones de etiquetas |
| `kinesisanalytics:ListApplications` | `environments/dev/flink_management_iam.tf` | — | Sin tipo de recurso (listado) |
| `athena:ListWorkGroups`, `athena:ListDataCatalogs` | `environments/dev/athena_query_iam.tf` | — | Sin tipo de recurso (listados de consola) |
| `ce:GetCostAndUsage` | `environments/dev/flink_management_iam.tf` | — | Admite `billingview`; se mantiene `*` en una política de consulta de costos del grupo humano, sin acceso a datos |

Redshift Serverless usa dos subredes privadas en dos zonas de
disponibilidad con Enhanced VPC Routing deshabilitado: es lo que exige
la [documentación vigente](https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-usage-considerations.html)
sin EVR (tres subredes en tres zonas solo con EVR), con al menos tres
direcciones IP libres por subred. No se agrega una tercera subred. El
rol de procesamiento del módulo `identity` es histórico: el job actual
usa el rol propio del módulo `flink`.

**SPLIT en la conciliación.** `reconcile_batch` informa `SPLIT` (salida
3) cuando las ramas coinciden pero `transaction_metrics` tiene más de
una fila para la misma ventana y tipo (agregado parcial). Así se
detecta, sin eliminarlo, el riesgo residual del watermark: no forma
parte del checkpoint y, hasta que vuelve a avanzar tras una
restauración, un evento de una ventana ya emitida genera otra fila.
`MISMATCH` tiene precedencia; el detalle conserva la cantidad de filas.

**Replay endurecido.** `scripts/verify_idempotent_replay.py` localiza el
registro del checkpoint con `AT_SEQUENCE_NUMBER`, trata explícitamente
un checkpoint rechazado, exige el consumidor detenido (toma su mismo
candado `pg_try_advisory_lock`), respalda los checkpoints en
`--backup-dir` (fuera del repositorio) y solo aprueba si valida ambos
shards.

**Conexión de auditoría del replay (corrección 1.7).** `ingestion_app`
solo tiene `INSERT` sobre `kinesis_events` y `kinesis_rejected_events`
(mínimo privilegio), por lo que no puede contar filas. Los conteos y la
verificación de rechazados usan una segunda conexión, separada, con
`POSTGRES_ADMIN_USER` / `POSTGRES_ADMIN_PASSWORD` del `.env` local
(nunca como argumentos ni en logs), con transacciones `READ ONLY`
verificadas antes de cada consulta y terminadas con rollback. El script
comprueba que ambas conexiones apuntan a la misma base y servidor; el
candado, el respaldo, los checkpoints y `persist_batch` siguen con
`ingestion_app`, sin GRANT nuevos. Es una herramienta operativa
exclusivamente local: en producción sería preferible un rol auditor
dedicado con `SELECT` acotado. Prueba de integración sobre PostgreSQL 16
efímero inicializado con los mismos scripts de `docker-entrypoint-initdb.d`
del Compose: `tests/test_verify_idempotent_replay_pg.py` (requiere
`CAPSTONE_TEST_PG_EPHEMERAL=1`, `CAPSTONE_TEST_PG_PORT` y las contraseñas
`CAPSTONE_TEST_PG_ADMIN_PASSWORD` / `CAPSTONE_TEST_INGESTION_PASSWORD`;
rechaza los puertos de los laboratorios).

Validación (sin AWS real):

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
$env:TF_DATA_DIR = "$env:TEMP\tf-dev-validate"   # directorio aislado
terraform -chdir=terraform/environments/dev init -backend=false -input=false
terraform -chdir=terraform/environments/dev validate
mvn -f flink-app/pom.xml package                  # 33 pruebas JUnit
.venv\Scripts\python.exe -B -m pytest -q tests     # 106 aprobadas, 9 omitidas
```

### Corrida definitiva 1.7 desde clon limpio (gen5b, 9–10 de diciembre de 2026)

**Qué se hizo.** Auditoría integral desde un clon independiente de
GitHub (`ae1ab8d`, actualizado a `918a55b` y `52119e0` con
`pull --ff-only` tras dos correcciones publicadas durante la corrida),
con `.env`, `.venv`, JAR e imágenes propios, en la generación nueva
`data-engineering-capstone-gen5b` (LocalStack 4572, PostgreSQL 5437,
Flink UI 8085).

| Etapa | Resultado |
|---|---|
| Infraestructura | Bootstrap 4/4; modular 25/25 con `tflocal apply` literal del plan auditado; idempotencia 0 cambios |
| Compilación y job | Maven 34/34 en el clon; Submit controlado, job único RUNNING |
| Integración | 3 lotes por fases (91 registros: duplicados, fuera de orden, avances, tardíos e inválidos); PostgreSQL 77 + 7 rechazados; Iceberg 70 agregados + 5 tardíos + 7 inválidos |
| Bronze | 91/91 registros por contenido y multiplicidad en 19 objetos; 0 faltantes, 0 sobrantes, sin duplicaciones de entrega |
| Recuperación Flink | Automática (falla del TaskManager, `chk-8`, mismo JobID, ventana abierta completa, duplicado posterior descartado) y manual (`chk-11`, `no_claim`); tras restaurar, avance verificado antes de los tardíos |
| Replay del consumidor | Ambos shards, 0 filas nuevas, checkpoints sin cambios (con la conexión de auditoría de solo lectura de `52119e0`) |
| Observabilidad | `millis_behind_latest` 0; Kinesis→PostgreSQL p50 ≈ 440 ms, p95 < 0,9 s; publicación→commit Iceberg 16–56 s (checkpoint de 60 s); frescura de la MV OK |
| Conciliación DuckDB | 12 grupos OK (conteos, importes y promedios), diferencia 0 / 0.00; negativos MISMATCH detectados (ventana abierta y lote omitido); SPLIT cubierto por pruebas |

Las tres evidencias obligatorias (`06a`–`06d`: Flink UI con checkpoints,
PostgreSQL con `arrival_timestamp` y lag, DuckDB sobre Iceberg con
conciliación) provienen de esta misma ejecución; sus SHA256 y la
trazabilidad completa figuran en `CHECKLIST_FINAL.md`.

**Limitaciones y pendientes de reproducibilidad.** La variante que
ejecuta `tflocal apply` literal, el cálculo independiente de esperados,
el publicador del duplicado y las verificaciones de Bronze se usaron
fuera del repositorio: deben versionarse o documentarse con un
procedimiento equivalente antes de la entrega. También faltan en este
README los pasos de `.venv`/requirements (incluido `pytest`), el `.env`
por laboratorio y la operación de Compose en PowerShell 5.1. Las
métricas son del emulador y no se extrapolan a AWS.
(Estos pendientes se resuelven en la sección siguiente.)

### Reproducción desde un clon limpio: prerrequisitos y secuencia

**Qué cubre.** Los pasos que la corrida 1.7 necesitó y que no estaban
versionados ni documentados: entorno Python, `.env` por laboratorio,
imágenes, `tflocal apply` literal, esperados independientes,
publicación por fases (incluido el duplicado de recuperación),
verificación de Bronze y conciliación. Se ejecuta en PowerShell 5.1
desde la raíz del clon.

**Reglas de PowerShell 5.1.**

- No redirigir stderr de los scripts ni de las herramientas (`2>&1`,
  `*>`). PowerShell 5.1 convierte en error terminante el banner de
  tflocal y el progreso de Docker. Así se interrumpieron gen5 y el
  primer intento de gen3.
- Para Compose, si se necesita capturar la salida, envolver toda la
  invocación en `cmd /c "docker compose ... 2>&1"`.
- `Initialize-CapstoneSession.ps1` configura **solo la sesión actual**.
  Para encadenarlo con Compose o con el Submit, invocarlo con punto
  (`. .\scripts\Initialize-CapstoneSession.ps1 ...`) en la misma
  ventana.

**1. Prerrequisitos.**

- Herramientas: Python 3.13, Java 11, Maven 3.9, Docker Desktop
  (Compose v2) y Terraform 1.16.x. Las versiones comprobadas en la
  corrida 1.7 fueron Python 3.13.7, Java 11.0.33, Maven 3.9.16 y
  Terraform 1.16.5.
- Token personal de LocalStack: lo obtiene cada evaluador en su cuenta
  de LocalStack. No se versiona, no se imprime y no se incluye en
  evidencias.

**2. Entorno Python.**

`requirements.txt` es el runtime que también usan las imágenes.
`requirements-dev.txt` lo incluye y agrega `app/requirements.txt`
(DuckDB y `terraform-local`, que aporta `tflocal`) y `pytest`.

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\Activate.ps1          # deja tflocal en el PATH de la sesión
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -B -m pytest -q tests
mvn -B -f flink-app\pom.xml package   # JAR local (no se versiona)
```

**3. `.env` por laboratorio.**

Copiar `.env.example` a `.env` y completar:

- `LOCALSTACK_AUTH_TOKEN` con el token personal;
- contraseñas nuevas para todos los roles (`*_PASSWORD`);
- `INGESTION_DB_PORT` y `DUCKDB_DB_PORT` con el puerto PostgreSQL
  del laboratorio;
- `KINESIS_ENDPOINT_URL` con `http://127.0.0.1:<puerto LocalStack>`.

Los puertos publicados (`LOCALSTACK_PORT`, `POSTGRES_HOST_PORT`,
`FLINK_UI_PORT`) y el nombre del proyecto los fija
`Initialize-CapstoneSession.ps1`. El `.env` está en `.gitignore` y no
debe mostrarse (tampoco `docker compose config`).

**4. Infraestructura con `tflocal apply` literal.**

`Deploy-CapstoneInfrastructure.ps1 -ApplyTool tflocal` aplica **el
mismo plan guardado y auditado** con la invocación literal
`tflocal apply <plan>`. El valor por defecto (`terraform`) conserva el
comportamiento anterior.

Diferencias de la rama `tflocal`, y por qué no alteran las
condiciones auditadas:

- tflocal aborta si ya existe un override y lo regenera: se retira el
  override auditado durante el apply.
- Con backend S3 parcial, tflocal crearía el bucket por defecto
  `tf-test-state`: se inyecta el bucket del laboratorio en
  `backend.tf` solo durante el apply y se restauran los bytes
  originales en un `finally`.
- El plan guardado contiene la configuración y el backend con los que
  fue auditado; Terraform rechaza aplicarlo si el estado cambió.
- Después del apply se comprueba el SHA256 del backend y del plan, y
  se restaura el override auditado (con su hash) para el plan de
  idempotencia.

Se conservan todos los controles previos:

- identidad del laboratorio y endpoint de loopback;
- backend propio por laboratorio;
- plan auditado de 25 creaciones, sin modificaciones ni eliminaciones;
- revalidación de hashes antes del apply;
- protección contra AWS real;
- verificación por API e idempotencia.

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\scripts\Start-CapstoneBootstrap.ps1 -ProjectName <proyecto-nuevo> -LocalStackPort <ls> -PostgresHostPort <pg> -FlinkUiPort <ui>
.\scripts\Deploy-CapstoneInfrastructure.ps1 -Mode Deploy -ApplyTool tflocal -ProjectName <proyecto-nuevo> -LocalStackPort <ls> -PostgresHostPort <pg> -FlinkUiPort <ui>
powershell -NoProfile -ExecutionPolicy Bypass -File tests\deploy\Test-DeployTflocalApply.ps1   # prueba estática, sin ejecutar nada
```

*Alcance de la validación.* En gen5b, el `tflocal apply` literal se
ejecutó con una variante temporal no versionada del script, con la
misma lógica: 25/25, código 0, idempotencia 0 cambios. La opción
versionada `-ApplyTool tflocal` incorpora esa lógica y agrega la
comprobación del hash del plan. Se validó sin infraestructura, con
el parser de PowerShell 5.1 y 19 controles estructurales que detectan
mutaciones en sus controles; todavía no se ejecutó contra un
laboratorio. Actualización: ejecutada con éxito en la prueba
complementaria gen6, descrita más abajo.

**5. Imágenes, servicios y job.**

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
. .\scripts\Initialize-CapstoneSession.ps1 -ProjectName <proyecto> -LocalStackPort <ls> -PostgresHostPort <pg> -FlinkUiPort <ui>
docker compose build jobmanager taskmanager
docker compose --profile pipeline build ingest-consumer
docker compose up -d --no-recreate postgres checkpoint-init jobmanager taskmanager
.\scripts\Submit-CapstoneFlinkJob.ps1 -Mode Plan -ProjectName <proyecto> -LocalStackPort <ls> -PostgresHostPort <pg> -FlinkUiPort <ui>
.\scripts\Submit-CapstoneFlinkJob.ps1 -Mode Submit -ProjectName <proyecto> -LocalStackPort <ls> -PostgresHostPort <pg> -FlinkUiPort <ui>
docker compose --profile pipeline up -d --no-deps ingest-consumer mv-refresh
```

**6. Lote: manifiesto, esperados independientes y publicación por fases.**

Los manifiestos y resultados se guardan fuera del repositorio, por
ejemplo en `%LOCALAPPDATA%\DataEngineering\capstone-runs\batches\`.

- `generate` crea el manifiesto e informa la huella.
- `scripts/independent_expected.py` calcula `expected.txt` solo a
  partir de los manifiestos, sin importar el productor ni la
  conciliación:
  - deduplica por `transaction_id`;
  - excluye los inválidos;
  - separa los tardíos;
  - es acumulativo: recibe todos los manifiestos publicados hasta ese
    lote, en orden.

  No usar el resumen de `generate` como `expected.txt`.
- La publicación exige `--confirm-publish` y la huella: sin ella, la
  fase se rechaza antes de tocar la red.
- Entre `advance` y `late_invalid`, verificar en la Flink UI que el
  watermark alcance `expected_watermark_at_least`.
- Si una publicación falla, no se reenvía: primero se revisa el
  registro `--publish-log`.

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
$B = Join-Path $env:LOCALAPPDATA 'DataEngineering\capstone-runs\batches\lote-01'
$G = '--count','40','--seed','2026','--base-time','2026-12-09T12:00:30Z','--duplicates','4','--out-of-order','4','--late','3','--invalid','7','--close-window'
.\.venv\Scripts\python.exe -I -B producer\capstone_producer.py generate @G --output "$B\manifest.jsonl"
.\.venv\Scripts\python.exe -I -B scripts\independent_expected.py --windows 11:59,12:00,12:01 --manifest "$B\manifest.jsonl" --output "$B\expected.txt"
foreach ($phase in 'main','advance','late_invalid') {   # pausa manual antes de late_invalid
  .\.venv\Scripts\python.exe -I -B producer\capstone_producer.py publish @G --phase $phase --expect-fingerprint <huella> `
    --project <proyecto> --localstack-port <ls> --confirm-publish --allow-invalid --publish-log "$B\publish-$phase.jsonl"
}
```

El duplicado exacto usado en la recuperación se genera y se publica
con `scripts/publish_manifest.py`:

- `duplicate` copia una transacción del manifiesto original y genera
  un manifiesto de un registro;
- `publish` lo envía con todas las protecciones del productor (huella
  previa, aislamiento, confirmación explícita).

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\.venv\Scripts\python.exe -I -B scripts\publish_manifest.py duplicate --manifest "$B\manifest.jsonl" --transaction-id <uuid> --source-label lote-01 --output <dir>\manifest-dup-lote01.jsonl
.\.venv\Scripts\python.exe -I -B scripts\publish_manifest.py publish --manifest <dir>\manifest-dup-lote01.jsonl --expect-fingerprint <huella informada> `
  --project <proyecto> --localstack-port <ls> --confirm-publish --publish-log <dir>\publish-dup-lote01.jsonl
```

**7. Verificación de Bronze y conciliación.**

`scripts/verify_bronze.py` lee los objetos de Bronze en LocalStack
(lectura, con el mismo aislamiento del productor). Firehose concatena
los registros sin separador, así que el script segmenta cada objeto
por coincidencia exacta con los registros esperados, lo que admite el
JSON truncado intencional. Informa:

- faltantes y sobrantes por multiplicidad;
- contenido no reconocido, con su desplazamiento;
- objetos con más de una segmentación posible. Una ambigüedad nunca
  se informa como coincidencia: el resultado es `DIFERENCIAS`.

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
.\.venv\Scripts\python.exe -I -B scripts\verify_bronze.py --project <proyecto> --localstack-port <ls> `
  --manifest <lote-01> --manifest <lote-02> --manifest <dup> --manifest <lote-03> --output <evidencia nueva>.json
.\.venv\Scripts\python.exe -I -B app\reconcile_batch.py --pg-port <pg> --s3-endpoint http://127.0.0.1:<ls> `
  --window-from <inicio UTC> --window-to <fin UTC exclusivo> --manifest <...> --expected-txt <...> --output <evidencia nueva>.json
```

Salidas de `verify_bronze.py`: 0 `OK`, 1 diferencias, 2 error. Ni
`independent_expected.py` ni `verify_bronze.py` sobrescriben archivos
existentes.

**8. Apagado seguro.**

LocalStack corre con `PERSISTENCE=0` y Flink no tiene HA. Al detener
el laboratorio se pierden los recursos emulados (stream, Firehose,
Bronze, warehouse Iceberg en S3) y el historial REST de los jobs.
Se conservan los volúmenes de PostgreSQL y de checkpoints, pero no
son reutilizables sin LocalStack: un laboratorio detenido **no se
reinicia** para seguir trabajando; se reconstruye con un proyecto
nuevo. Por eso, primero se resguarda y después se detiene.

1. **Confirmar que no hay operaciones críticas:**
   - ninguna publicación en curso;
   - Terraform y Maven sin ejecutar;
   - sin intenciones de submit pendientes en `flink-submits\`;
   - el job sin checkpoints en curso (`/jobs/<id>/checkpoints`,
     `counts.in_progress` = 0);
   - el consumidor con `millis_behind_latest` 0 en ambos shards
     (`docker logs <ingest-consumer>`).
2. **Resguardar fuera de Docker:**
   - manifiestos, `expected.txt`, registros de publicación y los JSON
     de `verify_bronze.py` y `reconcile_batch.py` (ya quedan en
     `%LOCALAPPDATA%\DataEngineering\capstone-runs\`);
   - el estado del job y de sus checkpoints desde la API REST, y la
     lista de checkpoints del volumen;
   - los estados Terraform y planes, que los scripts ya guardan en
     el directorio privado de ejecución.
3. **Detener en orden** con `stop`. Nunca `down -v`, `rm -v` ni
   `destroy`.

> *Comando histórico: registra lo ejecutado en esa etapa (proyectos, puertos y rutas de entonces). No es una instrucción vigente; la reproducción actual está en la [guía del README](../README.md#9-guía-de-reproducción-desde-un-clon-limpio).*

```powershell
. .\scripts\Initialize-CapstoneSession.ps1 -ProjectName <proyecto> -LocalStackPort <ls> -PostgresHostPort <pg> -FlinkUiPort <ui>
docker compose --profile pipeline stop ingest-consumer mv-refresh   # SIGTERM: cierre ordenado del consumidor
docker compose stop -t 30 taskmanager jobmanager                   # el job queda suspendido; checkpoints retenidos en el volumen
docker compose stop postgres
docker compose stop localstack                                      # con PERSISTENCE=0, sus recursos se pierden aquí
```

**Detener antes de cerrar Docker Desktop.** Si Docker se cierra con
el laboratorio en marcha, al volver a abrirlo el daemon reinicia por
su cuenta los servicios con `restart: on-failure` (`ingest-consumer`
y `mv-refresh`). Como sus dependencias no se reinician, no pueden
escribir datos, pero quedan reintentando sin utilidad. Un `stop`
explícito evita ese reinicio.

**Pruebas sin red.** `tests/test_reproducibility_tools.py` (17
pruebas) regenera los tres lotes de la corrida 1.7 y el duplicado, y
comprueba sus huellas. Cubre:

- los esperados por ventana, que el parser de la conciliación los
  acepta y la independencia de imports;
- los controles del publicador;
- Bronze exacto con el JSON truncado, faltante, sobrante,
  irreconocible, ambiguo y filtrado por fase.

La salida versionada de `independent_expected.py` coincide en
cantidades e importes con los `expected.txt` usados en la corrida
1.7. La única diferencia es de formato: `0.00` en lugar de `0` para
los importes nulos, que el parser acepta.

**Decisión sobre snapshots Iceberg.** El auxiliar que relacionó
snapshots con publicaciones solo sirvió para medir la latencia hasta
el commit, y su resultado está registrado en la evidencia 18. La
conciliación ya lee y registra los snapshots y la metadata de cada
tabla, así que no se versiona; queda conservado con la evidencia de
gen5b.

**Validación declarativa de Terraform AWS (10/12).** Sin backend
remoto, sin credenciales y sin plan, apply ni consultas a AWS, con
`TF_DATA_DIR` aislado.

| Control | Resultado |
|---|---|
| `terraform fmt -check -recursive` | Código 0 |
| `init -backend=false -lockfile=readonly`, `dev` y `local` | Código 0; lock files sin cambios |
| `terraform validate`, `dev` y `local` | `Success! The configuration is valid.` |

Se usó Terraform 1.16.5 con el proveedor AWS 6.68.0. El código de
`terraform/` es idéntico al de la corrida 1.7 (`52119e0`). La
validación se hizo después de esa corrida, no durante ella, y es
estática: no constituye un despliegue ni una prueba en AWS.

### Prueba complementaria de reproducibilidad gen6 (10 de diciembre de 2026)

**Qué es y qué no es.** Una prueba de humo de los procedimientos
versionados en `523556b`, ejecutada como lo haría un evaluador: clon
nuevo desde GitHub, `.venv`, `.env` e imágenes propios, siguiendo la
sección anterior. Sus objetivos fueron comprobar tres cosas:

- `-ApplyTool tflocal`;
- los auxiliares de reproducibilidad;
- el procedimiento de apagado.

No reemplaza la corrida definitiva: gen5b sigue siendo la validación
funcional y la fuente de las capturas obligatorias 06a–06d. Tampoco
repite la recuperación ni el replay, ya demostrados en gen5b. Es
independiente de la validación estática de Terraform AWS.

Laboratorio: `data-engineering-capstone-gen6`, con LocalStack 4573,
PostgreSQL 5438 y Flink UI 8086 (puertos verificados libres).

| Etapa | Resultado |
|---|---|
| Entorno | `pip install -r requirements-dev.txt` código 0; pytest 128 aprobadas / 16 omitidas; Maven 34/34 |
| Bootstrap | 4/4, plan `0B081D11…4325`, 105 endpoints auditados, todos locales |
| `Deploy … -ApplyTool tflocal` | Plan auditado 25 creaciones, 0 modificaciones y 0 eliminaciones (`A283D8FF…99E2`). Invocación literal `tflocal apply … modular.tfplan`: código 0, 25 agregados, cuenta ficticia `000000000000`. El plan conserva su SHA256 tras el apply; override retirado; backend íntegro; idempotencia 0 cambios. API: bucket `lakehouse` y del backend, stream 2 shards ACTIVE 24 h, Firehose `bronze/ingesta/` |
| Servicios y job | Imágenes construidas desde el clon; Submit Plan 14 controles y Submit con un job único RUNNING; perfil `pipeline` healthy; checkpoints completados sin fallos ni excepciones |
| Lote de humo | 6 válidos, 2 avances, 1 JSON truncado (huella `2db20ef5…fbfd1`) y 1 duplicado exacto generado con `publish_manifest.py duplicate` (`b1387996…5d10`). Rechazos comprobados antes de la red: huella incorrecta y falta de confirmación. Watermark verificado en `13:31:04.999Z` antes de `late_invalid` |
| Bronze (`verify_bronze.py`) | `OK`: 10/10 registros por contenido y multiplicidad en 6 objetos, incluidos el JSON truncado y el duplicado; 1712 bytes = esperado; sin ambigüedades |
| PostgreSQL | 8 filas únicas (6 válidos y 2 avances; el duplicado no se inserta), 1 rechazado (JSON truncado), checkpoints en ambos shards, `millis_behind_latest` 0 |
| Conciliación (`reconcile_batch.py` contra `independent_expected.py`) | Ventana cerrada 13:30: PURCHASE 4 / 9419.15 y REFUND 2 / 3055.21. 2 grupos OK, diferencia 0 / 0.00; frescura OK, lectura estable; avances excluidos fuera del universo |
| Apagado | Resguardo previo y `stop` ordenado de los 6 servicios; volúmenes conservados (`chk-4` en el volumen de checkpoints) |

**Observaciones.**

- Todos los pasos del README funcionaron tal como están escritos.
  `Start-CapstoneBootstrap.ps1` inicializa la sesión por sí mismo.
  Con `$ErrorActionPreference = 'Stop'`, que deja la sesión cargada
  con punto, Compose funciona sin redirecciones.
- Con el plazo por defecto de `stop` (10 s), el JobManager y
  LocalStack terminaron con código 137 (SIGKILL). Por eso el paso 8
  indica `-t 30` para Flink; ese plazo no se ejercitó en gen6.
- En PowerShell 5.1, `Start-Transcript` no registra la salida de
  comandos nativos. La salida completa del deploy se conservó por
  separado.
- `.env.example` usa `CHANGE_ME` como marcador de
  `DUCKDB_DB_PASSWORD` (los demás usan `REEMPLAZAR…`). Se completa
  igual, como todas las `*_PASSWORD`.

**Evidencias.** Fuera del repositorio, en
`%LOCALAPPDATA%\DataEngineering\capstone-runs\gen6-evidence\`:

- `01b_deploy_applytool_tflocal_salida_completa.txt`;
- `10_verify_bronze.json` y `11_reconcile_gen6.json`;
- estado previo al apagado: archivos 20 a 22;
- registros de sesión y apagado: archivos 00 a 05 y 23.

Lote en `batches\gen6-humo\`; estados Terraform y registros de submit
en `data-engineering-capstone-gen6\`. Las métricas son del emulador.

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
| Contrato común Flink/Python | ✅ Fixture compartida de 31 casos; resultados idénticos en JUnit y Python |
| Cierre de ventanas del productor | 🔄 Implementado y probado sin red (fases, huella, ambos shards); publicación pendiente |
| Consumidor continuo PostgreSQL | 🔄 Probado (unitarias e integración en PostgreSQL 16 efímero); activo en gen3, sondeando ambos shards sin eventos; ingesta real pendiente |
| Refresco periódico de la vista | 🔄 Activo en gen3 con `mv_refresh_app`, bitácora `mv_refresh_log` (migración 001); refresco posterior a nuevas filas pendiente |
| Laboratorio gen4 (9 de diciembre) | ✅ Reconstruido con planes auditados (4 y 25 creaciones), idempotencia, job `74c5d561…` RUNNING y perfil `pipeline` saludable; reemplaza a gen3 como laboratorio activo |
| Primer lote integrado (`lote-01`, gen4) | ✅ Publicado por fases (48 + 2 + 10); Bronze 60, PostgreSQL 49 + 7 rechazados, Iceberg 44 + 3 tardíos + 7 inválidos, 4 duplicados descartados; conciliación exacta de las ventanas cerradas y refresco posterior a nuevas filas. Recuperación, replay y auditoría integral pendientes |
| Conciliación híbrida DuckDB | ✅ `app/reconcile_batch.py` + `sql/validation/reconcile_batch.sql`: 19 pruebas (OK y MISMATCH); en gen4, 5 grupos OK contra ambas ramas y el esperado, con `duckdb_app` en READ_ONLY (13/13 pruebas de permisos). Frescura (migración 002) y promedios ponderados incorporados: 25 pruebas; acumulado de `lote-01` + `lote-02` con 8 grupos OK |
| Recuperación de Flink | ✅ Automática (falla del TaskManager, mismo JobID, `chk-66`) y manual (cancelación y Submit con `-RestoreFromCheckpoint`, `chk-71`, job `82d67a56…`) en gen4, sin pérdida ni duplicación |
| Recuperación e idempotencia del consumidor | ✅ SIGKILL con reanudación desde checkpoint y replay desde `TRIM_HORIZON` de un shard sin filas nuevas; duplicado entre lotes descartado en ambas ramas |
| Coherencia AWS (Managed Flink, IAM, Redshift) | 🔄 Validación estática y unitaria (1.4.C): job Java con modo AWS (Glue, S3, propiedades de runtime), artefacto JAR, comodines justificados y `GlueCatalogRead` retirado de Redshift; `terraform validate` OK. Sin ejecución en AWS |
| Conciliación SPLIT y replay endurecido | ✅ Probados sin red (26 y 15 pruebas); no se ejecutaron sobre gen4 |
| Corrida definitiva 1.7 (gen5b, clon limpio) | ✅ Infraestructura con `tflocal apply` literal, integración de 91 registros, Bronze completo, recuperación automática y manual de Flink, replay del consumidor, observabilidad y conciliación de 12 grupos OK; tres evidencias obligatorias obtenidas. Pendiente: versionar los auxiliares usados fuera del repositorio |
| Replay con conexión de auditoría | ✅ `52119e0`: conteos con conexión separada de solo lectura (sin GRANT nuevos); 20 unitarias + 7 de integración en PostgreSQL efímero; ejecutado en gen5b |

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

`CHECKLIST_FINAL.md` (seguimiento interno; no se publica en el repositorio vigente).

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

[Documentación de pre-entregas](../README_PREENTREGAS.md)

Las rutas y comandos de esa documentación corresponden
a la estructura del repositorio utilizada en cada etapa
y no constituyen las instrucciones vigentes del Capstone.

---

## Apéndice A — Presentación del README anterior a la consolidación

> Texto de las secciones iniciales del README hasta el commit `e972041`, conservado sin cambios salvo el nivel de los encabezados. Describía la arquitectura como *objetivo* y con componentes pendientes; el estado vigente está en el [README](../README.md).

## Data Engineering — Real-Time Lakehouse Capstone

### Objetivo

Implementar una arquitectura de procesamiento de datos
en tiempo real, reproducible y auditable, integrando
infraestructura como código, procesamiento streaming,
persistencia analítica y validación de consistencia.

### Arquitectura objetivo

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

### Tecnologías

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

### Arquitectura objetivo en AWS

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

### Estructura del repositorio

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

### Archivos principales

- `docker-compose.yml`: definición de servicios locales.
- `flink-app/pom.xml`: configuración de compilación Java.
- `flink-app/src/main/java/com/dataengineering/LakehouseJob.java`:
  aplicación de procesamiento streaming.
- `ingest-consumer/consumer_kinesis_postgres.py`:
  consumidor Kinesis hacia PostgreSQL.
- `producer/capstone_producer.py`: productor del Capstone
  (solo LocalStack, puerto por laboratorio, manifiesto con huella).
- `app/reconcile_batch.py`: conciliación DuckDB entre PostgreSQL
  e Iceberg, parametrizada por laboratorio.
- Las consultas `query_iceberg.py` y `query_integrated.py`, el
  productor `producer_local_test.py` y el productor de shard fijo
  de la Pre-entrega 05 se trasladaron a `legacy/` (endpoint 4566
  y puertos fijos); sus reemplazos vigentes son los dos archivos
  anteriores (`--partition-key fixed` para concentrar en un shard).
- `CHECKLIST_FINAL.md`: seguimiento de criterios de aceptación,
  controles técnicos y evidencias.

### Seguridad y control de costos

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
