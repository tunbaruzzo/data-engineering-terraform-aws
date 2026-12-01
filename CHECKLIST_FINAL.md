# CHECKLIST DE AUDITORÍA TÉCNICA
## Proyecto Final - Capstone RealTime

- Alumna: Gabriela Baruzzo
- Curso: Data Engineering
- Rama: feature/capstone-realtime
- Commit base: 9b1739c104b5c42a6b5a646e4ec95a749d0c5d3f
- Entorno: LocalStack, Flink, PostgreSQL y DuckDB
- Despliegue real en AWS: fuera del alcance

## 0. PRIORIDADES Y REGLAS DE CIERRE

- **[O] Obligatorio:** requisito explícito de la consigna o control indispensable para demostrarlo y entregar correctamente.
- **[R] Rigor:** mejora técnica que fortalece la solución, su auditoría o la reproducibilidad, sin imponer una implementación adicional no exigida.
- **[D] Deseable:** optimización postergable que no debe bloquear la entrega.

Orden de trabajo: asegurar los [O] y sus dependencias; luego los [R]; finalmente los [D]. Las etiquetas son una clasificación interna de trabajo, no una ponderación oficial de la evaluación. Los análisis expresamente pedidos en el DAAT son [O], aunque también aporten rigor técnico. Una mejora [R] o [D] pasa a ser necesaria si es la única manera de satisfacer un requisito [O].

No marcar un criterio global como cumplido hasta contar con su evidencia de aceptación. Las validaciones estructurales no sustituyen las funcionales. Las referencias repetidas entre criterios y fases son trazabilidad, no tareas independientes.

Estado de partida: cierre de 1.3.8.4. La reorganización y sus pruebas estructurales están validadas; el primer commit y la publicación del Capstone aún están pendientes. No iniciar 1.4 hasta cerrar 1.3.

---

## 1. CRITERIOS DE ACEPTACIÓN GLOBAL

### CA01 - Integridad de Infraestructura

Terraform debe desplegar desde cero, sin intervenciones manuales sobre recursos, la infraestructura que corre en LocalStack.

- [ ] [O] Networking.
- [ ] [O] IAM.
- [ ] [O] S3.
- [ ] [O] Kinesis.
- [ ] [O] Firehose, con entrega de datos crudos a S3.
- [ ] [O] Backend remoto reproducible.
- [ ] [O] Despliegue mediante tflocal apply.
- [ ] [O] Managed Flink definido y validado en Terraform.
- [ ] [O] Glue Catalog definido y validado en Terraform.
- [ ] [O] Redshift Serverless definido y validado en Terraform.

Evidencias: pendientes de auditoría final.

### CA02 - Consistencia de Datos

Demostrar que los eventos llegan con la misma semántica al Lakehouse Iceberg y a PostgreSQL.

- [ ] [O] Productor de eventos sintéticos.
- [ ] [R] Contrato de eventos compartido.
- [ ] [O] Procesamiento de ambos shards.
- [ ] [O] Persistencia en Iceberg.
- [ ] [O] Persistencia en PostgreSQL.
- [ ] [O] Vista materializada actualizada.
- [ ] [O] Consulta DuckDB sobre Iceberg con evidencia.
- [ ] [O] Validación cruzada de métricas.
- [ ] [O] Idempotencia del consumidor PostgreSQL.
- [ ] [O] Idempotencia de la rama Iceberg (sink y recuperación) y coherencia analítica ante duplicados.
- [ ] [O] Gestión coherente de eventos inválidos (se implementa y prueba en 1.6; aceptación en 1.7).

Evidencias: pendientes de auditoría final.

### CA03 - Manejo de Temporalidad

Procesamiento basado en Event Time y gestión de retrasos mediante Watermarks configurados.

- [ ] [O] Event Time.
- [ ] [O] Ventanas temporales.
- [ ] [O] Watermarks parametrizados.
- [ ] [O] Prueba con eventos fuera de orden.
- [ ] [O] Política de eventos demasiado tardíos y conciliación coherente.
- [ ] [R] Persistencia separada de eventos tardíos en Iceberg.
- [ ] [O] Consistencia temporal entre ambas ramas.

Evidencias: pendientes de auditoría final.

### CA04 - Observabilidad

Evidencias de salud y actualización del sistema.

- [ ] [O] Lag de ingesta (llegada a Kinesis hasta inserción analítica).
- [ ] [O] Columna arrival_timestamp actualizada, con captura PostgreSQL.
- [ ] [O] Checkpoints exitosos en Flink.
- [ ] [O] Flink Web UI sin excepciones, con captura de ejecución saludable y checkpoints.
- [ ] [O] Freshness de la capa analítica.
- [ ] [O] Latencia end-to-end diferenciada del lag de ingesta.
- [ ] [R] Último refresco de la vista materializada.
- [ ] [R] Detección de retrasos del consumidor.
- [ ] [O] Análisis de saturación de shards, diferenciando mediciones locales de límites AWS.

Evidencias: pendientes de auditoría final.

### CA05 - Seguridad

Aplicación estricta de IAM y roles de base de datos.

- [ ] [O] Políticas IAM de mínimo privilegio.
- [ ] [O] Auditoría de permisos comodín y eliminación de comodines sobre recursos de producción conforme a la consigna.
- [ ] [O] Roles PostgreSQL diferenciados.
- [ ] [O] Credenciales mediante configuración externa.
- [ ] [O] Exclusión de secretos del repositorio.
- [ ] [O] Exclusión de estados Terraform sensibles.
- [ ] [O] Parametrización de endpoints.
- [ ] [O] Parametrización de nombres de recursos.
- [ ] [O] Parametrización de identificadores de cuenta.

Evidencias: pendientes de auditoría final.

---

## 2. CRITERIOS DE EVALUACIÓN

### CE01 - Completitud

- [ ] [O] Servicios requeridos ejecutados localmente.
- [ ] [O] Servicios exclusivos de AWS definidos en Terraform.
- [ ] [O] Estructura de repositorio conforme a la consigna.

### CE02 - Funcionalidad

- [ ] [O] Pipeline end-to-end demostrado.
- [ ] [O] Evidencias coherentes de una misma ejecución.
- [ ] [O] Consistencia entre Lakehouse y capa analítica.
- [ ] [O] Reproducción desde un entorno limpio.

### CE03 - Calidad de IaC

- [ ] [O] Infraestructura organizada mediante módulos.
- [ ] [O] Backend remoto correctamente configurado.
- [ ] [O] Variables y outputs.
- [ ] [O] Dependencias correctamente definidas.
- [ ] [O] Terraform validate exitoso.
- [ ] [O] Ciclo de vida de infraestructura documentado.

### CE04 - Rigor Técnico

- [ ] [O] Análisis de backpressure.
- [ ] [O] Semántica exactly-once y sus límites.
- [ ] [O] Estrategia de recuperación del estado de Flink.
- [ ] [O] Recuperación del consumidor PostgreSQL e idempotencia del sink.
- [ ] [O] Análisis de saturación de shards.
- [ ] [O] Justificación del dimensionamiento.
- [ ] [O] Análisis de trade-offs y costos.
- [ ] [O] Plan de migración a AWS.

---

## 3. PLAN DE EJECUCIÓN

### 1.1 - Análisis y planificación

- [x] [O] Lectura literal de la consigna.
- [x] [R] Matriz preliminar de cumplimiento.
- [x] [R] Identificación de componentes reutilizables.
- [x] [R] Identificación de faltantes y riesgos.
- [x] [R] Consolidación del plan de trabajo.

### 1.2 - Preparación del repositorio

- [x] [R] Auditoría Git local.
- [x] [R] Verificación del commit remoto.
- [x] [R] Creación de feature/capstone-realtime.
- [x] [R] Conservación de los tres stashes anteriores.
- [x] [R] Conservación de las ramas anteriores.
- [x] [R] Creación y validación inicial de CHECKLIST_FINAL.md.
- [x] [R] Inventario técnico del repositorio.

Evidencia: 01.

### 1.3 - Consolidación del repositorio

#### Organización de componentes

- [x] [O] docker-compose.yml en la raíz.
- [x] [O] Directorio terraform/.
- [x] [O] Directorio flink-app/.
- [x] [O] Directorio ingest-consumer/.
- [x] [O] Directorio producer/ e identificación de productores reutilizables.
- [x] [O] Directorio sql/.
- [x] [O] Definición SQL alternativa de Iceberg (DDL, no ejecutado aún).
- [x] [O] Extracción de consultas SQL de validación.
- [x] [R] Separación del código histórico en legacy/.
- [x] [O] Actualización de referencias e imports.
- [x] [O] Parametrización de la ruta del artefacto Flink.
- [x] [O] Actualización de .gitignore.
- [x] [O] Creación del README transitorio del Capstone.
- [x] [R] Conservación íntegra del README histórico.

#### Validaciones estructurales

- [x] [R] Respaldo externo de estados y planes Terraform.
- [x] [D] Verificación SHA-256 de los 22 archivos respaldados.
- [x] [R] Pruebas unitarias del productor: 10/10.
- [x] [O] Validación de sintaxis Python: 3/3.
- [x] [O] Validación efectiva de imports: 3/3, sin ejecutar main() y con bloqueo de red.
- [x] [O] Validación de Docker Compose y de archivos SQL montados.
- [x] [O] Compilación Maven desde flink-app/.
- [x] [O] Verificación de LakehouseJob.class en flink-app/target/lakehouse-local.jar (162382933 bytes); JAR ignorado por Git.
- [x] [O] Terraform init sin backend remoto.
- [x] [O] Terraform validate de la configuración AWS base.
- [x] [O] Auditoría de archivos sensibles por nombre y artefactos generados; 18/18 rutas de exclusión verificadas. Auditoría de contenido pendiente en 1.4.
- [x] [R] Verificación de integridad del stage inicial: 88 archivos, 2735 inserciones y 2103 eliminaciones, sin cambios fuera del stage ni errores de diff --check; cifras anteriores a esta actualización.
- [x] [R] Captura de la estructura del repositorio (02; previa al cierre).

#### Cierre del bloque

- [x] [O] Guardar y verificar esta versión priorizada de CHECKLIST_FINAL.md, con las evidencias 01 y 02 registradas.
- [x] [O] Incorporar el archivo mediante git add -- CHECKLIST_FINAL.md y validar el stage definitivo con git diff --cached --check; comprobar ausencia de cambios y archivos nuevos fuera del stage, rama correcta y tres stashes intactos.
- [x] [O] Revisar coherencia del README transitorio y del checklist; actualizar únicamente el estado comprobado, sin reescribir el README definitivo.
- [ ] [O] Realizar el primer commit estructural del Capstone.
- [ ] [O] Publicar feature/capstone-realtime en GitHub.
- [ ] [O] Verificar sincronización local/remota y registrar el hash del commit estructural. Cerrar 1.3 únicamente después de esta comprobación.

Evidencias: 01 y 02.

Criterios asociados: CA01, CE01, CE03. Las validaciones de este bloque son estructurales y no sustituyen las pruebas funcionales de aceptación.

### 1.4 - Infraestructura y seguridad

#### Infraestructura local

- [ ] [O] Creación de terraform/environments/local/ y reutilización de módulos.
- [ ] [O] Networking local.
- [ ] [O] IAM local.
- [ ] [O] S3 local.
- [ ] [O] Kinesis local.
- [ ] [O] Firehose local y comprobación de persistencia de datos crudos.
- [ ] [O] Configuración externa del provider LocalStack y aislamiento respecto de AWS real.
- [ ] [O] Parametrización de cantidad de shards, retención y paralelismo en IaC y/o configuración externa correspondiente; valores efectivos coherentes con el DAAT.

#### Backend remoto

- [ ] [O] Backend remoto y bootstrap reproducible.
- [ ] [O] Eliminación del Account ID fijo del backend y configuración externa.
- [ ] [R] Evaluación de compatibilidad de use_lockfile y transición desde DynamoDB, incluyendo bootstrap.
- [ ] [O] Verificar conservación de estados históricos; no migrar ni eliminar recursos existentes.

#### Infraestructura AWS

- [ ] [O] Parametrización de nombres de recursos e identificadores de cuenta.
- [ ] [O] Variables, outputs y dependencias entre módulos.
- [ ] [O] Adaptación del artefacto y configuración Managed Flink al job Java.
- [ ] [O] Validación Managed Flink.
- [ ] [O] Validación Glue Catalog.
- [ ] [O] Validación Redshift Serverless.
- [ ] [O] Verificar en documentación oficial vigente la red de Redshift Serverless según región, Enhanced VPC Routing (EVR), AZ compatibles, subredes e IP libres; partir de las dos subredes privadas existentes y agregar una tercera en una tercera AZ únicamente si corresponde. No asumir que tres AZ son siempre obligatorias ni afectar estados anteriores.
- [ ] [R] Diseñar una tercera subred privada parametrizable para facilitar una futura configuración con EVR, si no es ya necesaria.
- [ ] [O] Permisos y diseño de Streaming Ingestion desde Kinesis.
- [ ] [O] Terraform validate de la arquitectura AWS definitiva, sin despliegue real.

#### Calidad y seguridad IaC

- [ ] [R] Corregir formato Terraform preexistente en modules/flink/main.tf y modules/kinesis/{alarms,iam,main}.tf, bajo terraform/; terraform fmt -check en commit separado.
- [ ] [D] Actualización de comentarios con rutas anteriores en main.tf y backend.tf.
- [ ] [O] Auditoría de los seis Resource = "*" detectados y de otros comodines que aparezcan; distinguir políticas de despliegue de roles del pipeline.
- [ ] [O] Eliminar permisos innecesarios, restringir ARN de recursos de producción y usar acciones explícitas.
- [ ] [O] Verificar cada acción contra AWS Service Authorization Reference; eliminar acciones no requeridas que obliguen a un comodín. Si alguna imprescindible no admite ARN, documentar la limitación, condiciones disponibles y la posible incompatibilidad con la consigna; no declarar CA05 cumplido automáticamente.
- [ ] [O] Auditoría de secretos dentro del código y verificación de mínimo privilegio.

Criterios asociados: CA01, CA05, CE01, CE03.

### 1.5 - Docker y servicios continuos

#### Configuración de servicios

- [ ] [O] Fijar versiones de imágenes para la reproducción desde cero, incluyendo sustitución de latest de LocalStack por una versión compatible y probada.
- [ ] [O] Parametrización de LakehouseJob.java: endpoints, región, stream, buckets y conexiones PostgreSQL; sincronizar paralelismo con 1.4.
- [ ] [O] Actualización de .env.example sin secretos.
- [ ] [O] Consumidor continuo y mecanismo reproducible de refresco de la vista materializada.
- [ ] [R] Automatización del refresco de la vista materializada.
- [ ] [O] Configuración persistente de checkpoints de Flink y mecanismo de recuperación del estado (ubicación, estrategia de reinicio y restauración al recrear el job).
- [ ] [O] Comunicaciones internas entre servicios, dependencias y controles de disponibilidad.
- [ ] [O] Mecanismo reproducible de compilación y submit del job de Flink mediante script documentado o servicio de submit, después de docker compose up y de la infraestructura lista; no depender exclusivamente de copia y ejecución manual del JAR.
- [ ] [R] Mejorar el mecanismo de submit para que sea idempotente y evite duplicar jobs.

#### Contrato de eventos

- [ ] [R] Centralización de esquema y validación en common/event_schema.py; evitar dependencia del consumidor respecto del productor.
- [ ] [O] Alineación del contrato Python con el esquema y semántica Java.
- [ ] [D] Evaluación de imports, PYTHONPATH y empaquetado Python.
- [ ] [R] Ampliación de pruebas unitarias del contrato.

#### Productor sintético

- [ ] [O] Consolidación del productor oficial del Capstone.
- [ ] [O] Generación parametrizable de cantidad y tasa de envío, conforme al dimensionamiento.
- [ ] [O] Generación controlada de eventos duplicados, fuera de orden y demasiado tardíos (mediante productor o herramientas de prueba).
- [ ] [O] Distribución de eventos entre ambos shards.
- [ ] [D] Generación reproducible mediante semilla.
- [ ] [O] Protección contra envíos accidentales a AWS real. No ejecutar producer/producer_flink.py hasta adaptar su publicación a LocalStack.

#### Consultas y herramientas auxiliares

- [ ] [O] Parametrización de app/query_iceberg.py y app/query_integrated.py.
- [ ] [O] Parametrización del productor de prueba de shard fijo si se utiliza para la auditoría.
- [ ] [O] Revisión de credenciales y endpoints locales.
- [ ] [R] Eliminación de dependencias innecesarias entre módulos.

Criterios asociados: CA01, CA02, CA04, CA05, CE02.

### 1.6 - Integridad y temporalidad

#### Deduplicación

- [ ] [O] Incorporación de transaction_id al flujo Flink y deduplicación previa a agregaciones, o mecanismo equivalente que garantice la misma semántica.
- [ ] [R] Estado administrado por Flink, con TTL definido y justificado según retención y horizonte de replay si se usa ese diseño.
- [ ] [O] Documentación de límites de deduplicación y distinción respecto de exactly-once ante fallos.
- [ ] [O] Validación de idempotencia analítica y duplicados por UUID en ambas ramas.

#### Event Time y eventos tardíos

- [ ] [O] Parametrización de ventanas y Watermarks.
- [ ] [R] Gestión de shards y fuentes inactivas (withIdleness o equivalente); comprobar que las ventanas cierren y que la reactivación no altere la semántica.
- [ ] [O] Prueba con eventos fuera de orden.
- [ ] [O] Política explícita de eventos demasiado tardíos, con contabilización y conciliación coherentes.
- [ ] [R] Side output y persistencia Iceberg de late_events; definición SQL y esquema AWS correspondiente si se adopta esta solución.
- [ ] [O] Equivalencia del esquema Java, SQL y AWS de las tablas entregadas.
- [ ] [R] Validación ejecutable del DDL SQL alternativo de Iceberg; no agregar Spark como servicio obligatorio solo para esta prueba.
- [ ] [O] Gestión de eventos inválidos: definir contrato, rechazo y tratamiento equivalente entre ramas; probar aquí y verificar en 1.7 para CA02.

#### Consistencia analítica

- [ ] [O] Generalización de consistency.sql a un conjunto de ventanas esperadas y cerradas; detectar ventanas faltantes sin filtrar solo las existentes en Iceberg.
- [ ] [O] Confirmación de avance de Watermarks, cierre de ventanas, checkpoints, commits Iceberg y actualización de vista materializada antes de comparar.
- [ ] [O] Conciliación de cantidades, importes y promedios, con alcance temporal común y tratamiento explícito de tardíos; ponderar correctamente los promedios si se agregan ventanas y evitar doble conteo.
- [ ] [O] Detección de diferencias entre ramas y validación cruzada mediante DuckDB.

#### Observabilidad

- [ ] [O] Medición del lag de ingesta (Kinesis a inserción analítica).
- [ ] [O] Medición de latencia end-to-end, diferenciada del lag de ingesta.
- [ ] [O] Consulta de Freshness.
- [ ] [R] Registro del último refresco de la vista materializada y detección de retrasos del consumidor.
- [ ] [O] Medición de distribución por shard para el análisis de hot shards.

#### Fortalecimiento de pruebas

- [ ] [O] Revisión del script de recuperación PostgreSQL y prueba de rollback antes del commit, recuperación y replay de un registro confirmado sin duplicación.
- [ ] [D] Paginación general de búsqueda de registros Kinesis; si es necesaria para probar de forma fiable la carga elegida, pasa a ser [O].
- [ ] [O] Fortalecer scripts/verify_idempotent_replay.py: localizar registros de prueba de ambos shards de forma fiable, sin depender de que aparezcan entre los primeros 100 ni aceptar una prueba parcial como exitosa.

Criterios asociados: CA02, CA03, CA04, CE02, CE04.

### 1.7 - Despliegue y auditoría integral

- [ ] [O] Publicar el commit a auditar y clonar desde GitHub en directorio independiente; no copiar el directorio local ni reutilizar sus artefactos.
- [ ] [O] Aislamiento de estados, volúmenes, proyectos Docker y puertos respecto del entorno anterior.
- [ ] [O] Instalación reproducible de dependencias y compilación desde código fuente.
- [ ] [O] Despliegue limpio mediante Docker Compose.
- [ ] [O] Inicialización reproducible del backend local y ejecución de tflocal apply.
- [ ] [O] Validación de infraestructura AWS sin apply.
- [ ] [O] Ejecución end-to-end y verificación de persistencia de datos crudos.
- [ ] [O] Demostrar recuperación real de estado de Flink desde checkpoints persistentes, con estrategia de reinicio y verificación de continuidad sin duplicaciones; no sustituir esta prueba por la recuperación PostgreSQL.
- [ ] [O] Validación de recuperación PostgreSQL.
- [ ] [O] Validación de eventos duplicados, inválidos, fuera de orden y demasiado tardíos.
- [ ] [O] Validación de consistencia analítica y mínimo privilegio PostgreSQL.
- [ ] [O] Medición de lag y Freshness.
- [ ] [O] Captura Flink Web UI: job saludable, sin excepciones, y checkpoints exitosos visibles (una o varias capturas si es necesario).
- [ ] [O] Captura PostgreSQL: registros con arrival_timestamp actualizado y lag de ingesta verificable.
- [ ] [O] Captura DuckDB: consulta sobre Iceberg con datos persistidos; acompañar con consulta de conciliación.
- [ ] [R] Prueba controlada de concentración por shard y límites de emulación LocalStack.
- [ ] [O] Evidencias y métricas coherentes de la misma ejecución, incluyendo despliegue tflocal, terraform validate AWS, Firehose/S3, temporalidad y recuperación.
- [ ] [O] Documentación del apagado seguro del entorno aislado.

Criterios asociados: CA01 a CA05, CE01 a CE04.

### 1.8 - Documentación técnica

#### README reproducible

- [ ] [O] README con prerrequisitos y configuración externa; secuencia operativa comenzando con docker compose up, bootstrap, tflocal apply, compilación/submit, ejecución del consumidor y productor, consultas de validación, terraform validate AWS y apagado seguro.
- [ ] [O] Rutas y comandos verificados en clon desde GitHub.

#### DAAT

- [ ] [O] Diagrama de arquitectura local y arquitectura objetivo AWS, con ramas histórica, caliente y cruda.
- [ ] [O] Configuración crítica del sistema, coherente con las variables y outputs reales.
- [ ] [R] Documentación explícita del contrato de eventos.
- [ ] [O] Justificación de shards, retención y paralelismo.
- [ ] [O] Justificación de checkpoints y Watermarks.
- [ ] [R] Justificación del TTL de deduplicación, si se implementa.
- [ ] [O] Documentación de semántica exactly-once, idempotencia y sus límites.
- [ ] [O] Análisis de backpressure y recuperación ante fallos, incluyendo estrategia de reinicio y restauración de Flink.
- [ ] [O] Análisis de hot shards y distinción entre concentración local y saturación real de AWS.
- [ ] [O] Análisis de trade-offs y costos.
- [ ] [O] Analizar lectura compartida por shard de Kinesis y verificar cuotas oficiales vigentes (caudal y llamadas GetRecords), modalidades reales de lectura de Flink, consumidor PostgreSQL y Firehose; comparar consumo estándar y Enhanced Fan-Out, capacidad dedicada y costos según modo de capacidad y tarifas AWS. Relacionar concurrencia, hot shards, lag y backpressure; distinguir concentración de eventos de saturación real. No extrapolar mediciones de LocalStack a AWS.
- [ ] [O] Justificación de mínimo privilegio y resultado de auditoría de comodines; no presentar excepciones como cumplimiento automático.
- [ ] [O] Documentación del ciclo de vida Terraform.
- [ ] [O] Plan de migración de endpoints y credenciales, catálogo JDBC a Glue, Flink local a Managed Service for Apache Flink y consumidor/PostgreSQL a Redshift Serverless con Streaming Ingestion.
- [ ] [O] Limitaciones del entorno local frente a AWS.
- [ ] [O] Evidencias de Flink UI, PostgreSQL y DuckDB, métricas de lag/checkpoints/freshness y conciliación.
- [ ] [O] Documento de Arquitectura y Auditoría Técnica completo en PDF, con enlaces accesibles al repositorio y evidencias.

Referencias técnicas para revisar durante la implementación:

- Redshift Serverless (EVR, AZ y subredes): https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-usage-considerations.html
- Kinesis GetRecords: https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetRecords.html
- Cuotas de Kinesis: https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html
- Enhanced Fan-Out: https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html
- Precios de Kinesis: https://aws.amazon.com/kinesis/data-streams/pricing/
- AWS IAM Service Authorization Reference: https://docs.aws.amazon.com/service-authorization/latest/reference/reference_policies_actions-resources-contextkeys.html

Criterios asociados: CE01 a CE04.

### 1.9 - Auditoría y presentación

- [ ] [O] Auditoría de criterios de aceptación y evaluación.
- [ ] [O] Revisión de secretos y archivos versionados.
- [ ] [O] Incorporación de evidencias definitivas y verificación del repositorio remoto.
- [ ] [O] Verificar integración de Pre-entrega 04, Pre-entrega 05 (PR #4) y Pre-entrega 06 (PR #5) a main, respetando la estrategia acordada de merge commit. Gestionar esas integraciones por separado y no modificar main ni ramas anteriores sin autorización.
- [ ] [O] Verificar genealogía del commit base y que el diff y la lista de commits del PR contengan únicamente los cambios del Capstone previstos; si el historial se integró de otro modo, revisar diferencias antes de abrir el PR.
- [ ] [O] Pull Request del Proyecto Final.
- [ ] [O] Integración del Capstone a main mediante merge commit, previa autorización expresa, y verificación de la versión vigente en GitHub ANTES de enviar el PDF.
- [ ] [O] Permalinks al commit definitivo, enlaces accesibles y comprobación de que main contiene los archivos y evidencias referenciados.
- [ ] [O] Revisión del PDF y presentación del archivo final.

---

## 4. EVIDENCIAS

Directorio: evidencias/proyecto-final/

| ID | Archivo | Descripción | Criterio |
| -- | ------- | ----------- | -------- |
| 01 | 01_creacion_rama_capstone.png | Creación y validación de la rama | Control de versiones |
| 02 | 02_estructura_repositorio_capstone.png | Estructura modular, organización SQL y validación del stage previo al cierre | CE01, CE03 (estructural) |

Evidencias obligatorias pendientes (numeración al momento de captura): Flink Web UI con ejecución saludable y checkpoints; PostgreSQL con arrival_timestamp y lag; DuckDB consultando Iceberg. Complementar con freshness, conciliación y despliegue reproducible.

Las capturas se conservan externamente durante el desarrollo y se incorporarán al repositorio antes de la auditoría definitiva. Las evidencias de las pre-entregas no sustituyen las pruebas de aceptación del Capstone. La evidencia 02 corresponde al stage anterior a la actualización final del checklist, no a la validación definitiva del commit.

---

## 5. RESTRICCIONES OPERATIVAS

Todas las restricciones siguientes son de cumplimiento obligatorio en este plan de trabajo:

- No desplegar recursos en AWS real ni ejecutar terraform apply o destroy contra AWS.
- No eliminar contenedores ni volúmenes anteriores; no ejecutar down -v sobre entornos históricos.
- No destruir infraestructura existente.
- No aplicar ni eliminar los stashes anteriores.
- No modificar ramas de entregas anteriores ni main sin autorización expresa.
- No exponer credenciales ni archivos .env.
- No versionar estados, planes ni artefactos compilados.
- No eliminar estados, respaldos históricos ni carpetas antiguas durante la reorganización.
- No migrar estados históricos sin una estrategia validada.
- Mantener un único README técnico vigente y conservar README_PREENTREGAS.md como documentación histórica. No incorporar fechas académicas, reclamos ni demoras al README ni al DAAT.
- Preservar la genealogía de los commits y no reescribir el historial de Git. Usar git add con rutas explícitas y git --no-pager cuando corresponda.
- Utilizar un clon independiente obtenido desde GitHub para la prueba desde cero; no copiar el directorio local.
- Diferenciar validaciones estructurales de funcionales y no afirmar resultados no comprobados.
- Priorizar los requisitos explícitos de la consigna y sus dependencias por encima de mejoras opcionales.

---

## 6. ENTREGABLE FINAL

Documento de Arquitectura y Auditoría Técnica (DAAT).

Nombre: Gabriela_Baruzzo_Capstone_RealTime.pdf

Formato: PDF.

Modalidad: entrega exclusiva del archivo PDF, después de verificar la integración autorizada del Capstone a main y la accesibilidad de los enlaces.
