# CHECKLIST DE AUDITORÍA TÉCNICA
## Proyecto Final - Capstone RealTime

- Alumna: Gabriela Baruzzo
- Curso: Data Engineering
- Rama: feature/capstone-realtime
- Commit base: 9b1739c104b5c42a6b5a646e4ec95a749d0c5d3f
- Últimos commits publicados: 1a31033 (feat(capstone): implement event-time processing and consolidated producer) y, el 09/12/2026, el commit del bloque 1.5.C (consumidor continuo, contrato común, refresco de la vista y cierre de ventanas); confirmar con `git log`
- Entorno: LocalStack, Flink, PostgreSQL y DuckDB
- Despliegue real en AWS: fuera del alcance

## 0. PRIORIDADES Y REGLAS DE CIERRE

- **[O] Obligatorio:** requisito explícito de la consigna o control indispensable para demostrarlo y entregar correctamente.
- **[R] Rigor:** mejora técnica que fortalece la solución, su auditoría o la reproducibilidad, sin imponer una implementación adicional no exigida.
- **[D] Deseable:** optimización postergable que no debe bloquear la entrega.

Orden de trabajo: asegurar los [O] y sus dependencias; luego los [R]; finalmente los [D]. Las etiquetas son una clasificación interna de trabajo, no una ponderación oficial de la evaluación. Los análisis expresamente pedidos en el DAAT son [O], aunque también aporten rigor técnico. Una mejora [R] o [D] pasa a ser necesaria si es la única manera de satisfacer un requisito [O].

No marcar un criterio global como cumplido hasta contar con su evidencia de aceptación. Las validaciones estructurales no sustituyen las funcionales. Las referencias repetidas entre criterios y fases son trazabilidad, no tareas independientes.

### Estados de avance

| Estado | Significado |
| ------ | ----------- |
| PENDIENTE | Sin implementación suficiente para el requisito. |
| EN CURSO | Implementación parcial o con cambios locales sin commit. |
| IMPLEMENTADO | El código o la configuración existen; no se ejecutaron en el Capstone. |
| COMPILADO | Implementado y compilado o validado estáticamente; sin ejecución funcional. |
| VALIDADO-HIST | Validado en una pre-entrega; reutilizable, pero no sustituye la aceptación del Capstone. |
| VALIDADO-CAPSTONE | Ejecutado y verificado en un laboratorio del Capstone; sujeto a la validación integral de 1.7. |
| VALIDADO-ESTÁTICO | Validado sin ejecución (p. ej., `terraform validate` de recursos solo AWS). |
| NO APLICABLE | Casilla marcada porque el requisito no corresponde; no es una validación. |

Casillas: en las fases 1.1 a 1.9, `[x]` indica VALIDADO-CAPSTONE o tarea cerrada. Los criterios globales CA/CE permanecen `[ ]` hasta la auditoría integral 1.7, aunque tengan avances registrados. Cierre 1.8.3 (10/12): auditoría integral y contraste literal completados; los ítems CA/CE con evidencia quedan marcados (sección 3.1).

Laboratorios referidos: **L4568** = `data-engineering-capstone-final` (principal: LocalStack 4568, PostgreSQL 5433, Flink UI 8081); **L4569** = `data-engineering-capstone-rebuild` (reconstrucción independiente: LocalStack 4569; solo se inició LocalStack); **gen3** = `data-engineering-capstone-gen3` (nueva generación, puertos 4570/5435/8083; desplegada el 08/12/2026 en 1.5.3.B.2 y activa al cierre del bloque).

Estado de partida histórico: cierre de 1.3.8.4 (1.3 cerrado y publicado en 80f25f4/93737af). Estado vigente: ver sección 7.

---

## 1. CRITERIOS DE ACEPTACIÓN GLOBAL

### CA01 - Integridad de Infraestructura

Terraform debe desplegar desde cero, sin intervenciones manuales sobre recursos, la infraestructura que corre en LocalStack.

- [x] [O] Networking. — VALIDADO-CAPSTONE (L4568 y L4569; ver 1.4). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: gen5b `evidence-17\01_deploy_tflocal_apply.log` (`tflocal apply` literal, 25/25) y gen6 `01b_deploy_applytool_tflocal_salida_completa.txt` (25/0/0, idempotencia 0); VPC, 2 subredes y endpoint S3.
- [x] [O] IAM. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-CAPSTONE (L4568 y L4569); auditoría de mínimo privilegio pendiente (CA05). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: gen5b `evidence-17\01_deploy_tflocal_apply.log` (`tflocal apply` literal, 25/25) y gen6 `01b_deploy_applytool_tflocal_salida_completa.txt` (25/0/0, idempotencia 0); mínimo privilegio en CA05.
- [x] [O] S3. — VALIDADO-CAPSTONE (L4568 y L4569). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: gen5b `evidence-17\01_deploy_tflocal_apply.log` (`tflocal apply` literal, 25/25) y gen6 `01b_deploy_applytool_tflocal_salida_completa.txt` (25/0/0, idempotencia 0); buckets `lakehouse` y del backend.
- [x] [O] Kinesis. — VALIDADO-CAPSTONE (2 shards, retención 24 h). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: gen5b `evidence-17\01_deploy_tflocal_apply.log` (`tflocal apply` literal, 25/25) y gen6 `01b_deploy_applytool_tflocal_salida_completa.txt` (25/0/0, idempotencia 0); 2 shards ACTIVE, retención 24 h.
- [x] [O] Firehose, con entrega de datos crudos a S3. — VALIDADO-CAPSTONE solo en L4569 (6/6 y 1/1 con prefijo final); corrección no trasladada a L4568. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: prefijo `bronze/ingesta/`; Bronze 91/91 por contenido y multiplicidad (gen5b `evidence-17\23_bronze_completo.txt`); gen6 `10_verify_bronze.json` 10/10.
- [x] [O] Backend remoto reproducible. — VALIDADO-CAPSTONE (bootstrap 4/4, use_lockfile, locking concurrente). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: bootstrap 4/4 con `use_lockfile` en gen5b y gen6 (gen6 `00_bootstrap_sin_sesion.log`).
- [x] [O] Despliegue mediante tflocal apply. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Los apply auditados usaron el override generado por tflocal y luego `terraform apply` sobre un plan guardado; falta la invocación literal de `tflocal apply` desde un clon limpio. VALIDADO-1.7 (gen5b, 09/12): `tflocal apply` literal del plan auditado desde el clon limpio, 25/25, código 0, idempotencia 0 cambios (con una variante temporal del script). IMPLEMENTADO y VALIDADO MEDIANTE PRUEBAS AISLADAS (10/12): opción versionada `Deploy-CapstoneInfrastructure.ps1 -ApplyTool tflocal` con la misma lógica más el control del hash del plan tras el apply; `tests/deploy/Test-DeployTflocalApply.ps1` 19/19 (parser PowerShell 5.1; 3 mutaciones detectadas). PENDIENTE DE VALIDACIÓN: ejecución de la opción versionada contra un laboratorio (ver 1.7). PRUEBA DE REPRODUCIBILIDAD gen6 (10/12, clon nuevo de `523556b`, LocalStack 4573): `-ApplyTool tflocal` ejecutado: plan 25 CREATE / 0 / 0 (`A283D8FF…99E2`), `tflocal apply` literal código 0, 25 agregados, plan con el mismo SHA256 tras el apply, idempotencia 0 cambios.
- [x] [O] Managed Flink definido y validado en Terraform. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: definido como PyFlink/ZIP histórico; adaptación al JAR Java pendiente. Cierre 1.8.3 (10/12): VALIDADO-ESTÁTICO: aplicación Java/JAR (1.4.C); `validate` estático (evidencia 24; repetido en 1.8.2 sobre `4fda868`, cuyo Terraform solo agrega comentarios respecto de `ae1ab8d`/`52119e0`). Sin ejecución en AWS.
- [x] [O] Glue Catalog definido y validado en Terraform. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (validate base en 1.3); validación definitiva pendiente. Cierre 1.8.3 (10/12): VALIDADO-ESTÁTICO: base y tabla Glue; `validate` estático (evidencia 24; repetido en 1.8.2 sobre `4fda868`, cuyo Terraform solo agrega comentarios respecto de `ae1ab8d`/`52119e0`). Sin ejecución en AWS.
- [x] [O] Redshift Serverless definido y validado en Terraform. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (validate en Pre-entrega 06, evidencia 36); revisión de red/AZ y validate definitivo pendientes. Cierre 1.8.3 (10/12): VALIDADO-ESTÁTICO: namespace y workgroup, 2 subredes en 2 AZ sin EVR; `validate` estático (evidencia 24; repetido en 1.8.2 sobre `4fda868`, cuyo Terraform solo agrega comentarios respecto de `ae1ab8d`/`52119e0`). Sin ejecución en AWS.

Evidencias: pendientes de auditoría final. Capturas de ejecución del Capstone (05k–05n) conservadas externamente; existencia física pendiente de verificar. Avance 1.8.2 (10/12): 05k, 05l y 05m existen fuera del repositorio; 05n no existe y se reemplaza por la evidencia textual de Bronze de la corrida definitiva (`evidence-17\23_bronze_completo.txt`, 91/91).

### CA02 - Consistencia de Datos

Demostrar que los eventos llegan con la misma semántica al Lakehouse Iceberg y a PostgreSQL.

- [x] [O] Productor de eventos sintéticos. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: `producer/producer_local_test.py` restringido a LocalStack; `producer/producer_flink.py` publica a un stream AWS fijo sin endpoint (no ejecutar). Productor oficial pendiente. Avance 1.8.2 (10/12): `producer_flink.py` ya no publica (rechazo probado sin red); `producer_local_test.py` trasladado a `legacy/producer/`; productor vigente `producer/capstone_producer.py` (usado en gen5b y gen6). Marca pendiente del contraste literal con la consigna. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `producer/capstone_producer.py` publicó lotes 01–03 en gen5b (`publish-gen5b-*.jsonl`) y `gen6-humo`; `producer_flink.py` ya no publica (1.8.2).
- [x] [R] Contrato de eventos compartido. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE: el consumidor importa `validate_event` desde `producer/producer_flink.py` mediante `sys.path`; no existe `common/`. Avance 1.5.C (08/12): IMPLEMENTADO y PROBADO. `common/event_contract.py` (mismas reglas y orden que `EventContract.java`) usado por el consumidor y el productor; el consumidor ya no depende del productor. Fixture compartida `tests/fixtures/contract_cases.jsonl` (31 casos con resultado esperado explícito) leída por JUnit (17/17) y por Python: resultados idénticos, sin cambios en la lógica Java. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `common/event_contract.py` y fixture común de 31 casos (JUnit y Python idénticos), usado por productor y consumidor.
- [x] [O] Procesamiento de ambos shards. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST en el consumidor (Pre-entrega 06, evidencias 32–35); Flink y Firehose en el Capstone pendientes con el mismo lote. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: ambos shards en PostgreSQL (38/39 filas, gen5b `evidence-17\18_observabilidad.txt`), Flink (2 splits) y Bronze 91/91.
- [x] [O] Persistencia en Iceberg. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (Pre-entregas 05/06); pendiente en el Capstone. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `transaction_metrics` 11 y `late_events` 5 (06d, `06d_reconcile_captura.json`).
- [x] [O] Persistencia en PostgreSQL. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (Pre-entrega 06); pendiente en el Capstone. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: 77 filas + 7 rechazados (06c, evidencia 18).
- [x] [O] Vista materializada actualizada. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (Pre-entrega 06, evidencias 25–27); pendiente en el Capstone. F06-04: demostrar un refresco posterior a la llegada de nuevos registros. Avance 1.5.C (08/12): servicio `mv-refresh` activo en gen3 con `mv_refresh_app` y `REFRESH ... CONCURRENTLY` cada 30 s; bitácora `analytics.mv_refresh_log` con refrescos OK (0 filas, sin eventos). Refresco posterior a nuevas filas (F06-04) pendiente del primer lote. VALIDADO-CAPSTONE (09/12, gen4): refrescos posteriores a la llegada de `lote-01` (49 filas) y `lote-02` (64 filas), con `mv_refresh_log` y frescura comprobada por la conciliación; evidencias en `capstone-runs\data-engineering-capstone-gen4\evidence-recovery\`.
- [x] [O] Consulta DuckDB sobre Iceberg con evidencia. — VALIDADO-HIST (evidencias 05/19, 06/19 y 06/30); scripts con endpoint `localhost:4566` fijo. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: captura 06d (DuckDB sobre Iceberg vía catálogo JDBC) + `06d_reconcile_captura.json`.
- [x] [O] Validación cruzada de métricas. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO parcialmente (`sql/validation/consistency.sql`); generalización pendiente (1.6). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `app/reconcile_batch.py`, 12 grupos OK, diferencia 0/0.00 (gen5b `evidence-17\22_reconcile_final.json`); negativos 19 y 20.
- [x] [O] Idempotencia del consumidor PostgreSQL. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (evidencias 06/24, 06/35 y 06/43); revalidación integral pendiente. `ON CONFLICT DO NOTHING` por sí solo no prueba la consistencia integral. Avance 1.5.C (08/12): consumidor continuo probado contra PostgreSQL 16 efímero: relectura idempotente, solapamiento con duplicado por `transaction_id`, checkpoint monótono por shard. Revalidación con eventos en gen3 pendiente. VALIDADO-CAPSTONE (09/12, gen4): duplicado exacto de `lote-01` descartado (1 fila por `transaction_id`); replay desde TRIM_HORIZON del shard 1 (38 leídos, 0 válidos y 0 rechazados nuevos, checkpoint restablecido en la secuencia respaldada); conciliación posterior OK; evidencias en `capstone-runs\data-engineering-capstone-gen4\evidence-recovery\`.
- [x] [O] Idempotencia de la rama Iceberg (sink y recuperación) y coherencia analítica ante duplicados. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO (1.6, COMPILADO sin commit): Flink propaga `transaction_id` y deduplica con estado administrado antes de las ventanas (`EventRouting.DeduplicateAndClassify`, TTL 24 h); probado con harness, sin ejecución en gen3. Idempotencia del sink Iceberg ante recuperación y coherencia con PostgreSQL pendientes de 1.7. Antes de 1.6: Flink no propagaba `transaction_id` ni deduplicaba; el modo EXACTLY_ONCE de checkpoints no cubre duplicados de origen. VALIDADO-CAPSTONE (09/12, gen4): sin agregados duplicados tras la restauración automática (falla del TaskManager, `chk-66`) ni tras la manual (`chk-71`, nuevo job); duplicado exacto de `lote-01` descartado tras la restauración (`duplicateEventsDiscarded` 1, `lateEvents` 0); conciliación acumulada de 8 grupos OK; evidencias en `capstone-runs\data-engineering-capstone-gen4\evidence-recovery\`.
- [x] [O] Gestión coherente de eventos inválidos (se implementa y prueba en 1.6; aceptación en 1.7). — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE: la tabla `analytics.kinesis_rejected_events` y su GRANT existen en `sql/preentrega06.sql`, pero ningún componente inserta en ella; el consumidor lanza `ValueError` y aborta la corrida ante un evento inválido. F06-04: conectar efectivamente la tabla. Rama Flink (1.6, COMPILADO): parser tolerante con motivo explícito y cuarentena Iceberg `invalid_events`; rama PostgreSQL sin cambios. Avance 1.5.C (08/12): rama PostgreSQL IMPLEMENTADA y PROBADA en base efímera: los inválidos se insertan en `kinesis_rejected_events` con motivo del contrato común, bytes crudos y stream/shard/secuencia, en la misma transacción que los válidos y el checkpoint. Inserción con eventos reales pendiente del primer lote. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: mismo contrato en ambas ramas; 7 rechazados en PostgreSQL y 7 en `invalid_events` (evidencias 18 y 22).

Evidencias: pendientes de auditoría final.

### CA03 - Manejo de Temporalidad

Procesamiento basado en Event Time y gestión de retrasos mediante Watermarks configurados.

- [x] [O] Event Time. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO y VALIDADO-HIST (Pre-entregas 04/05). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: ventanas por `timestamp` del evento (UTC); 12 grupos 11:59–12:05 (evidencia 22).
- [x] [O] Ventanas temporales. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (tumbling 60 s por `eventType`); VALIDADO-HIST. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: tumbling 60 s por tipo; 12 grupos conciliados (evidencia 22).
- [x] [O] Watermarks parametrizados. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6, sin commit): `JobSettings` con variables `FLINK_*` opcionales y validadas; watermarks por shard en `fromSource`. Antes de 1.6: ventana (60 s), desorden (10 s) e idleness (30 s) eran constantes en `LakehouseJob.java`. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `JobSettings` (`FLINK_*`), desorden 10 s, idleness 30 s; watermark observado (13, 18).
- [x] [O] Prueba con eventos fuera de orden. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE en el Capstone. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: lotes 01–03 con eventos fuera de orden (manifiestos con huella) conciliados OK (22).
- [x] [O] Política de eventos demasiado tardíos y conciliación coherente. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6): allowed lateness 0 parametrizable; tardíos a salida lateral con motivo; conciliación pendiente de 1.6/1.7. Antes de 1.6 no había side output ni allowed lateness. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: watermark verificado antes de publicar tardíos (13, 15); 5 tardíos en `late_events`; PostgreSQL = Iceberg + tardíos (22).
- [x] [R] Persistencia separada de eventos tardíos en Iceberg. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6): tabla `late_events` creada por el job; sin ejecución en gen3. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `late_events` 5 (06d). DDL documental `sql/iceberg/02` validado solo estáticamente (1.8.2).
- [x] [O] Consistencia temporal entre ambas ramas. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: misma alineación UTC de ventanas en ambas ramas; conciliación 22. Riesgo residual del watermark tras restaurar: DAAT (1.8-7).

Evidencias: pendientes de auditoría final.

### CA04 - Observabilidad

Evidencias de salud y actualización del sistema.

- [x] [O] Lag de ingesta (llegada a Kinesis hasta inserción analítica). — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (evidencia 06/28); pendiente en el Capstone. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: llegada a Kinesis vs `arrival_timestamp`: p50 ≈ 440 ms, p95 768/821 ms por shard (06c, evidencia 18).
- [x] [O] Columna arrival_timestamp actualizada, con captura PostgreSQL. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (`approximate_arrival_timestamp`); VALIDADO-HIST; captura del Capstone pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: captura 06c.
- [x] [O] Checkpoints exitosos en Flink. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (evidencias 05/16 y 06/16); configuración persistente del Capstone sin commit y sin checkpoint del job final. VALIDADO-CAPSTONE (09/12, gen4): job `74c5d561…` con 71 checkpoints completados y 0 fallidos; job restaurado `82d67a56…` con checkpoints completados y 0 fallidos. Captura pendiente.
- [x] [O] Flink Web UI sin excepciones, con captura de ejecución saludable y checkpoints. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: 06a (job `161fbf3c…` RUNNING, 10 tareas activas) y 06b (25 checkpoints completados, 0 fallidos, `Restored: 1` = sin reinicios desde la restauración manual). La pestaña Exceptions no figura en las capturas: la ausencia de excepciones se acredita en texto con gen5b `evidence-17\13_flink_manual_restore.txt` (`exceptions 0` tras restaurar) y `18_observabilidad.txt` (`161fbf3c…` excepciones 0). Acompañar 06a/06b con esas dos evidencias en el DAAT.
- [x] [O] Freshness de la capa analítica. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (evidencia 06/29); pendiente en el Capstone. VALIDADO-CAPSTONE (09/12, gen4): `app/reconcile_batch.py` informa el último refresco OK (id, fin, filas y máximo `arrival_timestamp`) y lo contrasta con la vista y con los manifiestos (migración 002).
- [x] [R] Latencia end-to-end diferenciada del lag de ingesta. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): reclasificado [O]→[R]: no lo exige la consigna (define el lag como llegada a Kinesis → inserción analítica); rigor. VALIDADO-CAPSTONE: evidencia 18 (horas de publicación vs snapshots Iceberg; publicación→commit 16–56 s); distinta del lag de ingesta. `end_to_end_ms` del evento no es latencia real (event_time sintético). Método al DAAT.
- [x] [R] Último refresco de la vista materializada. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Avance 1.5.C (08/12): IMPLEMENTADO y activo en gen3: `analytics.mv_refresh_log` (inicio, fin, filas, máximo `arrival_timestamp`, OK/FAILED; un fallo nunca queda como OK). Validación con datos pendiente. VALIDADO-CAPSTONE (09/12, gen4): leído por `duckdb_app` (migración 002) y comprobado contra la vista visible en cada conciliación.
- [x] [R] Detección de retrasos del consumidor. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE (relacionado con F06-05: monitoreo de errores del consumidor continuo). Avance 1.5.C (08/12): IMPLEMENTADO: estadísticas por shard cada 30 s (`MillisBehindLatest`, leídos, válidos, duplicados, inválidos, reintentos, errores, limitaciones de cupo, iteradores vencidos) y por lote (llegada y latencia de extremo a extremo). Medición con eventos pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `millis_behind_latest` 0 por shard, errores 0 (06c, evidencia 18).
- [ ] [O] Análisis de saturación de shards, diferenciando mediciones locales de límites AWS. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.

Evidencias: pendientes de auditoría final.

### CA05 - Seguridad

Aplicación estricta de IAM y roles de base de datos.

- [x] [O] Políticas IAM de mínimo privilegio. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. F06-01: reducir o justificar los permisos adicionales del consumidor. VALIDADO-ESTÁTICO (09/12, 1.4.C): `GlueCatalogRead` retirado del rol de Redshift (sin SQL que lo use; consulta del Lakehouse en AWS con Athena) junto con sus variables; región de Glue parametrizada (`var.aws_region`); `CreateApplication` acotado además con `aws:TagKeys`. `terraform validate` OK. Sin ejecución en AWS: CA05 no se declara cumplido automáticamente (excepciones justificadas en el README, sección 1.4.C).
- [x] [O] Auditoría de permisos comodín y eliminación de comodines sobre recursos de producción conforme a la consigna. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Recuento actual (08/12): 5 `Resource = "*"` (`environments/dev/athena_query_iam.tf:77`; `environments/dev/flink_management_iam.tf:34, 71, 116`; `modules/redshift/iam.tf:118`). Difiere de los seis registrados en 1.4; conciliar. F06-01: `kinesis:ListStreams` con `resources = ["*"]` (sid `KinesisListStreams`, `modules/redshift/iam.tf:118`): eliminar si no se usa; si es necesaria, justificar su alcance con la Service Authorization Reference. VALIDADO-ESTÁTICO (09/12, 1.4.C): 5 `Resource = "*"` reales (la sexta coincidencia del recuento anterior era un comentario). Todos sin tipo de recurso en la Service Authorization Reference: `kinesis:ListStreams` (incluida además en la política oficial de Streaming Ingestion; se conserva justificada), `kinesisanalytics:CreateApplication` (solo condiciones `aws:RequestTag`/`aws:TagKeys`, coherentes con las etiquetas del módulo) y `ListApplications`, `athena:ListWorkGroups`/`ListDataCatalogs`; `ce:GetCostAndUsage` admite `billingview` [D], se conserva en la política de costos del grupo humano. Tabla en el README (1.4.C). Avance 1.8.2 (10/12): CORRECCIÓN de la auditoría 1.8.1: no los 5 carecen de tipo de recurso. `ce:GetCostAndUsage` (nivel Read) admite opcionalmente `billingview` y `aws:ResourceTag`; se conserva `*` porque la documentación no publica un ARN literal de la vista PRIMARY (se obtiene con `ListBillingViews`) y porque es lectura de costos para el grupo humano, no acceso a recursos del pipeline. Justificación en `flink_management_iam.tf`; recomendación productiva [D]: acotarlo a la vista PRIMARY en AWS real. Clasificación: 4 listados sin recurso (`kinesis:ListStreams`, `athena:ListWorkGroups`/`ListDataCatalogs`, `kinesisanalytics:ListApplications`), 1 creación condicionada por etiquetas (`CreateApplication`), 1 consulta de costos. Ninguno concede acceso a datos de recursos productivos.
- [x] [O] Roles PostgreSQL diferenciados. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (ocho roles; evidencias 06/06–06/10 y 06/41); revalidación integral pendiente. F06-06: matriz de permisos esperados por rol y verificación de privilegios efectivos con pruebas positivas y negativas. F06-02: comentar los bloques de privilegios del SQL. Avance 1.5.C (08/12): F06-06: matriz de permisos efectivos probada en PostgreSQL 16 efímero (positivas y negativas para `ingestion_app`, `mv_refresh_app` y `analytics_reader`; `tests/test_ingest_consumer.py`). F06-02: migración 001 comentada por bloques. Revalidación en el laboratorio integral pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: 8 roles; matriz positiva/negativa en PostgreSQL efímero con los scripts del init (última ejecución real 10/12) y `duckdb_app` 16/16 (gen4); SQL de roles sin cambios posteriores.
- [x] [O] Credenciales mediante configuración externa. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (`.env` ignorado, `required_env` en Python, `requiredEnv` en Java, `:?` en Compose). Cierre 1.8.3 (10/12): VALIDADO: `.env` ignorado; `.env.example` solo con marcadores (verificado 1.8.3); contraseñas aleatorias por laboratorio.
- [ ] [O] Exclusión de secretos del repositorio. — EN CURSO: auditoría por nombre en 1.3; auditoría de contenido pendiente. Cierre 1.8.3 (10/12): abierto — se resuelve en 1.9 (estado final del repositorio).
- [x] [O] Exclusión de estados Terraform sensibles. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO: estados y planes privados fuera del repositorio; verificación final pendiente. Cierre 1.8.3 (10/12): VALIDADO: `git ls-files` sin tfstate, tfplan, `.env`, JAR ni ZIP (1.8.3); estados en `capstone-runs` fuera del repositorio.
- [x] [O] Parametrización de endpoints. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: Terraform local usa `var.localstack_endpoint`; Java usa variable de entorno con guarda interna `http://localstack:4566`; consumidor y `producer_local_test.py` aceptan solo el puerto 4566 del host; `app/query_iceberg.py`, `app/query_integrated.py` y `tests/tools/producer_lakehouse_fixed_shard.py` fijan `localhost:4566`; `backend.local.hcl` versionado apunta a 4566 (el script de despliegue genera su propio archivo). Avance 1.5.C (08/12): consumidor y refresco parametrizados: loopback con puerto explícito o red Compose (`localstack:4566`, `postgres:5432`), sin mezclar topologías. Avance 1.8.2 (10/12): RESUELTO: `app/query_iceberg.py`, `app/query_integrated.py`, `producer/producer_local_test.py` y `tests/tools/producer_lakehouse_fixed_shard.py` trasladados a `legacy/` tras comprobar que no tienen dependencias activas (ningún import ni prueba; solo referencias documentales, actualizadas en README y `sql/preentrega06.sql`) y que existen reemplazos vigentes y probados en gen5b/gen6 (`app/reconcile_batch.py` con `--pg-port`/`--s3-endpoint`; `producer/capstone_producer.py` con puerto por laboratorio y `--partition-key fixed`). Rutas internas ajustadas (`parents[2]`); siguen compilando e importando. Se conservan, justificados: `localstack:4566` (puerto interno fijo de la red Compose), valores por defecto `127.0.0.1:4566` de Terraform local (los scripts los sobrescriben), `backend.local.hcl` (init manual documentado) y `.env.example` (ejemplo).
- [x] [O] Parametrización de nombres de recursos. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: Terraform y Flink parametrizados; `producer_flink.py` fija región y stream. Avance 1.8.2 (10/12): RESUELTO: `producer_flink.py` ya no fija región ni stream; los nombres fijos restantes de Python quedaron en `legacy/`. Componentes vigentes parametrizados (Terraform, Flink `RuntimeConfig`/`JobSettings`, productor, consumidor, conciliación).
- [x] [O] Parametrización de identificadores de cuenta. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (backend dev con configuración parcial sin Account ID, 64d7ccb). Cierre 1.8.3 (10/12): VALIDADO: sin IDs de cuenta reales en código activo (barrido 1.8.3); AWS con `aws_caller_identity`; `000000000000` solo como guarda de LocalStack.

Evidencias: pendientes de auditoría final.

---

## 2. CRITERIOS DE EVALUACIÓN

### CE01 - Completitud

- [x] [O] Servicios requeridos ejecutados localmente. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST por componente; ejecución conjunta en el Capstone pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: gen5b con LocalStack (IAM, S3, Kinesis, Firehose), Flink, PostgreSQL y DuckDB en la misma corrida.
- [x] [O] Servicios exclusivos de AWS definidos en Terraform. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO (Managed Flink pendiente de adaptar a Java). Cierre 1.8.3 (10/12): VALIDADO-ESTÁTICO: Managed Flink (Java/JAR), Glue y Redshift Serverless; `validate` estático (evidencia 24; repetido en 1.8.2 sobre `4fda868`, cuyo Terraform solo agrega comentarios respecto de `ae1ab8d`/`52119e0`).
- [x] [O] Estructura de repositorio conforme a la consigna. — VALIDADO-CAPSTONE estructuralmente (1.3). Cierre 1.8.3 (10/12): VALIDADO: `docker-compose.yml` en la raíz, `terraform/`, `flink-app/`, `ingest-consumer/`, `sql/` (DDL Iceberg, MV, roles y validación).

### CE02 - Funcionalidad

- [x] [O] Pipeline end-to-end demostrado. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: Kinesis → Flink → Iceberg y Kinesis → consumidor → PostgreSQL/MV en gen5b (06a–06d, evidencia 22); Bronze 91/91.
- [x] [O] Evidencias coherentes de una misma ejecución. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: 06a–06d y evidencias 01–23 de la misma corrida gen5b (job `161fbf3c…`); `validate` asociado por código idéntico (posterior).
- [x] [O] Consistencia entre Lakehouse y capa analítica. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: 12 grupos OK, diferencia 0/0.00 (22).
- [x] [O] Reproducción desde un entorno limpio. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: reconstrucción automatizada de infraestructura validada (L4569); clon limpio completo pendiente. Imagen Flink construible desde el repositorio (`docker/flink/Dockerfile`, driver JDBC descargado con checksum), sin dependencias copiadas al host (1.6.D). Avance 1.5.C (08/12): imagen del pipeline construible desde el repositorio (`docker/pipeline/Dockerfile`, base por digest, contexto por lista blanca); migración 001 montada en el init para instalaciones nuevas (ruta comprobada en base efímera). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: clones desde GitHub en gen5b (`52119e0`) y gen6 (`523556b`) siguiendo el README.

### CE03 - Calidad de IaC

- [x] [O] Infraestructura organizada mediante módulos. — VALIDADO-CAPSTONE (entorno local con módulos network, storage, identity y kinesis). Cierre 1.8.3 (10/12): VALIDADO: módulos network, storage, identity, kinesis, flink, lakehouse y redshift.
- [x] [O] Backend remoto correctamente configurado. — VALIDADO-CAPSTONE (local); AWS por configuración parcial, solo validación estática. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: backend S3 con bootstrap y `use_lockfile` (gen5b, gen6); AWS con configuración parcial, solo `validate`.
- [x] [O] Variables y outputs. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO; revisión definitiva pendiente. Cierre 1.8.3 (10/12): VALIDADO: outputs consumidos por Deploy/Submit (ARN del stream, bucket, shards); `validate` OK.
- [x] [O] Dependencias correctamente definidas. — VALIDADO-CAPSTONE (25/25 recursos, idempotencia con 0 cambios). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: 25/25 sin errores de orden e idempotencia 0 (gen5b, gen6).
- [x] [O] Terraform validate exitoso. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: validate base AWS en 1.3; validate definitivo pendiente. VALIDADO (estático, 10/12): `fmt -check -recursive` código 0; `init -backend=false -lockfile=readonly` y `validate` OK en `environments/dev` y `environments/local` (Terraform 1.16.5, proveedor AWS 6.68.0, `TF_DATA_DIR` aislado, lock files sin cambios); código `terraform/` idéntico al de la corrida 1.7 (`52119e0`). Sin backend remoto, credenciales, plan ni apply; no es una ejecución en AWS. Evidencia: `capstone-runs\data-engineering-capstone-gen5b\evidence-17\24_terraform_static_validation.txt` (SHA256 `32a40cc3…eaec77`). Avance 1.8.2 (10/12): Repetido tras el comentario IAM: `fmt -check` 0, `init -backend=false` + `validate` OK en `dev` (lock sin cambios). Cubre `aws_kinesisanalyticsv2_application` (Managed Flink), `aws_glue_catalog_database`/`_table` y `aws_redshiftserverless_namespace`/`_workgroup` (módulos `flink`, `lakehouse`, `redshift`). Asociación con la corrida definitiva aceptada por código Terraform idéntico al de `52119e0`; ejecutado después de la corrida, no durante.
- [ ] [O] Ciclo de vida de infraestructura documentado. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.

### CE04 - Rigor Técnico

- [ ] [O] Análisis de backpressure. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Semántica exactly-once y sus límites. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [x] [O] Estrategia de recuperación del estado de Flink. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: configuración sin commit; sin prueba de recuperación real. VALIDADO-CAPSTONE (09/12, gen4): `exponential-delay` con restauración automática desde `chk-66` (mismo JobID) y restauración manual desde `chk-71` retenido (`no_claim`, sin `allowNonRestoredState`, mismo JAR); evidencias en `capstone-runs\data-engineering-capstone-gen4\evidence-recovery\`.
- [x] [O] Recuperación del consumidor PostgreSQL e idempotencia del sink. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (evidencias 06/23, 06/31 y 06/43); revalidación pendiente. Avance 1.5.C (08/12): probadas en base efímera la reversión sin avance del checkpoint y la resincronización desde el checkpoint persistido (commit fallido e iterador vencido); detención ordenada por SIGTERM comprobada en gen3 (salida 0). Recuperación con eventos pendiente (1.7). VALIDADO-CAPSTONE (09/12, gen4): SIGKILL (salida 137) y arranque del mismo contenedor con `AFTER_SEQUENCE_NUMBER` desde los checkpoints persistidos (sin trabajo pendiente en ese momento); replay del shard 1 sin filas nuevas; evidencias en `capstone-runs\data-engineering-capstone-gen4\evidence-recovery\`.
- [ ] [O] Análisis de saturación de shards. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Justificación del dimensionamiento. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Análisis de trade-offs y costos. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Plan de migración a AWS. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.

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
- [x] [R] Conservación de los tres stashes anteriores. — Reverificado el 08/12/2026.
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
- [x] [O] Verificación de LakehouseJob.class en flink-app/target/lakehouse-local.jar (162382933 bytes); JAR ignorado por Git. — Cifra de 1.3; el build vigente se registra en 1.5.
- [x] [O] Terraform init sin backend remoto.
- [x] [O] Terraform validate de la configuración AWS base.
- [x] [O] Auditoría de archivos sensibles por nombre y artefactos generados; 18/18 rutas de exclusión verificadas. Auditoría de contenido pendiente en 1.4.
- [x] [R] Verificación de integridad del stage inicial: 88 archivos, 2735 inserciones y 2103 eliminaciones, sin cambios fuera del stage ni errores de diff --check; cifras anteriores a esta actualización.
- [x] [R] Captura de la estructura del repositorio (02; previa al cierre).

#### Cierre del bloque

- [x] [O] Guardar y verificar esta versión priorizada de CHECKLIST_FINAL.md, con las evidencias 01 y 02 registradas.
- [x] [O] Incorporar el archivo mediante git add -- CHECKLIST_FINAL.md y validar el stage definitivo con git diff --cached --check; comprobar ausencia de cambios y archivos nuevos fuera del stage, rama correcta y tres stashes intactos.
- [x] [O] Revisar coherencia del README transitorio y del checklist; actualizar únicamente el estado comprobado, sin reescribir el README definitivo.
- [x] [O] Realizar el primer commit estructural del Capstone. — 80f25f4.
- [x] [O] Publicar feature/capstone-realtime en GitHub.
- [x] [O] Verificar sincronización local/remota y registrar el hash del commit estructural. Cerrar 1.3 únicamente después de esta comprobación. — 80f25f4 y 93737af.

Evidencias: 01 y 02.

Criterios asociados: CA01, CE01, CE03. Las validaciones de este bloque son estructurales y no sustituyen las pruebas funcionales de aceptación.

### 1.4 - Infraestructura y seguridad

Commits: fbba513, fdec6cd, 339f2a7, 64d7ccb, 203582d, 18ab283.

#### Infraestructura local

- [x] [O] Creación de terraform/environments/local/ y reutilización de módulos. — VALIDADO-CAPSTONE (339f2a7).
- [x] [O] Networking local. — VALIDADO-CAPSTONE: 25/25 recursos, verificación API y estado respaldado (L4568; reconstrucción automatizada en L4569). Reproducido en gen3 el 08/12/2026: 25/25, plan auditado SHA256 `63512FEED97620D33D8114111410E4243E212701D8314AB7F4D8823154409B89` (25 creaciones, 0 modificaciones, 0 eliminaciones), idempotencia 0 cambios; VPC 10.0.0.0/16, 2 subredes privadas (us-east-1a/1b) sin IP pública, endpoint S3 Gateway, sin Internet Gateway.
- [x] [O] IAM local. — VALIDADO-CAPSTONE (mismo despliegue); la auditoría de mínimo privilegio sigue en "Calidad y seguridad IaC".
- [x] [O] S3 local. — VALIDADO-CAPSTONE (bucket `lakehouse`).
- [x] [O] Kinesis local. — VALIDADO-CAPSTONE (`data-engineering-local-stream`, 2 shards, retención 24 h).
- [x] [O] Firehose local y comprobación de persistencia de datos crudos. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-CAPSTONE en L4569: 6/6 eventos (3 por shard), 0 faltantes, 0 duplicados observados, 2 objetos; con el prefijo literal inicial. Tras 18ab283 (`firehose_hive_date_prefix`; local `bronze/ingesta/`): apply con solo actualización de Firehose y 1/1 evento en `bronze/ingesta/yyyy/MM/dd/HH/`. Limitaciones: corrección no trasladada a L4568; `error_output_prefix` aún usa expresiones (revisar antes de modificar); pruebas Bronze reproducibles no versionadas (versionadas el 10/12: `scripts/verify_bronze.py`, ver 1.7); claves antiguas conservadas sin migración; no extrapolar rendimiento ni exactly-once. gen3 (08/12/2026): Firehose ACTIVE con prefijo `bronze/ingesta/` desde el primer apply; solo configuración verificada, 0 objetos en Bronze (sin eventos enviados); entrega pendiente con el lote común.
- [x] [O] Configuración externa del provider LocalStack y aislamiento respecto de AWS real. — VALIDADO-CAPSTONE: endpoints explícitos auditados, credenciales ficticias y protecciones en los scripts de 203582d.
- [ ] [O] Parametrización de cantidad de shards, retención y paralelismo en IaC y/o configuración externa correspondiente; valores efectivos coherentes con el DAAT. — EN CURSO: shards y retención parametrizados y validados; paralelismo Flink parametrizado por entorno (cambios sin commit); coherencia con el DAAT pendiente. Cierre 1.8.3 (10/12): abierto — depende del DAAT.

#### Backend remoto

- [x] [O] Backend remoto y bootstrap reproducible. — VALIDADO-CAPSTONE: bootstrap 4/4 recursos, versionado, AES256 y bloqueo público. Reproducido en gen3 el 08/12/2026 (plan 4 CREATE, SHA256 `55E4BF814AAFB72AA8DACC7AC76B0D7D57C7DAE2BA67EC6BAA21395501E2D75F`; backend validado y vacío).
- [x] [O] Eliminación del Account ID fijo del backend y configuración externa. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (64d7ccb, configuración parcial); verificar en la auditoría de secretos. Cierre 1.8.3 (10/12): VALIDADO: backend sin Account ID (configuración parcial); barrido 1.8.3 sin IDs reales.
- [x] [R] Evaluación de compatibilidad de use_lockfile y transición desde DynamoDB, incluyendo bootstrap. — VALIDADO-CAPSTONE: prueba de locking concurrente con `use_lockfile`; documentar la transición en el DAAT.
- [x] [O] Verificar conservación de estados históricos; no migrar ni eliminar recursos existentes. — Reverificado el 08/12/2026: carpetas de ejecución de L4568 y L4569, volúmenes y contenedores históricos conservados. Control permanente.

#### Infraestructura AWS

- [x] [O] Parametrización de nombres de recursos e identificadores de cuenta. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO (Terraform parametrizado; revisión definitiva pendiente). Cierre 1.8.3 (10/12): VALIDADO: Terraform parametrizado; nombres fijos de Python trasladados a `legacy/` (1.8.2).
- [x] [O] Variables, outputs y dependencias entre módulos. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO; revisión definitiva pendiente. Cierre 1.8.3 (10/12): VALIDADO: ver CE03-3 y CE03-4.
- [x] [O] Adaptación del artefacto y configuración Managed Flink al job Java. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE: `modules/flink/main.tf` usa ZIP con `main.py` y `pyflink-dependencies.jar`; `environments/dev/flink_artifact.tf` publica `application.zip`. IMPLEMENTADO Y PROBADO (09/12, 1.4.C): `RuntimeConfig` (modos LOCAL/AWS) + `LakehouseJob` sin configuración estática; AWS con `KinesisAnalyticsRuntime` (aws-kinesisanalytics-runtime 1.2.0), `GlueCatalog`, `S3FileIO`, rol de ejecución, sin endpoints; paralelismo y checkpoints del servicio. Terraform: JAR `artifacts/flink/lakehouse-capstone.jar` (validación `.jar`), grupos `LakehouseConfig`/`InputStream0`/`JobSettings`, sin opciones PyFlink, snapshots habilitados, `FLINK-1_20`. `mvn package` 33/33 (15 de `RuntimeConfigTest` y 1 de coherencia con el `.tf`); JAR `6c09f497…4b700d` (161286291 bytes) sin driver PostgreSQL. Local sin cambios de comportamiento (mismas propiedades de catálogo, nombre del job y de la fuente).
- [x] [O] Validación Managed Flink. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE (depende del punto anterior). VALIDADO-ESTÁTICO (09/12, 1.4.C): `validate` del entorno dev y prueba que construye la configuración AWS desde los grupos declarados en `modules/flink/main.tf`. Ejecución real fuera de alcance (F06-08).
- [x] [O] Validación Glue Catalog. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (validate base en 1.3); definitivo pendiente. VALIDADO-ESTÁTICO (09/12, 1.4.C): base `lakehouse_db` y `transaction_metrics` declaradas por Terraform en `s3://<bucket>/lakehouse/`; cuarentenas creadas por el job en `lakehouse/<tabla>/`; permisos del rol de Flink suficientes (`GetDatabase`, `GetTable`, `CreateTable`, `UpdateTable`; S3 `lakehouse/*`). Sin ejecución en AWS.
- [x] [O] Validación Redshift Serverless. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (Pre-entrega 06, evidencia 36); definitivo pendiente. VALIDADO-ESTÁTICO (09/12, 1.4.C): `validate` OK tras retirar Glue del rol; red verificada en la documentación vigente (ver ítem siguiente). Sin ejecución en AWS.
- [x] [O] Verificar en documentación oficial vigente la red de Redshift Serverless según región, Enhanced VPC Routing (EVR), AZ compatibles, subredes e IP libres; partir de las dos subredes privadas existentes y agregar una tercera en una tercera AZ únicamente si corresponde. No asumir que tres AZ son siempre obligatorias ni afectar estados anteriores. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO (09/12, documentación oficial): sin EVR se requieren al menos dos subredes en dos zonas (tres en tres zonas solo con EVR) y al menos tres IP libres por subred; el módulo usa dos subredes privadas en dos zonas con `enhanced_vpc_routing = false`. No corresponde agregar una tercera subred.
- [x] [R] Diseñar una tercera subred privada parametrizable para facilitar una futura configuración con EVR, si no es ya necesaria. — Estado vigente: NO APLICABLE (no es una validación). Antecedente: PENDIENTE. NO REQUERIDO (09/12, decisión conjunta de Gabi y Echo): sin EVR alcanzan dos subredes; si en el futuro se habilita EVR, se agregará la tercera subred en una tercera zona. Cierre 1.8.3 (10/12): NO APLICABLE: sin EVR alcanzan 2 subredes en 2 AZ (documentación oficial); no es una validación ejecutada.
- [x] [O] Permisos y diseño de Streaming Ingestion desde Kinesis. — VALIDADO-HIST (definición en Pre-entrega 06); incluye un comodín a auditar (`modules/redshift/iam.tf:118`, F06-01). VALIDADO-ESTÁTICO (09/12, 1.4.C): lectura limitada al ARN del stream; `ListStreams` justificado con la Service Authorization Reference y la política oficial; KMS opcional por ARN. F06-01 cerrada en lo estático.
- [x] [O] Terraform validate de la arquitectura AWS definitiva, sin despliegue real. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. F06-08: el corrector recomienda un plan controlado y comprobaciones reales de conectividad, Glue, S3, KMS y Streaming Ingestion antes de habilitar AWS; por las restricciones del proyecto solo se realiza validación estática y local, y las verificaciones AWS pendientes se documentan en el DAAT (ver 1.8, Limitaciones). VALIDADO-ESTÁTICO (09/12, 1.4.C): `fmt -check` OK; `init -backend=false` + `validate` OK en `environments/dev` y `environments/local`, con `TF_DATA_DIR` aislado y lock files sin cambios. F06-08 sigue como limitación documentada para el DAAT.

#### Calidad y seguridad IaC

- [x] [R] Corregir formato Terraform preexistente en modules/flink/main.tf y modules/kinesis/{alarms,iam,main}.tf, bajo terraform/; terraform fmt -check en commit separado. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (fbba513); confirmar `terraform fmt -check` en la auditoría. Confirmado el 09/12: `terraform fmt -check -recursive` sin diferencias.
- [ ] [D] Actualización de comentarios con rutas anteriores en main.tf y backend.tf. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — mejora opcional; se recomienda no implementarla antes de la entrega.
- [x] [O] Auditoría de los seis Resource = "*" detectados y de otros comodines que aparezcan; distinguir políticas de despliegue de roles del pipeline. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE; recuento actual de 5 (ver CA05). Incluye F06-01. VALIDADO-ESTÁTICO (09/12, 1.4.C): recuento final de 5 (ver CA05); políticas de despliegue (grupo humano) separadas de los roles del pipeline.
- [x] [O] Eliminar permisos innecesarios, restringir ARN de recursos de producción y usar acciones explícitas. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE (F06-01). VALIDADO-ESTÁTICO (09/12, 1.4.C): retirada la lectura de Glue del rol de Redshift y sus variables; sin ampliaciones. El rol histórico de `modules/identity` se conserva documentado como no utilizado por el job actual.
- [x] [O] Verificar cada acción contra AWS Service Authorization Reference; eliminar acciones no requeridas que obliguen a un comodín. Si alguna imprescindible no admite ARN, documentar la limitación, condiciones disponibles y la posible incompatibilidad con la consigna; no declarar CA05 cumplido automáticamente. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO-ESTÁTICO (09/12, 1.4.C): acciones con comodín verificadas (ver CA05); ninguna removible sin perder funcionalidad; condiciones disponibles aplicadas (`CreateApplication`). CA05 no se declara cumplido automáticamente.
- [ ] [O] Auditoría de secretos dentro del código y verificación de mínimo privilegio. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [R] Modo de despliegue local en dos fases: generar y auditar el plan guardado, detenerse para revisión humana (recursos, acciones, endpoints, SHA256) y aplicar ese mismo plan en una invocación posterior que verifique el hash. — PENDIENTE (registrado en 1.5.3.B.2; no implementado). Hoy `Deploy-CapstoneInfrastructure.ps1` audita y aplica en una sola ejecución. Cierre 1.8.3 (10/12): abierto — mejora opcional; se recomienda no implementarla antes de la entrega.

Criterios asociados: CA01, CA05, CE01, CE03.

### 1.5 - Docker y servicios continuos

Avance registrado: 1.5.3.B.0 (inspección de solo lectura) cerrado el 08/12/2026. 1.5.3.B.1 (`scripts/Submit-CapstoneFlinkJob.ps1`) IMPLEMENTADO con validación estática y negativa el 08/12/2026, con revisión posterior de submits ambiguos (detalle en la sección 7). 1.5.3.B.2 (reconstrucción gen3) COMPLETADO el 08/12/2026: bootstrap, despliegue modular 25/25 con idempotencia, PostgreSQL, JobManager y TaskManager iniciados y verificados, submit en modo Plan sin bloqueos (sección 7). 1.5.3.B.3 (registro de intención y submit real) COMPLETADO el 08/12/2026: job `362d87f83680ff11fb4b86498d57243d` RUNNING en gen3, primer checkpoint completado y submit idempotente comprobado (sección 7). Hito Flink cerrado con el commit local 65264ae. 1.5.4 (productor consolidado `producer/capstone_producer.py`) IMPLEMENTADO el 08/12/2026, probado sin red y sin publicar eventos (sección 7). Siguiente: 1.6, procesamiento Flink.

#### Configuración de servicios

- [x] [O] Fijar versiones de imágenes para la reproducción desde cero, incluyendo sustitución de latest de LocalStack por una versión compatible y probada. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: LocalStack fijado por digest y probado (203582d); Flink `1.20.5-scala_2.12-java11`; PostgreSQL `16-alpine` es un tag flotante de versión menor (evaluar fijarlo). Avance 1.8.2 (10/12): PostgreSQL fijado a `postgres:16-alpine@sha256:f2f98726…afb6d` (PostgreSQL 16.16), la imagen local usada por los contenedores de gen4, gen5b y gen6 (ID = RepoDigest en el almacén containerd, sin ambigüedad); sin descargar ni reconstruir. `docker compose config --quiet` OK. Las tres imágenes base quedan fijadas por digest.
- [x] [O] Parametrización de LakehouseJob.java: endpoints, región, stream, buckets y conexiones PostgreSQL; sincronizar paralelismo con 1.4. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO, sin commit: región, warehouse, catálogo, base, tabla, URL JDBC y paralelismo por entorno; credenciales del catálogo externas; ARN por `args[0]`. JAR `flink-app/target/lakehouse-local.jar`: 162383354 bytes, generado el 05/12 a las 20:44:33, después del último cambio de fuente (20:44:02). Ejecutado en gen3 el 08/12/2026 con la configuración por entorno (job RUNNING, ARN por argumento, catálogo JDBC alcanzable al iniciar); sin eventos procesados todavía. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `RuntimeConfig`/`JobSettings` por entorno (gen5b, gen6); AWS por propiedades de runtime (1.4.C).
- [x] [O] Actualización de .env.example sin secretos. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO, sin commit: seis claves `FLINK_*` agregadas. El `.env` local aún no las contiene (Compose aplica valores por defecto). Cierre 1.8.3 (10/12): VALIDADO: claves `FLINK_*` y marcadores sin secretos (1.8.3).
- [x] [O] Consumidor continuo y mecanismo reproducible de refresco de la vista materializada. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE: el consumidor ejecuta una sola pasada con un `GetRecords` de hasta 100 registros por shard. Refresco periódico implementado en `scripts/refresh_materialized_view.py` (VALIDADO-HIST, evidencia 06/27). F06-05: servicio continuo con reintentos, backoff, recuperación y monitoreo de errores. F06-04: refresco demostrado después de nuevos registros. Avance 1.5.C (08/12): F06-05 IMPLEMENTADO y ACTIVO en gen3: bucle único sobre ambos shards con `NextShardIterator`, AFTER_SEQUENCE_NUMBER/TRIM_HORIZON, reintentos acotados con backoff y jitter, errores permanentes con salida 78, cierre ordenado, instancia única; servicios Compose `ingest-consumer` y `mv-refresh` (perfil `pipeline`) saludables, 0 reinicios. F06-04 (refresco tras nuevos registros) pendiente del primer lote. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `ingest-consumer` y `mv-refresh` continuos en gen5b (56 refrescos OK, evidencia 18) y gen6.
- [x] [R] Automatización del refresco de la vista materializada. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO como script en bucle; no integrado como servicio. Avance 1.5.C (08/12): integrado como servicio Compose `mv-refresh` (perfil `pipeline`), activo en gen3. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: servicio Compose `mv-refresh`.
- [x] [O] Configuración persistente de checkpoints de Flink y mecanismo de recuperación del estado (ubicación, estrategia de reinicio y restauración al recrear el job). — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO, sin commit: volumen `flink_checkpoints`, servicio `checkpoint-init`, almacenamiento filesystem, retención al cancelar y reinicio fixed-delay (3 intentos, 10 s). Volumen escribible desde JobManager y TaskManager en L4568 y en gen3 (08/12/2026: `flink:flink 770`, vacío; configuración efectiva verificada por REST: filesystem, `file:///opt/flink/checkpoints`, RETAIN_ON_CANCELLATION, fixed-delay 3 × 10 s). Opción `-RestoreFromCheckpoint` implementada en el script de submit (1.5.3.B.1: ruta validada, `no_claim`, sin `allowNonRestoredState`), sin ejecución funcional. Primer checkpoint del job final COMPLETADO en gen3 (1.5.3.B.3: chk-1, 112 ms, 5572 bytes, `file:/opt/flink/checkpoints/362d87f83680ff11fb4b86498d57243d/chk-1`, `_metadata` visible desde JobManager y TaskManager), en reposo y sin eventos. Restauración desde checkpoint y recuperación real pendientes (1.7). Actualización 1.6.D: la estrategia de reinicio pasó a `exponential-delay` (backoff 5 s → 60 s, multiplicador 2.0, jitter 0.1; hasta 5 reintentos consecutivos antes de FAILED; backoff y contador vuelven a su valor inicial tras 5 min sin fallas), definida solo en el JobManager y verificada por REST; el job no la sobrescribe por código. VALIDADO-CAPSTONE (09/12, gen4): volumen persistente, `RETAIN_ON_CANCELLATION`, reinicio automático y restauración al recrear el job con `Submit-CapstoneFlinkJob.ps1 -RestoreFromCheckpoint` comprobados.
- [x] [O] Comunicaciones internas entre servicios, dependencias y controles de disponibilidad. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: healthchecks y `depends_on` en Compose. gen3 (08/12/2026): LocalStack, PostgreSQL, JobManager y TaskManager saludables con la configuración vigente; `checkpoint-init` terminó con código 0; TaskManager registrado (2 slots); variables de endpoint y región coherentes en JobManager y TaskManager (verificado sin exponer secretos). Comunicación Flink → Kinesis/S3/PostgreSQL pendiente de la ejecución del job. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: healthchecks y `depends_on`; servicios saludables en gen5b y gen6.
- [x] [O] Mecanismo reproducible de compilación y submit del job de Flink mediante script documentado o servicio de submit, después de docker compose up y de la infraestructura lista; no depender exclusivamente de copia y ejecución manual del JAR. — Estado vigente: cerrado (ver el último avance). Antecedente: Submit VALIDADO-CAPSTONE en gen3 (1.5.3.B.3, sin commit); compilación integrada (`-Build`) no ejercida y compilación desde clon limpio pendiente (1.7). `scripts/Submit-CapstoneFlinkJob.ps1`, modos Plan (simulación de solo lectura, predeterminada) y Submit (registro de intención persistido, copia temporal verificada por SHA256 y `flink run -d`). Validación: parser PowerShell 5.1 y pruebas versionadas en `tests/submit/`: 20 negativas, 5 de exclusión mutua y 35 de intenciones y submits ambiguos (sección 7). Submit real en gen3 (08/12/2026): intención persistida antes de la copia, JobID `362d87f83680ff11fb4b86498d57243d`, RUNNING con todos los vértices, único job activo, registro final asociado a la intención. El JAR de 162383354 bytes se envió con la configuración REST por defecto sin error de tamaño. Modo Plan contra gen3: 13 controles en B.2 y 14 en B.3 (incluye copias temporales), sin bloqueos y sin escrituras. El riesgo de interrupción abrupta registrado en B.2 quedó mitigado por el registro de intención (limitaciones de durabilidad en la sección 7). Actualización 1.6.D: única adaptación del script, la imagen esperada pasa a `data-engineering-capstone-flink:1.20.5-pg42.7.8`; sin otros cambios en los controles. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `Submit-CapstoneFlinkJob.ps1` en gen5b y gen6 (`flink-submits\`).
- [x] [R] Mejorar el mecanismo de submit para que sea idempotente y evite duplicar jobs. — VALIDADO-CAPSTONE (1.5.3.B.3, sin commit): mutex por laboratorio validado aisladamente (5/5); reglas de no reenvío según procedencia, hash y configuración; intenciones sin resultado concluyente bloquean. Contra Flink real en gen3: una segunda invocación en modo Submit detectó el job `362d87f8…243d` con procedencia verificada, registró `ALREADY_ACTIVE_VERIFIED`, no creó intención, copia ni job; el JobID se mantuvo y siguió habiendo un único job activo. Protege frente a ejecuciones cooperativas del script, no frente a submits externos.

#### Contrato de eventos

- [x] [R] Centralización de esquema y validación en common/event_schema.py; evitar dependencia del consumidor respecto del productor. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE (dependencia vía `sys.path` vigente). El productor consolidado reutiliza `validate_event` y agrega el control de UUID de `transaction_id` (`is_contract_event`), que `validate_event` no verifica y el consumidor exige al persistir; candidato a centralizar. Avance 1.5.C (08/12): IMPLEMENTADO como `common/event_contract.py` (ver CA02, contrato compartido). Cierre 1.8.3 (10/12): VALIDADO: `common/event_contract.py`; el consumidor ya no depende del productor.
- [x] [O] Alineación del contrato Python con el esquema y semántica Java. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Revisión del 08/12/2026: el formato de `timestamp` generado (ISO 8601 con milisegundos y `+00:00`) es compatible con `OffsetDateTime.parse` y con `datetime.fromisoformat`; `ParseEvent` de Flink no valida el contrato (ver Gestión de eventos inválidos en 1.6). Avance 1.6 (COMPILADO): `EventContract.java` replica `validate_event` + UUID (6 campos exactos, tipos y montos, ARS, offset UTC); prueba Java con una muestra del productor (46 registros) que clasifica igual que `is_contract_event`. Divergencias residuales posibles en variantes ISO poco habituales. Cierre 1.8.3 (10/12): VALIDADO: contrato y fixture comunes; JUnit y Python 31/31.
- [ ] [D] Evaluación de imports, PYTHONPATH y empaquetado Python. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — mejora opcional; se recomienda no implementarla antes de la entrega.
- [x] [R] Ampliación de pruebas unitarias del contrato. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: Java `EventContractTest` 7/7 (1.6); Python `tests/test_producer_flink.py` 10/10 sin cambios. Avance 1.8.2 (10/12): `tests/test_producer_flink.py` 12/12 (+2: publicación rechazada sin red, sin constantes AWS). Cierre 1.8.3 (10/12): VALIDADO: `tests/test_producer_flink.py` 12/12 y pruebas del contrato.

#### Productor sintético

- [x] [O] Consolidación del productor oficial del Capstone. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (sin commit): `producer/capstone_producer.py`, modos `generate` (sin red) y `publish` (laboratorio verificado, `--confirm-publish`, sin reintentos automáticos). Reutiliza `validate_event`; los productores anteriores se conservan como históricos. 20/20 pruebas sin red; publicación no ejercida (stream de gen3 preservado vacío). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `capstone_producer.py` usado en gen5b y gen6.
- [ ] [R] Generación parametrizable de cantidad y tasa de envío, conforme al dimensionamiento. — IMPLEMENTADO: `--count`, separación de tiempos de evento (`--interval-ms`) y pausa entre envíos (`--send-interval-ms`). Coherencia con el dimensionamiento del DAAT pendiente; tasa no ejercida contra Kinesis. Cierre 1.8.3 (10/12): reclasificado [O]→[R]: la consigna no exige una tasa parametrizable; apoya el dimensionamiento. abierto — depende del DAAT.
- [x] [O] Generación controlada de eventos duplicados, fuera de orden y demasiado tardíos (mediante productor o herramientas de prueba). — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO (generación verificada sin red): duplicados exactos posteriores al original, fuera de orden dentro del límite de desorden (`--watermark-seconds`) y tardíos con event time <= máximo previo − watermark − ventana − margen (`--window-seconds`, `--late-margin-seconds`; parámetros provisorios a alinear con 1.6). Limitación: la tardanza se calcula sobre la secuencia del lote; en Flink depende del watermark mínimo entre shards y de la idleness. Comportamiento en Flink y PostgreSQL pendiente de 1.6. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: duplicados, fuera de orden y tardíos publicados en lotes 01–03 de gen5b.
- [x] [O] Distribución de eventos entre ambos shards. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (evidencia 06/32); en el Capstone se observaron 3 eventos por shard en Bronze (L4569). Productor consolidado: partition key `transaction_id`, `user_id` o fija (concentración en un shard), reproducible; reparto estimado por MD5 suponiendo 2 shards de rango uniforme (lote de ejemplo: 28/30). Verificación real pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: partition key `transaction_id`; 38/39 por shard (18).
- [x] [D] Generación reproducible mediante semilla. — Estado vigente: cerrado (ver el último avance). Antecedente: IMPLEMENTADO: `--seed` y `--base-time`; mismo lote byte a byte con los mismos parámetros e identificadores UUID v5 deterministas (probado sin red). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `--seed`/`--base-time`; huellas de manifiesto verificadas (06d).
- [x] [O] Protección contra envíos accidentales a AWS real. No ejecutar producer/producer_flink.py hasta adaptar su publicación a LocalStack. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: `producer_local_test.py` protegido; `producer_flink.py` sigue sin endpoint (región y stream AWS fijos) y queda como histórico (solo se reutiliza su `validate_event`). `capstone_producer.py` (IMPLEMENTADO): endpoint construido como `http://127.0.0.1:<puerto>`, sin endpoint libre; rechaza proyectos protegidos, perfiles, tokens, credenciales no ficticias, región o `AWS_ENDPOINT_URL*` discordantes; anula archivos AWS del usuario, proxies y metadata EC2; exige un único LocalStack del proyecto saludable en ese puerto y cuenta STS 000000000000. Guardas probadas sin red. Avance 1.8.2 (10/12): RESUELTO: `producer_flink.py` ya no importa boto3 ni publica; `main()` termina con `SystemExit` antes de crear cualquier cliente AWS (región, perfil y stream retirados). `generate_event`/`validate_event` sin cambios. Prueba sin red `TestPublicationDisabled` (stub de boto3 que falla si se usa) en `tests/test_producer_flink.py` (12/12).

#### Consultas y herramientas auxiliares

- [x] [O] Parametrización de app/query_iceberg.py y app/query_integrated.py. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE: endpoint S3 `localhost:4566` fijo en ambos; credenciales PostgreSQL externas en `query_integrated.py`. Avance 1.8.2 (10/12): RESUELTO POR REEMPLAZO: trasladados a `legacy/app/` como históricos de las Pre-entregas 05/06; la función vigente la cumple `app/reconcile_batch.py`, parametrizado por laboratorio y usado en gen5b (06d) y gen6.
- [x] [O] Parametrización del productor de prueba de shard fijo si se utiliza para la auditoría. — Estado vigente: NO APLICABLE (no es una validación). Antecedente: PENDIENTE (`endpoint_url` fijo). Alternativa disponible: `capstone_producer.py --partition-key fixed`; si se adopta, la herramienta anterior no se usa en la auditoría. Cierre 1.8.3 (10/12): NO APLICABLE: la herramienta de shard fijo no se usó en la auditoría; trasladada a `legacy/tools/` (1.8.2); alternativa `capstone_producer.py --partition-key fixed`.
- [x] [O] Revisión de credenciales y endpoints locales. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE: las guardas de 4566 del consumidor y del productor de prueba impiden usar gen3 (4570) sin adaptación. Productor consolidado parametrizado por laboratorio y puerto (admite gen3 4570); consumidor pendiente. Avance 1.5.C (08/12): guardas del consumidor actualizadas (admite gen3); `producer_local_test.py` sin cambios (histórico). Avance 1.8.2 (10/12): RESUELTO: consumidor, refresco, productor y conciliación aceptan el puerto de cada laboratorio; las guardas fijas en 4566 quedaron solo en `legacy/`. Credenciales ficticias `test/test` únicamente para LocalStack; contraseñas PostgreSQL externas (`.env`).
- [ ] [R] Eliminación de dependencias innecesarias entre módulos. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — mejora opcional; se recomienda no implementarla antes de la entrega.

Criterios asociados: CA01, CA02, CA04, CA05, CE02.

### 1.6 - Integridad y temporalidad

#### Deduplicación

- [x] [O] Incorporación de transaction_id al flujo Flink y deduplicación previa a agregaciones, o mecanismo equivalente que garantice la misma semántica. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6, sin commit): `keyBy(transaction_id)` + `ValueState` antes de `keyBy(eventType)`; conserva el primer evento, cuenta y descarta duplicados. Pruebas con harness; sin ejecución en gen3. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: deduplicación antes de agregar; duplicado `manifest-dup-lote01` descartado tras la recuperación (11, 12).
- [x] [R] Estado administrado por Flink, con TTL definido y justificado según retención y horizonte de replay si se usa ese diseño. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6): TTL 24 h (= retención Kinesis), `OnCreateAndWrite`, `NeverReturnExpired`, tiempo de procesamiento; justificación en el README. Justificación DAAT pendiente (1.8). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: TTL 24 h (= retención Kinesis) ejercitado en gen5b; justificación en README (1.6). Desarrollo en el DAAT (1.8-8).
- [ ] [O] Documentación de límites de deduplicación y distinción respecto de exactly-once ante fallos. — EN CURSO: README (sección 1.6) documenta horizonte, tiempo de procesamiento y pérdida del historial en un replay sin restaurar estado; DAAT pendiente. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [x] [O] Validación de idempotencia analítica y duplicados por UUID en ambas ramas. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE (rama PostgreSQL VALIDADO-HIST, evidencia 06/43). VALIDADO-CAPSTONE (09/12, gen4): duplicados dentro del lote, duplicado entre lotes después de una recuperación y replay de un shard, sin filas ni agregados adicionales.

#### Event Time y eventos tardíos

- [x] [O] Parametrización de ventanas y Watermarks. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6): `JobSettings` (`FLINK_WINDOW_SECONDS`, `FLINK_WATERMARK_SECONDS`, `FLINK_IDLENESS_SECONDS`, `FLINK_ALLOWED_LATENESS_SECONDS`, `FLINK_DEDUP_TTL_HOURS`, `FLINK_CHECKPOINT_INTERVAL_SECONDS`), pasadas por Compose con valor vacío por defecto. Antes de 1.6: constantes en el código. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: ver CA03-3.
- [x] [R] Gestión de shards y fuentes inactivas (withIdleness o equivalente); comprobar que las ventanas cierren y que la reactivación no altere la semántica. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6): la estrategia pasó a `fromSource`, con watermark e idleness por shard (verificado en el bytecode de Flink 1.20.5 y del conector 5.1.0-1.20); los inválidos no adelantan el watermark. Antes, `noWatermarks` en la fuente y asignación posterior al parseo. Comprobación en gen3 pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: watermark e idleness por shard; ventanas cerradas con avances en ambos shards (13, 15, 22).
- [x] [O] Prueba con eventos fuera de orden. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: ver CA03-4.
- [x] [O] Política explícita de eventos demasiado tardíos, con contabilización y conciliación coherentes. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6): tardío si `fin de ventana − 1 ms + allowed lateness <= watermark` (misma regla que `WindowOperator`); clasificación en la deduplicación y respaldo `sideOutputLateData` en la ventana; métrica `lateEvents`. Conciliación pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: ver CA03-5.
- [x] [R] Side output y persistencia Iceberg de late_events; definición SQL y esquema AWS correspondiente si se adopta esta solución. — Estado vigente: cerrado (ver el último avance). Antecedente: COMPILADO (1.6): tabla Iceberg `late_events` (y `invalid_events` con el mismo esquema), partición `day(processed_at)`. Definición SQL y esquema AWS pendientes. Avance 1.8.2 (10/12): Definición SQL documental `sql/iceberg/02_quarantine_tables.sql` (`late_events` e `invalid_events`, `day(processed_at)`, format-version 2, Parquet). Esquema AWS: el job las crea al arrancar también con Glue (no se declaran en Terraform; decisión documentada en el DDL). Persistencia ejercitada en gen5b (`late_events` 5).
- [x] [O] Equivalencia del esquema Java, SQL y AWS de las tablas entregadas. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Avance 1.8.2 (10/12): VALIDADO-ESTÁTICO: `tests/test_iceberg_ddl.py` (3 pruebas, sin red) compara columnas, tipos, nulabilidad y partición de `sql/iceberg/01` y `02` con `LakehouseJob.metricsSchema()` y `Quarantine.schema()`, y los nombres por defecto de `JobSettings`. Glue (`modules/lakehouse/iceberg.tf`) coincide con `transaction_metrics` (6 columnas, `required` iguales, partición `day` sobre `window_start`). Las cuarentenas no tienen declaración Glue: las crea el job. Tabla usada efectivamente: gen5b leyó `transaction_metrics` y `late_events` desde el catálogo JDBC (06d).
- [ ] [R] Validación ejecutable del DDL SQL alternativo de Iceberg; no agregar Spark como servicio obligatorio solo para esta prueba. — PENDIENTE. Avance 1.8.2 (10/12): Sigue PENDIENTE la ejecución (requiere Spark, no se agrega). Cubierto solo por la comparación estática con Java (`tests/test_iceberg_ddl.py`); no equivale a ejecutarlo. Cierre 1.8.3 (10/12): abierto — mejora opcional; se recomienda no implementarla antes de la entrega (el DDL de cuarentenas solo se validó estáticamente contra Java; no se ejecutó).
- [x] [O] Gestión de eventos inválidos: definir contrato, rechazo y tratamiento equivalente entre ramas; probar aquí y verificar en 1.7 para CA02. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE: tabla de rechazados definida y sin uso (ver CA02); Flink solo filtra `eventType` nulo. F06-04. Revisión del 08/12/2026: en `ParseEvent`, un JSON mal formado o sin `timestamp` lanza una excepción en el operador (con 3 reinicios configurados, el job terminaría en FAILED), y el consumidor aborta ante un inválido. Por eso el productor exige `--allow-invalid` para publicarlos. Avance 1.6 (COMPILADO): la rama Flink ya no falla ante inválidos (parser tolerante, motivo explícito, cuarentena `invalid_events`, métrica `invalidEvents`); el consumidor PostgreSQL sigue pendiente. Avance 1.5.C (08/12): consumidor PostgreSQL implementado con el mismo contrato que Flink y rechazados persistidos (ver CA02). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: ver CA02-11.

#### Consistencia analítica

- [x] [O] Generalización de consistency.sql a un conjunto de ventanas esperadas y cerradas; detectar ventanas faltantes sin filtrar solo las existentes en Iceberg. — VALIDADO-CAPSTONE (09/12, gen4): nueva consulta `sql/validation/reconcile_batch.sql` (DuckDB). Usa la unión de claves de PostgreSQL, Iceberg, `late_events` y el esperado del manifiesto, indicadores de presencia antes de COALESCE y un universo UTC `[desde, hasta)` explícito. Ejecutada por `app/reconcile_batch.py`; 19 pruebas (`tests/test_reconcile_batch.py`). F06-02 cubierto en la consulta nueva (CTE, ventanas UTC y reglas de comparación comentadas). `consistency.sql` e `iceberg_metrics.sql` se conservan sin cambios como herramientas históricas.
- [x] [O] Confirmación de avance de Watermarks, cierre de ventanas, checkpoints, commits Iceberg y actualización de vista materializada antes de comparar. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-CAPSTONE (09/12, gen4, `lote-01`): watermark efectivo `12:02:04.999` tras `advance`; agregados visibles en Iceberg después del checkpoint siguiente; `late_invalid` publicado recién después; refresco de la vista con 49 filas posterior a las nuevas filas. La herramienta de conciliación verifica además que Iceberg y la vista no cambien durante la lectura. Antes: PENDIENTE. Avance 1.5.C (08/12): productor con `--close-window`: eventos de avance en ambos shards y publicación por fases con huella (`main` → `advance` → verificación del watermark → `late_invalid`); probado sin red. Confirmación en Flink pendiente del primer lote.
- [x] [O] Conciliación de cantidades, importes y promedios, con alcance temporal común y tratamiento explícito de tardíos; ponderar correctamente los promedios si se agregan ventanas y evitar doble conteo. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO (09/12): cantidades e importes conciliados por ventana y tipo en gen4 (5 grupos OK; PostgreSQL 47 / 131415.45 = Iceberg 44 / 123065.00 + tardíos 3 / 8350.45), con universo común, tardíos explícitos y suma de filas repetidas de Iceberg para detectar doble conteo. Falta comparar los promedios (`average_amount` de Iceberg frente a importe/conteo ponderado). VALIDADO-CAPSTONE (09/12, gen4): promedios ponderados (importe total / conteo, con tardíos y conteo 0 como NULL) y coherencia de `average_amount` almacenado, comparados a centavos con el esperado; 8 grupos OK acumulados (`lote-01` + `lote-02`).
- [x] [O] Detección de diferencias entre ramas y validación cruzada mediante DuckDB. — VALIDADO-CAPSTONE (09/12): MISMATCH demostrado en pruebas (ausencia inesperada, grupo adicional, diferencia de conteo, diferencia de 0.01, ramas coincidentes pero distintas del esperado y ventana abierta) y sobre datos reales de gen4 sin modificarlos (universo hasta 12:03 sin manifiesto: 12:02 PURCHASE 2 / 3116.16, salida 1). F06-07: caso MISMATCH, grupo ausente y selección UTC alternativa cubiertos; procedimiento en el README. Ampliación 1.4.C (09/12): estado `SPLIT` (salida 3) cuando las ramas coinciden pero `transaction_metrics` tiene más de una fila por ventana y tipo; nunca se informa como OK y `MISMATCH` tiene precedencia (26 pruebas). Detecta, sin eliminarlo, el riesgo residual del watermark tras restaurar.

#### Observabilidad

- [x] [O] Medición del lag de ingesta (Kinesis a inserción analítica). — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST; pendiente en el Capstone. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: ver CA04-1.
- [x] [R] Medición de latencia end-to-end, diferenciada del lag de ingesta. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): reclasificado [O]→[R]: idem CA04-6. VALIDADO-CAPSTONE: ver CA04-6.
- [x] [O] Consulta de Freshness. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST; pendiente en el Capstone. VALIDADO-CAPSTONE (09/12): incorporada a `app/reconcile_batch.py` (último refresco OK frente a la vista y a los manifiestos).
- [x] [R] Registro del último refresco de la vista materializada y detección de retrasos del consumidor. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Avance 1.5.C (08/12): IMPLEMENTADOS (ver CA04); medición con eventos pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: `mv_refresh_log` (frescura OK) y `millis_behind_latest` (06c, 18).
- [x] [O] Medición de distribución por shard para el análisis de hot shards. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: distribución 38/39 por shard (18). La prueba de concentración (1.7-16) sigue opcional.

#### Fortalecimiento de pruebas

- [x] [O] Revisión del script de recuperación PostgreSQL y prueba de rollback antes del commit, recuperación y replay de un registro confirmado sin duplicación. — Estado vigente: cerrado (ver el último avance). Antecedente: VALIDADO-HIST (evidencia 06/31); revisión pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: recuperación del consumidor y replay sin filas nuevas (14, 17).
- [x] [D] Paginación general de búsqueda de registros Kinesis; si es necesaria para probar de forma fiable la carga elegida, pasa a ser [O]. — Estado vigente: NO APLICABLE (no es una validación). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): NO APLICABLE: el replay usa `AT_SEQUENCE_NUMBER`; las cargas probadas no requirieron paginación general.
- [x] [O] Fortalecer scripts/verify_idempotent_replay.py: localizar registros de prueba de ambos shards de forma fiable, sin depender de que aparezcan entre los primeros 100 ni aceptar una prueba parcial como exitosa. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE (sigue con `Limit=100`). IMPLEMENTADO Y PROBADO SIN RED (09/12, 1.4.C): `AT_SEQUENCE_NUMBER` con `Limit=1` y reintentos acotados; checkpoint rechazado tratado explícitamente; exige el consumidor detenido con su mismo candado (`pg_try_advisory_lock`); respaldo JSON de checkpoints en `--backup-dir` fuera del repositorio; falla si algún shard no valida. 15 pruebas con stubs (`tests/test_verify_idempotent_replay.py`). No ejecutado sobre gen4. DEFECTO detectado en la corrida 1.7 (gen5b, 10/12): `InsufficientPrivilege` al contar `kinesis_rejected_events` con `ingestion_app`, sin escrituras. CORREGIDO (10/12): conexión de auditoría separada de solo lectura (credenciales administrativas locales del entorno, `READ ONLY` verificado, misma base comprobada; sin GRANT nuevos); 20 unitarias + 7 de integración sobre PostgreSQL 16 efímero con los scripts reales del Compose (replay completo en ambos shards con válidos, duplicados, rechazados y checkpoints; `ingestion_app` sin lectura; auditoría sin escritura; candado concurrente; recuperación tras error).

Criterios asociados: CA02, CA03, CA04, CE02, CE04.

### 1.7 - Despliegue y auditoría integral

- [x] [O] Publicar el commit a auditar y clonar desde GitHub en directorio independiente; no copiar el directorio local ni reutilizar sus artefactos. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO-1.7 (09–10/12): clon `capstone-17-clean\repo` desde GitHub en `ae1ab8d`, actualizado con `pull --ff-only` a `918a55b` y `52119e0` (correcciones publicadas durante la corrida); `.env`, `.venv` y `target` propios.
- [x] [O] Aislamiento de estados, volúmenes, proyectos Docker y puertos respecto del entorno anterior. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: aislamiento por proyecto y puertos validado en L4569; gen3 creado el 08/12/2026 con proyecto, volúmenes, red, puertos, backend, estado y directorio de ejecución nuevos; desplegado y con servicios iniciados sin modificar L4568, L4569, sus volúmenes, carpetas de ejecución ni `urban-data-control-plane`. La auditoría integral desde clon limpio sigue pendiente. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: gen5b y gen6 con proyecto, puertos, volúmenes y estados propios; laboratorios históricos conservados.
- [x] [O] Instalación reproducible de dependencias y compilación desde código fuente. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO (1.7): `.venv` del clon con `requirements.txt` + `app/requirements.txt` + `pytest==9.2.0` (ausente de requirements); Maven 34/34, JAR `cfda1708…efea7a` (161286350 bytes; no reproducible byte a byte). Pendiente: documentar los pasos en el README. IMPLEMENTADO (10/12): `requirements-dev.txt` (runtime + `app/requirements.txt` + `pytest==9.2.0`; las imágenes siguen usando solo `requirements.txt`) y pasos en el README ("Reproducción desde un clon limpio"). VALIDADO MEDIANTE PRUEBAS AISLADAS: instalación en un `.venv` nuevo (Python 3.13.7, pip código 0, `tflocal` disponible) y batería 128 aprobadas / 16 omitidas. PRUEBA DE REPRODUCIBILIDAD gen6 (10/12, clon nuevo de `523556b`, LocalStack 4573): pasos del README desde cero: `pip install -r requirements-dev.txt` código 0, pytest 128/16, Maven 34/34, imágenes construidas desde el clon.
- [x] [O] Despliegue limpio mediante Docker Compose. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO-1.7 (09/12, gen5b 4572/5437/8085): imágenes construidas desde el clon, PostgreSQL inicializado con 001 y 002, JobManager/TaskManager y perfil `pipeline` saludables. Limitación: gen5 interrumpido por redirección `*>` (conservado, no reutilizado).
- [x] [O] Inicialización reproducible del backend local y ejecución de tflocal apply. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO: backend reproducible validado; `tflocal apply` literal pendiente (ver CA01). Avance 1.7 (gen5b): bootstrap 4/4 y `tflocal apply` literal del plan auditado 25/25 (idempotencia 0 cambios) mediante una variante NO versionada del script de despliegue; pendiente versionarla o documentar un procedimiento equivalente (copia y diff en `gen5b\reproducibilidad\`). Avance 10/12: IMPLEMENTADA como `-ApplyTool tflocal` y VALIDADA MEDIANTE PRUEBAS AISLADAS (estáticas, 19/19). PENDIENTE DE VALIDACIÓN: ejecución de la opción versionada en un laboratorio; hasta entonces no se declara reproducibilidad integral del despliegue con el procedimiento versionado. PRUEBA DE REPRODUCIBILIDAD gen6 (10/12, clon nuevo de `523556b`, LocalStack 4573): bootstrap 4/4 (backend nuevo, 105 endpoints locales) y `Deploy-CapstoneInfrastructure.ps1 -ApplyTool tflocal` 25/25 con el procedimiento versionado (sin la variante de gen5b); evidencia `capstone-runs\gen6-evidence\01b_deploy_applytool_tflocal_salida_completa.txt`.
- [x] [O] Validación de infraestructura AWS sin apply. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-ESTÁTICO: `validate` estático (evidencia 24; repetido en 1.8.2 sobre `4fda868`, cuyo Terraform solo agrega comentarios respecto de `ae1ab8d`/`52119e0`).
- [x] [O] Ejecución end-to-end y verificación de persistencia de datos crudos. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE (Bronze validado aisladamente en L4569). Avance 1.7 (gen5b): end-to-end de 3 lotes (91 registros) conciliado; Bronze comparado por multiconjunto solo para MAIN de lote-01 (48/48); falta la comparación de Bronze del total publicado. VALIDADO-1.7 (10/12, gen5b): Bronze completo contra los 4 manifiestos de la corrida (lote-01, lote-02, duplicado de lote-01, lote-03): 19 objetos, 91/91 registros por contenido y multiplicidad (duplicados, avances, tardíos e inválidos incluidos), 0 faltantes, 0 tramos sobrantes, sin duplicaciones de entrega, 16243 bytes = suma de los manifiestos; `capstone-runs\data-engineering-capstone-gen5b\evidence-17\23_bronze_completo.txt`. `bronze_check.py` no separa el JSON truncado intencional (Firehose concatena sin delimitador): se segmentó por prefijos exactos (`23_bronze_segmentacion.py`, conservado en `gen5b\reproducibilidad\`). Versionado el 10/12 como `scripts/verify_bronze.py` (faltantes, sobrantes por multiplicidad, contenido no reconocido y segmentaciones ambiguas → `DIFERENCIAS`): VALIDADO MEDIANTE PRUEBAS AISLADAS (`tests/test_reproducibility_tools.py`, con los lotes reales regenerados); no ejecutado contra un laboratorio. Esperados independientes (`scripts/independent_expected.py`) y duplicado de recuperación (`scripts/publish_manifest.py`) versionados con las mismas pruebas (17/17); la salida de esperados coincide en cantidades e importes con los `expected.txt` de la corrida. PRUEBA DE REPRODUCIBILIDAD gen6 (10/12, clon nuevo de `523556b`, LocalStack 4573): los tres auxiliares ejecutados contra el laboratorio: `verify_bronze.py` OK 10/10 (JSON truncado y duplicado incluidos, 1712 bytes, sin ambigüedades); duplicado exacto generado y publicado con huella y confirmación (rechazos sin huella válida o sin confirmación comprobados); `reconcile_batch.py` contra `independent_expected.py` 2 grupos OK, diferencia 0 / 0.00, frescura OK.
- [x] [O] Demostrar recuperación real de estado de Flink desde checkpoints persistentes, con estrategia de reinicio y verificación de continuidad sin duplicaciones; no sustituir esta prueba por la recuperación PostgreSQL. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO-CAPSTONE (09/12, gen4): falla del TaskManager con la ventana 12:03 abierta y restauración desde `chk-66` (ventana completa al cerrar: 9 / 19199.70 y 4 / 15547.19); cancelación y restauración manual desde `chk-71`; sin duplicaciones; evidencias en `capstone-runs\data-engineering-capstone-gen4\evidence-recovery\`. Procedimiento para la corrida definitiva (registrado el 09/12; no ejecutado): el watermark no se restaura con el checkpoint. Después de restaurar Flink, (1) publicar eventos válidos de avance temporal en ambos shards antes de los eventos intencionalmente tardíos; (2) verificar que el watermark efectivo alcance el umbral que cierra las ventanas correspondientes; (3) contabilizar los eventos de avance en el manifiesto y en los resultados esperados; (4) usar el estado `SPLIT` de la conciliación (`metrics_rows` > 1) como control adicional de agregados parciales inesperados. Este procedimiento controla el escenario de prueba, pero no elimina el riesgo residual del watermark en producción (ver 1.8, justificación de checkpoints y Watermarks). Repetido en 1.7 (gen5b, 10/12): recuperación automática (kill del TaskManager) desde `chk-8` con el mismo JobID, ventana 12:03 abierta completa y duplicado posterior descartado; restauración manual desde `chk-11` (job `161fbf3c…`), watermark `Long.MIN` al arrancar, procedimiento aplicado con lote-03 (avance verificado ≥ 12:06:04.999 antes de 2 tardíos); conciliación 12 grupos OK. Evidencias 11–15 en `capstone-runs\data-engineering-capstone-gen5b\evidence-17\`.
- [x] [O] Validación de recuperación PostgreSQL. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO-CAPSTONE (09/12, gen4): SIGKILL y reanudación desde checkpoint, y replay controlado de un shard sin filas nuevas; evidencias en `capstone-runs\data-engineering-capstone-gen4\evidence-recovery\`. Repetido en 1.7 (gen5b, 10/12) con el script corregido (`52119e0`): replay de ambos shards con el consumidor detenido y el candado tomado, 0 válidos y 0 rechazados nuevos, checkpoints sin cambios; reanudación con `AFTER_SEQUENCE_NUMBER` (evidencia 17).
- [x] [O] Validación de eventos duplicados, inválidos, fuera de orden y demasiado tardíos. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO-CAPSTONE (09/12, gen4): `lote-01` (4 duplicados, 4 fuera de orden, 3 tardíos, 7 inválidos) y `lote-02` (duplicado interno, fuera de orden y duplicado de `lote-01`), conciliados contra esperados independientes.
- [x] [O] Validación de consistencia analítica y mínimo privilegio PostgreSQL. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. F06-06: pruebas positivas y negativas de privilegios efectivos por rol. Avance 1.5.C (08/12): matriz de privilegios probada en base efímera (ver CA05). Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: conciliación 22 y matriz de privilegios (CA05-3).
- [x] [O] Medición de lag y Freshness. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. VALIDADO-1.7 (10/12, gen5b, `capstone-runs\data-engineering-capstone-gen5b\evidence-17\18_observabilidad.txt`): `millis_behind_latest` 0 en ambos shards; latencia Kinesis→PostgreSQL p50 ≈ 440 ms, p95 768/821 ms, máx. 1545/2202 ms; publicación→commit Iceberg 16–56 s (acotado por el checkpoint de 60 s); frescura de la MV OK (refresco cada ~30 s, 0 fallidos). `end_to_end_ms` del consumidor no es una latencia real con `event_time` sintético. Limitación: cupo compartido de GetRecords en LocalStack (contador `throttled`).
- [x] [O] Captura Flink Web UI: job saludable, sin excepciones, y checkpoints exitosos visibles (una o varias capturas si es necesario). — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Preparada en gen5b (`06a`/`06b`, `capstone-runs\data-engineering-capstone-gen5b\evidence-17\capturas\INSTRUCCIONES_CAPTURAS.md`). OBTENIDA (10/12, gen5b, revisada por Gabriela y Echo): `06a_flink_ui_job_gen5b.png` (job `161fbf3c…` RUNNING, 10/10 tareas) y `06b_flink_ui_checkpoints_gen5b.png` (25 completados, 0 fallidos, restauración desde `c2e28c0e…/chk-11`); `capstone-runs\data-engineering-capstone-gen5b\evidence-17\capturas\`, SHA256 en `SHA256_CAPTURAS.txt`.
- [x] [O] Captura PostgreSQL: registros con arrival_timestamp actualizado y lag de ingesta verificable. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Preparada en gen5b (`06c`, consulta `capturas\captura_postgresql.sql`). OBTENIDA (10/12, gen5b, revisada): `06c_postgresql_arrival_lag_gen5b.png` (arrival_timestamp, latencia p50/p95/máx por shard, checkpoints, rechazados, frescura de la MV y `millis_behind_latest=0`); `capstone-runs\data-engineering-capstone-gen5b\evidence-17\capturas\`.
- [x] [O] Captura DuckDB: consulta sobre Iceberg con datos persistidos; acompañar con consulta de conciliación. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Preparada en gen5b (`06d`, `app/reconcile_batch.py`). OBTENIDA (10/12, gen5b, revisada): `06d_duckdb_iceberg_conciliacion_gen5b.png` + `06d_reconcile_captura.json` (Iceberg `transaction_metrics` 11 y `late_events` 5; 12 grupos OK; diferencia 0 / 0.00; Estado OK); `capstone-runs\data-engineering-capstone-gen5b\evidence-17\capturas\`.
- [ ] [R] Prueba controlada de concentración por shard y límites de emulación LocalStack. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — mejora opcional; se recomienda no implementarla antes de la entrega.
- [x] [O] Evidencias y métricas coherentes de la misma ejecución, incluyendo despliegue tflocal, terraform validate AWS, Firehose/S3, temporalidad y recuperación. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Avance 1.7 (gen5b): las 3 evidencias obligatorias, Bronze completo, despliegue `tflocal apply`, temporalidad, recuperación, replay, observabilidad y conciliación provienen de la misma ejecución (evidencias 01–23 y `capturas\`). Falta asociar el `terraform validate` AWS a esta corrida. Avance 10/12: `validate` estático de `dev` y `local` sobre el mismo código Terraform de la corrida (`52119e0`), evidencia 24; posterior a la corrida, no simultáneo. Queda a revisión si esta asociación por código alcanza el criterio. Avance 1.8.2 (10/12): Asociación del `validate` aceptada (código Terraform idéntico, ejecución posterior declarada). Las capturas cubren: 06a job RUNNING con las 10 tareas activas (la ausencia de excepciones se acredita con la evidencia textual 18, 0 excepciones; la pestaña Exceptions no aparece en la captura); 06b 25 checkpoints completados, 0 fallidos, restauración de `chk-11`; 06c `arrival_timestamp`, latencias y `millis_behind_latest`=0 por shard; 06d DuckDB sobre Iceberg (`transaction_metrics` 11, `late_events` 5) con conciliación OK.
- [x] [O] Documentación del apagado seguro del entorno aislado. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. IMPLEMENTADO (10/12): README, paso 8 de "Reproducción desde un clon limpio" (control de operaciones críticas, resguardo, `stop` ordenado sin `down -v`, límites de `PERSISTENCE=0` y sin HA, detener antes de cerrar Docker Desktop). PRUEBA DE REPRODUCIBILIDAD gen6 (10/12, clon nuevo de `523556b`, LocalStack 4573): aplicado: 6 servicios detenidos en orden, volúmenes conservados (`chk-4` retenido). Observación: JobManager y LocalStack con código 137 por el plazo de 10 s; el README indica `-t 30` para Flink (no ejercitado). Avance 1.8.2 (10/12): Evidencia gen6 aceptada (`gen6-evidence\23_apagado_seguro.log`); el plazo `-t 30` documentado para Flink no se ejercitó.

Criterios asociados: CA01 a CA05, CE01 a CE04.

### 1.8 - Documentación técnica

#### README reproducible

- [x] [O] README con prerrequisitos y configuración externa; secuencia operativa comenzando con docker compose up, bootstrap, tflocal apply, compilación/submit, ejecución del consumidor y productor, consultas de validación, terraform validate AWS y apagado seguro. — Estado vigente: cerrado (ver el último avance). Antecedente: EN CURSO (README transitorio). Avance 10/12: sección "Reproducción desde un clon limpio: prerrequisitos y secuencia" (`.venv` y `requirements-dev.txt`, token como prerrequisito, `.env` por laboratorio, imágenes, PowerShell 5.1, sesión antes del Submit, `tflocal apply` literal, esperados independientes, publicación por fases, Bronze, conciliación y `terraform validate`). Falta: apagado seguro y revisión editorial (1.8). Avance 10/12: apagado seguro agregado; secuencia completa comprobada en la prueba de reproducibilidad gen6 (todos los pasos funcionaron como están escritos). La revisión editorial queda en 1.8. F06-07: incluir un procedimiento reproducible de prueba híbrida con otra ventana UTC, un caso MISMATCH y un grupo ausente.
- [x] [O] Rutas y comandos verificados en clon desde GitHub. — Estado vigente: cerrado (ver el último avance). Antecedente: PENDIENTE. Cierre 1.8.3 (10/12): VALIDADO-CAPSTONE: secuencia del README seguida desde un clon de GitHub en gen6. 1.8.2 no cambió comandos del Capstone; `README_PREENTREGAS.md` conserva comandos con rutas anteriores (histórico; se resuelve en la revisión editorial).

#### DAAT

- [ ] [O] Diagrama de arquitectura local y arquitectura objetivo AWS, con ramas histórica, caliente y cruda. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Configuración crítica del sistema, coherente con las variables y outputs reales. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [R] Documentación explícita del contrato de eventos. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Justificación de shards, retención y paralelismo. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Justificación de checkpoints y Watermarks. — PENDIENTE. Incluir el riesgo residual observado en gen4: el watermark no forma parte del estado restaurado y, hasta que vuelve a avanzar, un evento de una ventana ya emitida genera un agregado parcial adicional en Iceberg. Alternativas productivas por evaluar (no implementadas): persistir el progreso temporal en el estado de Flink y aplicar una estrategia de actualización de agregados en Iceberg que preserve su consistencia. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [R] Justificación del TTL de deduplicación, si se implementa. — PENDIENTE en el DAAT; insumo técnico en la sección 1.6 del README. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Documentación de semántica exactly-once, idempotencia y sus límites. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Análisis de backpressure y recuperación ante fallos, incluyendo estrategia de reinicio y restauración de Flink. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Análisis de hot shards y distinción entre concentración local y saturación real de AWS. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Análisis de trade-offs y costos. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [R] Analizar lectura compartida por shard de Kinesis y verificar cuotas oficiales vigentes (caudal y llamadas GetRecords), modalidades reales de lectura de Flink, consumidor PostgreSQL y Firehose; comparar consumo estándar y Enhanced Fan-Out, capacidad dedicada y costos según modo de capacidad y tarifas AWS. Relacionar concurrencia, hot shards, lag y backpressure; distinguir concentración de eventos de saturación real. No extrapolar mediciones de LocalStack a AWS. — PENDIENTE. Avance 1.5.C (08/12): dato local: con Flink, Firehose y el consumidor leyendo el mismo stream, LocalStack devolvió `ProvisionedThroughputExceededException` al consumidor (25 en 77 s; luego 41 en 92 s tratados por shard sin errores); Flink sin checkpoints fallidos ni excepciones. Insumo del análisis: el cupo compartido (5 GetRecords/s y 2 MB/s por shard para consumidores estándar) también rige en AWS; las cifras de LocalStack no se extrapolan. Cierre 1.8.3 (10/12): reclasificado [O]→[R]: cuotas oficiales y Enhanced Fan-Out profundizan el análisis de saturación exigido; rigor. abierto — depende del DAAT.
- [ ] [O] Justificación de mínimo privilegio y resultado de auditoría de comodines; no presentar excepciones como cumplimiento automático. — PENDIENTE. F06-01 y F06-06 (matriz de permisos por rol). Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Documentación del ciclo de vida Terraform. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Plan de migración de endpoints y credenciales, catálogo JDBC a Glue, Flink local a Managed Service for Apache Flink y consumidor/PostgreSQL a Redshift Serverless con Streaming Ingestion. — PENDIENTE. F06-03: comparar `REFRESH MATERIALIZED VIEW CONCURRENTLY` de PostgreSQL con el refresco automático o incremental de Redshift, incluidas sus restricciones. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Limitaciones del entorno local frente a AWS. — PENDIENTE (incluir PERSISTENCE=0 de LocalStack Hobby y la guarda de endpoint interno de Flink). F06-08: enumerar expresamente las verificaciones AWS reales pendientes (conectividad, Glue, S3, KMS, Streaming Ingestion), no ejecutadas por las restricciones del proyecto. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Evidencias de Flink UI, PostgreSQL y DuckDB, métricas de lag/checkpoints/freshness y conciliación. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.
- [ ] [O] Documento de Arquitectura y Auditoría Técnica completo en PDF, con enlaces accesibles al repositorio y evidencias. — PENDIENTE. Cierre 1.8.3 (10/12): abierto — depende del DAAT.

Referencias técnicas para revisar durante la implementación:

- Redshift Serverless (EVR, AZ y subredes): https://docs.aws.amazon.com/redshift/latest/mgmt/serverless-usage-considerations.html
- Kinesis GetRecords: https://docs.aws.amazon.com/kinesis/latest/APIReference/API_GetRecords.html
- Cuotas de Kinesis: https://docs.aws.amazon.com/streams/latest/dev/service-sizes-and-limits.html
- Enhanced Fan-Out: https://docs.aws.amazon.com/streams/latest/dev/enhanced-consumers.html
- Precios de Kinesis: https://aws.amazon.com/kinesis/data-streams/pricing/
- AWS IAM Service Authorization Reference: https://docs.aws.amazon.com/service-authorization/latest/reference/reference_policies_actions-resources-contextkeys.html

Criterios asociados: CE01 a CE04.

### 1.9 - Auditoría y presentación

- [x] [O] Auditoría de criterios de aceptación y evaluación. — Cierre 1.8.3 (10/12): Auditoría de criterios cerrada con el contraste literal de la consigna (sección 3.1). Enlaces y versión publicada se verifican en 1.9-8.
- [ ] [O] Revisión de secretos y archivos versionados. — Cierre 1.8.3 (10/12): abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [O] Incorporación de evidencias definitivas y verificación del repositorio remoto. — Cierre 1.8.3 (10/12): abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [D] Verificar integración de Pre-entrega 04, Pre-entrega 05 (PR #4) y Pre-entrega 06 (PR #5) a main, respetando la estrategia acordada de merge commit. Gestionar esas integraciones por separado y no modificar main ni ramas anteriores sin autorización. — Cierre 1.8.3 (10/12): reclasificado [O]→[D]: decisión interna de consolidación; la consigna no exige integrar a main. abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [D] Verificar genealogía del commit base y que el diff y la lista de commits del PR contengan únicamente los cambios del Capstone previstos; si el historial se integró de otro modo, revisar diferencias antes de abrir el PR. — Cierre 1.8.3 (10/12): reclasificado [O]→[D]: decisión interna (genealogía del PR). abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [D] Pull Request del Proyecto Final. — Cierre 1.8.3 (10/12): reclasificado [O]→[D]: decisión interna; la consigna no exige un PR. abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [D] Integración del Capstone a main mediante merge commit, previa autorización expresa, y verificación de la versión vigente en GitHub ANTES de enviar el PDF. — Cierre 1.8.3 (10/12): reclasificado [O]→[D]: decisión interna; la consigna solo exige un enlace accesible al repositorio. abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [O] Permalinks al commit definitivo, enlaces accesibles y comprobación de que main contiene los archivos y evidencias referenciados. — Cierre 1.8.3 (10/12): abierto — se resuelve en 1.9 (estado final del repositorio).
- [ ] [O] Revisión del PDF y presentación del archivo final. — Cierre 1.8.3 (10/12): abierto — se resuelve en 1.9 (estado final del repositorio).

Decisión pendiente para 1.9 (no es un ítem nuevo): decidir si `CHECKLIST_FINAL.md` deja de versionarse (`git rm --cached`, conservando la copia local y sin reescribir el historial). La consigna exige solo el PDF del DAAT con el enlace al repositorio; no exige publicar este checklist, `AGENTS.md` (solo local) ni `README_PREENTREGAS.md` (se conserva), ni integrar a `main` (decisión propia de consolidación). Registrado en 1.8.2 (10/12).

---

## 3.1 CONTRASTE LITERAL CON LA CONSIGNA (1.8.3, 10/12/2026)

Contraste del texto completo de la consigna original (provisto el 10/12) con la auditoría 1.8.1, las correcciones 1.8.2 (`4fda868`) y este checklist. Se conservan los 234 ítems y sus antecedentes; los cambios de prioridad se anotan en cada ítem.

### Lo que la consigna exige literalmente

- Entregable único: DAAT en PDF (`Nombre_Apellido_Capstone_RealTime.pdf`) con diagrama, enlace público o accesible al repositorio (IaC, Flink, consumidor y SQL), evidencia end-to-end local, análisis de trade-offs y plan de paso a AWS. Enviar únicamente el PDF.
- Secciones del DAAT: diagrama (Source → Kinesis → Flink → S3/Iceberg y capa analítica); configuración crítica (checkpoint interval, parallelism, shard count); validación con tres capturas (Flink UI sin excepciones y con checkpoints completados, PostgreSQL con `arrival_timestamp`, DuckDB sobre Iceberg); análisis de fallos (saturación de un shard y su detección); paso a AWS (endpoints, credenciales, JDBC → Glue, clúster local → Managed Flink, PostgreSQL → Redshift Streaming Ingestion). La descripción agrega: backpressure desde la capa analítica hasta Kinesis, recuperación del estado de Flink y ciclo de vida del stack con Terraform.
- Repositorio: `docker-compose.yml` en la raíz, `/terraform`, `/flink-app`, `/ingest-consumer`, `/sql` (tablas Iceberg, vistas materializadas, roles PostgreSQL y consultas de validación).
- Prueba final: `docker compose up`, `tflocal apply` desde cero, `terraform validate` de Managed Flink, Glue y Redshift Serverless, job y consumidor, eventos sintéticos visibles en Iceberg y en la vista materializada.
- Errores comunes: sin hardcoding (IDs de cuenta, endpoints de LocalStack, nombres de recursos), dimensionamiento justificado como si corriera en AWS, idempotencia del sink, README que permita levantar todo con `docker compose up` y los comandos documentados.

### Diferencias con interpretaciones anteriores

- No son exigencias de la consigna: el Pull Request, la integración a `main`, la verificación de la genealogía de las pre-entregas, el versionado de este checklist y `AGENTS.md`. Son decisiones internas (1.9-4 a 1.9-7 reclasificadas a [D]). La sección 6 se ajusta en consecuencia.
- La consigna define el lag como llegada a Kinesis → inserción analítica; la latencia end-to-end (CA04-6, 1.6-18) es rigor ([R]). El análisis de cuotas y Enhanced Fan-Out (1.8-13) profundiza la saturación de shards exigida ([R]).
- "Sin permisos `*` sobre recursos de producción": los 5 `Resource = "*"` restantes (6 acciones) son listados, una creación condicionada por etiquetas y una consulta de costos; ninguno otorga acceso a recursos del pipeline (README 1.4.C; CA05-2).
- La captura de Flink debe mostrar "sin excepciones": 06a/06b no muestran la pestaña Exceptions; se acompañan con las evidencias textuales 13 y 18 (CA04-4).
- La consigna no pide ejecutar el DDL de Iceberg ni desplegar en AWS: el DDL se validó solo estáticamente contra Java y la arquitectura AWS solo con `terraform validate`.

### Clasificación por origen (234 ítems)

| Origen | Ítems |
| ------ | ----- |
| Requisito explícito de las instrucciones, del entregable o de "errores comunes" (incluye su desagregación operativa) | 102 |
| Criterio de aceptación global (CA01–CA05) | 41 |
| Criterio de evaluación (CE01–CE04) | 21 |
| Mejora de rigor técnico ([R]/[D]) | 29 |
| Decisión interna de organización | 41 |
| Recomendación productiva | 0 (viven en las notas: acotar `ce:GetCostAndUsage` a la vista PRIMARY, persistir el progreso temporal de Flink o actualizar agregados en Iceberg, Enhanced Fan-Out, verificaciones AWS reales de F06-08) |
| **Total** | **234** |

Decisiones internas: 1.1-1, 1.1-2, 1.1-3, 1.1-4, 1.1-5, 1.2-1, 1.2-2, 1.2-3, 1.2-4, 1.2-5, 1.2-6, 1.2-7, 1.3-9, 1.3-10, 1.3-11, 1.3-12, 1.3-14, 1.3-15, 1.3-16, 1.3-17, 1.3-18, 1.3-19, 1.3-20, 1.3-21, 1.3-22, 1.3-23, 1.3-25, 1.3-26, 1.3-27, 1.3-28, 1.3-29, 1.3-30, 1.3-31, 1.3-32, 1.3-33, 1.4-12, 1.9-1, 1.9-4, 1.9-5, 1.9-6, 1.9-7.

Rigor técnico: CA02-2, CA03-6, CA04-6, CA04-7, CA04-8, 1.4-11, 1.4-20, 1.4-23, 1.4-24, 1.4-29, 1.5-5, 1.5-9, 1.5-10, 1.5-12, 1.5-13, 1.5-15, 1.5-18, 1.5-23, 1.6-2, 1.6-6, 1.6-9, 1.6-11, 1.6-18, 1.6-20, 1.6-23, 1.7-16, 1.8-5, 1.8-8, 1.8-13.

### Estado final por prioridad

VAL = validado (ejecución Capstone o validación estática declarada); NA = no aplicable (marcado, no es una validación); DAAT = depende del documento; 1.9 = depende del cierre; OPT = mejora opcional.

| Prioridad | VAL | NA | DAAT | 1.9 | OPT | Total |
| --------- | --- | -- | ---- | --- | --- | ----- |
| [O] | 152 | 1 | 24 | 6 | 0 | 183 |
| [R] | 33 | 1 | 4 | 0 | 4 | 42 |
| [D] | 2 | 1 | 0 | 4 | 2 | 9 |
| **Total** | 187 | 3 | 28 | 10 | 6 | 234 |

Las mejoras opcionales (OPT) no bloquean la entrega y se recomienda no implementarlas antes de entregar.

---

## 4. EVIDENCIAS

Directorio: evidencias/proyecto-final/ (vacío al 08/12/2026; capturas conservadas externamente). Al 10/12 contiene 06a–06d y `06d_reconcile_captura.json`.

| ID | Archivo | Descripción | Criterio |
| -- | ------- | ----------- | -------- |
| 01 | 01_creacion_rama_capstone.png | Creación y validación de la rama | Control de versiones |
| 02 | 02_estructura_repositorio_capstone.png | Estructura modular, organización SQL y validación del stage previo al cierre | CE01, CE03 (estructural) |
| 05k | 05k_apply_infraestructura_modular_capstone.png | Apply de infraestructura modular local | CA01 (ejecución local) |
| 05l | 05l_idempotencia_terraform_capstone.png | Idempotencia Terraform (0 cambios) | CA01, CE03 |
| 05m | 05m_reconstruccion_automatizada_capstone.png | Reconstrucción automatizada aislada | CA01, CE02 |
| 05n | ~~05n_kinesis_firehose_s3_bronze_validado.png~~ (no existe) → `evidence-17\23_bronze_completo.txt` (gen5b, 91/91 por contenido y multiplicidad; SHA256 `77d35ee9…`) | Kinesis → Firehose → S3 Bronze | CA01 (Firehose) |

Las filas 05k–05n están seleccionadas, pero su existencia física y legibilidad están pendientes de verificar antes de incorporarlas. Avance 1.8.2 (10/12): 05k, 05l y 05m existen en `OneDrive\Pictures\Screenshots\proyecto-final\` (fuera del repositorio); 05n nunca se generó y su función la cubre la evidencia textual de Bronze indicada en la tabla. Capturas obligatorias de la corrida definitiva (06a–06d) en `evidencias/proyecto-final/` (sección 1.7).

Evidencias intermedias propuestas para gen3 (1.5.3.B.2 y B.3), pendientes de captura por Gabriela; no son las capturas obligatorias definitivas, que se obtendrán en la corrida integral de 1.7:

| ID | Archivo propuesto | Descripción | Criterio |
| -- | ----------------- | ----------- | -------- |
| 05o | 05o_reconstruccion_gen3_estado_inspect.png | Inspección de solo lectura del estado gen3 (25 recursos, serial 2). El resultado original del apply no se capturó; su respaldo es el SHA256 del plan auditado y del estado remoto (sección 7). | CA01 (ejecución local) |
| 05p | 05p_servicios_gen3_postgres_flink.png | Servicios gen3 saludables y Flink con TaskManager y slots | CA01, CE02 |
| 05q | 05q_flink_submit_intencion_jobid_gen3.png | Registros de intención y resultado asociados al JobID | CE02, CE04 |
| 05r | 05r_flink_ui_job_running_gen3.png | Flink Web UI con el job RUNNING y sin excepciones | CA04 (intermedia) |
| 05s | 05s_flink_checkpoint_completado_gen3.png | Pestaña Checkpoints con al menos un checkpoint COMPLETED | CA03, CA04 (intermedia, en reposo) |
| 05t | 05t_flink_submit_idempotente_gen3.png | Segunda invocación sin reenvío y único job activo | CE04 |

Respaldo textual (fuera del repositorio, sin secretos): respuestas REST de Flink del 08/12/2026 en `capstone-runs\data-engineering-capstone-gen3\evidence-b3\` y registros en `flink-submits\`.

Evidencias obligatorias definitivas de la corrida 1.7 (gen5b, 10/12/2026; misma ejecución; revisadas por Gabriela y Echo; conservadas en `capstone-runs\data-engineering-capstone-gen5b\evidence-17\capturas\`):

| ID | Archivo | Bytes | SHA256 | Criterio |
| -- | ------- | ----- | ------ | -------- |
| 06a | 06a_flink_ui_job_gen5b.png | 121172 | `ffe2cda6390bb19779827d5e79052eef702819e95a3bcec80306584a630bc40b` | CA04 (Flink UI) |
| 06b | 06b_flink_ui_checkpoints_gen5b.png | 103152 | `299231c1bea589a32b782f3109dd55314297f7cb1ef113f0858821b14165ddc1` | CA03, CA04 (checkpoints) |
| 06c | 06c_postgresql_arrival_lag_gen5b.png | 58677 | `726785fdeb41c3de67215eecd3b4632fe7d31f3cd5be60531adee62ae81c2736` | CA02, CA04 (arrival_timestamp, lag) |
| 06d | 06d_duckdb_iceberg_conciliacion_gen5b.png | 93898 | `cbe9023ee4cbc0d1a506296ad1a297cad3ccc44d1f6489ad7332561467d6852e` | CA02 (DuckDB/Iceberg, conciliación) |
| 06d (JSON) | 06d_reconcile_captura.json | 15876 | `22784c0d6593c7faca729aad5a254108f951ca55d6094d0e5effdcd58e404e46` | CA02 |

La Flink UI muestra hora local (UTC−3). Copiadas a `evidencias/proyecto-final/` el 10/12 (SHA256 reverificados, idénticos a los de la tabla; originales conservados fuera del repositorio), junto con `06d_reconcile_captura.json` (sin secretos ni rutas personales: endpoints de loopback, rol sin contraseña, metadata Iceberg y nombres base de manifiestos).

Evidencias obligatorias (texto original, ya obtenidas en 06a–06d) (numeración al momento de captura): Flink Web UI con ejecución saludable y checkpoints; PostgreSQL con arrival_timestamp y lag; DuckDB consultando Iceberg. Complementar con freshness, conciliación y despliegue reproducible.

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

Modalidad: entrega exclusiva del archivo PDF, después de verificar la integración autorizada del Capstone a main y la accesibilidad de los enlaces. Aclaración 1.8.3 (10/12): la consigna exige solo el PDF con un enlace público o accesible al repositorio; la integración a `main` es una decisión interna de consolidación. `CHECKLIST_FINAL.md` sigue versionado hasta completar la auditoría y el DAAT; en 1.9 se evaluará retirarlo del seguimiento (copia local, sin reescribir el historial). `AGENTS.md` es solo local; `README_PREENTREGAS.md` se conserva como histórico.

---

## 7. ESTADO VIGENTE Y TRAZABILIDAD (08/12/2026)

### Inspección 1.5.3.B.0 (solo lectura)

- Git: `feature/capstone-realtime` en 18ab283, sincronizada con origin; tres stashes intactos; `git diff --check` sin errores.
- Cambios locales sin commit: `.env.example`, `docker-compose.yml` y `flink-app/src/main/java/com/dataengineering/LakehouseJob.java`. `AGENTS.md` sin seguimiento por decisión (fuera de Git).
- Docker Desktop activo; todos los contenedores del proyecto detenidos; solo `urban-data-control-plane` en ejecución (no se interviene).
- L4568 conserva contenedores LocalStack, PostgreSQL, JobManager y TaskManager, y volúmenes `localstack_data`, `postgres_data` y `flink_checkpoints`. L4569 conserva solo LocalStack y su volumen. Proyectos históricos (`capstone`, `capstone-clean`, `local`, `pre05`) y sus volúmenes conservados.
- Estado de los recursos LocalStack: desconocido (contenedores detenidos y `PERSISTENCE=0`). Es un riesgo conocido de que no persistan; no se verificó su pérdida efectiva ni la compatibilidad de los metadatos Iceberg de L4568.
- Puertos 4566–4570, 5432–5435 y 8081–8083 libres.

### Recomendaciones docentes confirmadas

Pre-entrega 05: aprobada con 93/100, sin devolución detallada adicional. Pre-entrega 06: devolución completa confirmada. Cada recomendación se integró en los ítems existentes, sin crear tareas paralelas:

| ID | Recomendación confirmada (Pre-entrega 06) | Ítems donde se integra |
| -- | ----------------------------------------- | ---------------------- |
| F06-01 | Reducir o justificar los permisos adicionales del consumidor y `ListStreams` con comodín; eliminarla si no se usa o justificar su alcance conforme a AWS. | CA05 (mínimo privilegio y comodines); 1.4 Streaming Ingestion, auditoría de comodines y eliminación de permisos; 1.8 justificación de mínimo privilegio. **Estado 09/12: cerrada en lo estático (1.4.C)**: Glue retirado del rol de Redshift; `ListStreams` justificado con la documentación oficial; sin ejecución en AWS. |
| F06-02 | Comentar el SQL: CTE, ventanas temporales UTC, tolerancias de comparación y bloques de privilegios. | CA05 roles PostgreSQL; 1.6 generalización de `consistency.sql`. **Estado 09/12: resuelta y validada** en el SQL del Capstone; SQL históricos sin comentar [D]. |
| F06-03 | Profundizar las diferencias entre `REFRESH MATERIALIZED VIEW CONCURRENTLY` y el refresco automático o incremental de Redshift, con sus restricciones. | 1.8 plan de migración. **Estado 09/12: pendiente (DAAT).** |
| F06-04 | Conectar efectivamente `kinesis_rejected_events` y demostrar un refresco posterior a la llegada de nuevos registros. | CA02 vista materializada y eventos inválidos; 1.5 consumidor continuo; 1.6 eventos inválidos. **Estado 09/12: resuelta y validada** (gen4). |
| F06-05 | Convertir el consumidor por lotes en un servicio continuo con reintentos, backoff, recuperación y monitoreo de errores. | 1.5 consumidor continuo; CA04 detección de retrasos del consumidor. **Estado 09/12: resuelta y validada** (gen4). |
| F06-06 | Matriz de permisos esperados por rol y verificación de privilegios efectivos con pruebas positivas y negativas. | CA05 roles PostgreSQL; 1.7 mínimo privilegio PostgreSQL; 1.8 justificación de mínimo privilegio. **Estado 09/12: resuelta y validada**; revalidación en 1.7. |
| F06-07 | Procedimiento reproducible en el README para la prueba híbrida con otra ventana UTC, un caso MISMATCH y un grupo ausente. | 1.8 README; 1.6 detección de diferencias entre ramas. **Estado 09/12: resuelta y validada.** |
| F06-08 | Plan controlado y comprobaciones reales de conectividad, Glue, S3, KMS y Streaming Ingestion antes de habilitar AWS. | 1.4 validate AWS definitivo; 1.8 limitaciones del entorno local. Solo validación estática y local. **Estado 09/12: recomendación productiva**; limitación documentada en el DAAT. |

Conflictos y observaciones para revisión:

- F06-08 excede las restricciones del proyecto (sin plan, apply ni destroy contra AWS real). Por las restricciones registradas, para las partes exclusivas de AWS alcanza con definirlas y validarlas mediante `terraform validate`; las comprobaciones reales quedan documentadas como pendientes, no ejecutadas. Las prioridades no cambian.
- F06-07 agrega un procedimiento al README que la consigna no pide de forma explícita; se integra en el ítem [O] del README sin cambiar su prioridad. Revisar si conviene tratarlo como [R].
- F06-01 concuerda con el criterio CA05 de no usar comodines sobre recursos de producción; `kinesis:ListStreams` se audita igual que los demás comodines.

Las demás mejoras del checklist (deduplicación, late events, parametrización de watermarks, etc.) son requisitos de la consigna o propuestas técnicas, no devoluciones docentes.

### Bloque 1.5.3.B.1 — script de submit (08/12/2026)

- Archivo: `scripts/Submit-CapstoneFlinkJob.ps1` (nuevo, sin commit). Estado: IMPLEMENTADO, con validación estática y negativa. No es VALIDADO-CAPSTONE.
- Validaciones: parser de Windows PowerShell 5.1 sin errores; archivo ASCII; 20 pruebas negativas (parámetros, Plan + Build, proyectos históricos, rutas de checkpoint, sesión ausente o incoherente, gen3 inexistente) con bloqueo en el control esperado; 4/4 pruebas aisladas de exclusión mutua (concurrencia, liberación, bloqueo abandonado y recuperación). Docker, volúmenes y `capstone-runs` sin cambios antes y después.
- Plan contra gen3 inexistente: 4 controles superados (parámetros, sesión, herramientas y artefacto, SHA256 `f5b37b098e0935dca36c0db103fd578e3a4c9787282530b40f8795f205aebe5b`); primer bloqueo: 0 contenedores LocalStack del proyecto.
- Pendiente de B.3: ejecución funcional (identidad STS, outputs del estado remoto, configuración de los contenedores, ayuda del CLI, copia, submit, RUNNING, checkpoint, registro operativo), límite REST frente al JAR de 162383354 bytes y restauración desde checkpoint. Decisión: mantener la configuración REST por defecto en la primera ejecución; analizar logs y configuración efectiva solo si B.3 muestra un problema real.
- Revisión posterior (08/12/2026) de submits ambiguos: se corrigieron dos defectos. (1) Un registro `SUBMIT_AMBIGUOUS` no bloqueaba nuevos submits si Flink no mostraba ningún job; ahora Plan y Submit se bloquean hasta que exista `resolution-<registro>.json` con `decision` y `resolvedBy` (procedimiento manual documentado en el encabezado del script). (2) El `finally` eliminaba siempre la copia temporal; ahora se conserva si hubo intento de submit sin confirmación de JobID, y el registro indica su ruta y retención. Un fallo posterior a un JobID confirmado se registra como `SUBMIT_ACCEPTED_NOT_RUNNING` (procedencia verificable). Liberar el mutex no confirma la finalización del proceso remoto.
- Pruebas versionadas en `tests/submit/` (sin rutas temporales ni secretos): `Test-SubmitFlinkJobNegative.ps1` 20/20 (usa un proyecto de prueba inexistente y verifica precondiciones; Docker y `capstone-runs` sin cambios), `Test-SubmitFlinkJobLock.ps1` 5/5 y `Test-SubmitFlinkJobAmbiguity.ps1` 12/12 (bloqueo sin job visible, resolución incompleta o inválida, regla de conservación y orden de controles en el script).

### Bloque 1.5.3.B.2 — reconstrucción gen3 (08/12/2026, completado)

- Controles previos: contexto `desktop-linux`; gen3 sin contenedores, volúmenes, redes ni directorio de ejecución; puertos 4570/5435/8083 libres; sin variables AWS, Terraform, Docker o proxy heredadas; sin overrides ni estados en los roots; solo `urban-data-control-plane` en ejecución. Existe `~/.aws` en el host (no se leyó); lo neutralizan las credenciales ficticias explícitas, la eliminación de perfiles y los endpoints auditados.
- Bootstrap (`Start-CapstoneBootstrap.ps1`): COMPLETADO. LocalStack gen3 HEALTHY en `127.0.0.1:4570`, APIs vacías, override con 105 endpoints, todos locales; plan 4 CREATE (SHA256 `55E4BF81…D75F`), apply 4/4, estado bootstrap 4/4 (SHA256 `5AB1C42D…85F9`), backend con versionado, AES256 y bloqueo público, vacío.
- Despliegue modular (`Deploy-CapstoneInfrastructure.ps1 -Mode Deploy`): DETENIDO. Se invocó con `2>&1`; en PowerShell 5.1 el banner de deprecación que `tflocal` escribe en stderr se convirtió en un `NativeCommandError` terminante durante la generación del override (DRY_RUN), antes de init, plan y apply. Verificado: backend remoto con 0 objetos, sin streams, override retirado, `backend.tf` íntegro, sin procesos Terraform activos. Residuo: `modular-automation-a4d3d54972714d67b2a9d5081a6cb608\` (solo `backend.generated.hcl` y `backend.original.tf.bak`, sin estado ni plan), que activa el guard de no reutilización del script. El reintento requiere una decisión sobre ese directorio.
- Residuo: con autorización, renombrado a `failed-20261208-modular-automation-a4d3d54972714d67b2a9d5081a6cb608\` tras verificar ruta, ausencia de enlace, contenido (solo los 2 archivos), procesos, destino inexistente y backend sin cambios. SHA256 iguales antes y después (`AAEEC18C…E632`, `98E437D9…498C`; este último coincide con `backend.tf`). No se eliminó ni alteró contenido ni el guard de no reutilización.
- Despliegue modular (reintento sin `2>&1` y sin desactivar el manejo de errores): COMPLETADO. Ejecución `modular-automation-70e619ec38814767997ae55d23f2c951`; override con 110 URLs, 0 externas; plan 25 creaciones, 0 modificaciones, 0 eliminaciones ni reemplazos, SHA256 `63512FEE…9B89`; se aplicó exactamente ese plan: 25/25; estado remoto serial 2 (SHA256 `CAEB1AF7…F258`), respaldo con integridad verificada; plan posterior sin cambios (idempotencia sin segundo apply). El backend contiene solo `local/terraform.tfstate`.
- Verificación independiente por API local: Kinesis ACTIVE, 2 shards abiertos, 24 h, PROVISIONED; Firehose ACTIVE, prefijo `bronze/ingesta/`, buffer 5 MB / 60 s, `error_output_prefix` aún con expresiones, 0 objetos en Bronze; VPC, 2 subredes privadas, endpoint S3 Gateway, 0 Internet Gateways; 3 roles IAM, 2 políticas, 2 alarmas. Firehose no se declara validado en gen3: no se enviaron eventos.
- Servicios: `docker compose up -d --no-recreate postgres checkpoint-init jobmanager taskmanager` (LocalStack conservó su ID de contenedor). PostgreSQL 16.16 saludable: 8 roles (los tres `*_app` y `lakehouse_user` con login; ninguno superusuario; membresías `ingestion_app`→`ingestion_writer`, `mv_refresh_app`→`mv_refresh_owner`, `duckdb_app`→`duckdb_reader`), 3 tablas y `mv_transactions` (owner `mv_refresh_owner`), 0 filas, 0 líneas ERROR/FATAL. Flink 1.20.5: REST `127.0.0.1:8083`, 1 TaskManager, 2/2 slots libres, 0 jobs, configuración de checkpoints y reinicio efectiva, límite REST sin modificar; volumen `flink:flink 770`, escribible por `flink` en ambos contenedores.
- Submit en modo Plan: 13 controles superados, código 0, sin archivos creados; ARN `arn:aws:kinesis:us-east-1:000000000000:stream/data-engineering-local-stream`; huella de configuración `33584ec725c3ae23`; JAR SHA256 `f5b37b09…be5b`. No se repitieron las 37 pruebas de B.1 (sin cambios en el script).
- Observación no reproducida: la primera medición de cambios en `capstone-runs` durante el Plan indicó una diferencia; dos mediciones controladas posteriores (escritura y acceso) dieron 0 diferencias. No se considera hecho comprobado.
- Riesgo identificado (sin implementar): el registro `SUBMIT_AMBIGUOUS` se escribe después de `flink run`. Si el proceso PowerShell se termina abruptamente entre el intento y el registro (cierre de ventana, kill, corte de energía) o con Ctrl+C (ejecuta `finally`, no `catch`), no queda registro: la copia temporal quedaría huérfana y un submit posterior podría reenviar si el job aún no es visible. Propuesta acotada: registro `SUBMIT_INTENT` con `CreateNew` y flush antes de `flink run` (intentId, ruta temporal, hash, configuración); registro final que lo referencie; una intención sin resultado final bloquea como un ambiguo; Plan informa copias `/tmp/capstone-submit-*.jar` huérfanas; ampliar `Test-SubmitFlinkJobAmbiguity.ps1`. Requiere autorización.
- Estado al cierre de B.2: gen3 activo. No se enviaron eventos ni jobs; requisitos funcionales de Flink y CA/CE sin cambios.

### Bloque 1.5.3.B.3 — registro de intención y submit real (08/12/2026, completado)

- Registro de intención (sin commit): `intent-<utc>-<intentId>.json` se persiste después del mutex y de todas las validaciones, y antes de copiar el JAR o ejecutar `flink run`. Escritura en `.partial` con `CreateNew` y `Flush(true)` (FlushFileBuffers), renombrado sin sobrescritura al nombre final y relectura verificada; si falla, el script aborta antes de cualquier operación externa. Incluye intentId, UTC, proyecto, puertos e IDs de contenedores, SHA256 y tamaño del JAR, ARN, cuenta, configuración y su huella, bucket/clave/lineage/serial del estado Terraform y ruta temporal prevista (`/tmp/capstone-submit-<sha16>-<intentId>.jar`); sin secretos. Los resultados finales (esquema 2) referencian `intentId` e `intentFile` y también se escriben con flush.
- Auditoría (`Get-SubmitAudit`): bloquean una intención sin resultado, un `SUBMIT_AMBIGUOUS` sin resolución, un `.partial` remanente, registros corruptos o incompletos, resultados que referencian intenciones inexistentes o que no coinciden con su intención y más de un resultado por intención. Cierran una intención: `SUBMIT_RUNNING`, `SUBMIT_ACCEPTED_NOT_RUNNING`, `SUBMIT_FAILED_AFTER_ACCEPT` y `ABORTED_BEFORE_SUBMIT` (fallo comprobado antes del comando remoto). No hay resolución automática por ausencia de jobs. La resolución manual exige `decision`, `resolvedBy`, `verified` y `utc`; los registros originales se conservan.
- Copias temporales: Plan y Submit listan (solo lectura) `/tmp/capstone-submit-*.jar` en el JobManager y las asocian con su intención por el nombre; nunca las eliminan. La eliminación en `finally` sigue limitada a la copia propia con JobID confirmado o sin intento de submit.
- Limitación de durabilidad: el flush protege frente a la terminación del proceso (cierre de ventana, kill, Ctrl+C); ante cortes de energía o caídas del sistema depende de NTFS, la caché del disco y el hardware. Un renombrado perdido deja un `.partial`, que bloquea (fallo cerrado).
- Pruebas: `Test-SubmitFlinkJobAmbiguity.ps1` 35/35 (A1–A7 adaptados a la nueva resolución; I1–I13 intenciones, asociación, corrupción, `.partial`, varias pendientes y resoluciones válidas e inválidas; W1–W4 persistencia, no sobrescritura y fallo de escritura; X1–X2 interrupciones simuladas; C1 clasificación de copias; T1–T3; S1–S4 orden mutex → intenciones → jobs → fin de Plan → revalidación → intención → copia → `flink run`). Regresión: negativas 20/20 y mutex 5/5. El arnés negativo comparaba el texto `Status` de `docker ps` ("Up N minutes"), que cambia en laboratorios activos; se corrigió para comparar ID, estado y creación, y confirmó Docker y `capstone-runs` sin cambios. Parser PowerShell 5.1 sin errores; script ASCII.
- Plan en gen3: 14 controles superados, 0 copias temporales, 0 intenciones pendientes, 0 jobs, 2/2 slots; `capstone-runs` sin cambios.
- Submit real (21:26:21–21:26:52 UTC, sin `-Build`, configuración REST por defecto, `-TimeoutSeconds 300`): 18 controles; intención `c27993d4…a57b` persistida a las 21:26:29.637Z, antes de la copia; copia temporal con SHA256 verificado igual al del JAR (`f5b37b09…be5b`); `flink run -d` con JobID `362d87f83680ff11fb4b86498d57243d`; RUNNING con los 4 vértices; único job activo; registro `SUBMIT_RUNNING` con el mismo intentId, SHA256, ARN, huella y ruta temporal; copia temporal eliminada (0 copias remanentes). Sin error por el tamaño del JAR.
- Primer checkpoint (`GET /jobs/:jobid/checkpoints`): chk-1 COMPLETED, disparado 21:27:26.416Z, confirmado 21:27:26.528Z, 112 ms, 5572 bytes de estado, 0 fallidos, 0 restaurados; configuración del job `exactly_once`, intervalo 60 s, timeout 120 s, máximo concurrente 1, externalización habilitada sin borrado al cancelar, `FileSystemCheckpointStorage`; `_metadata` de 8542 bytes visible desde JobManager y TaskManager (sin modificar). 0 excepciones. Es una validación del checkpointing en reposo, sin eventos: no prueba procesamiento, consistencia ni recuperación.
- Submit idempotente: segunda invocación en modo Submit a las 21:27:47Z; 15 controles; job activo con procedencia verificada; `ALREADY_ACTIVE_VERIFIED`; sin intención, copia ni job nuevos; JobID igual y un único job activo (1/2 slots en uso).
- Estado: gen3 y el job quedan activos. No se produjeron eventos. No se modificaron `LakehouseJob.java`, el consumidor, Terraform ni la configuración REST. Requisitos funcionales de procesamiento y CA/CE sin cambios.

### Bloque 1.5.4 — productor consolidado (08/12/2026, implementado)

- Commit previo: hito Flink en `65264ae` (local, sin push), tras revisar el diff: la secuencia sección + prioridad + requisito de los 233 ítems de HEAD se conserva idéntica en orden y texto; único ítem agregado, el [R] de despliegue en dos fases; 11 casillas pasaron a `[x]`, todas en fases 1.4–1.5. Tres líneas de prosa reescritas sin pérdida de contenido. README con 0 líneas eliminadas respecto de HEAD.
- `AGENTS.md`: excluido localmente con `/AGENTS.md` en `.git/info/exclude` (verificado con `git check-ignore`; no versionado).
- Productores existentes: `producer_flink.py` (Pre-entrega 04, publica en AWS real con perfil; contiene el `validate_event` compartido con el consumidor), `producer_local_test.py` (Pre-entrega 06, LocalStack 4566 fijo) y `tests/tools/producer_lakehouse_fixed_shard.py` (Pre-entrega 05, 4566 fijo, sin validación). Decisión: un productor nuevo que reutiliza `validate_event`; los anteriores se conservan sin cambios.
- `producer/capstone_producer.py`: casos `valid` (PURCHASE/REFUND, `--refund-ratio`), `duplicate`, `out_of_order`, `late` e `invalid` (siete tipos rotativos: JSON mal formado, campo faltante, tipo desconocido, importe negativo, timestamp sin zona, id no UUID, moneda distinta). Salida JSONL opcional (archivo nuevo) con caso, partition key, mitad de hash estimada y datos; resumen por caso, tipo y mitad de hash. No define el manifiesto definitivo.
- Pruebas: `tests/test_capstone_producer.py` 20/20 (conteos, consistencia, reproducibilidad, UUID deterministas, tipos, contrato por caso, duplicados exactos, límites temporales, formato de timestamp, estrategias de partition key, configuración inválida, endpoint, proyectos protegidos, entorno heredado, contenedor, modo `generate` sin red y guardas de `publish` antes de la red). Regresión del contrato: `tests/test_producer_flink.py` 10/10.
- Sin publicación: `generate` no crea clientes AWS ni consulta Docker; `publish` sin `--confirm-publish` termina con código 1. En gen3, el operador fuente de Flink registra 0 registros leídos y emitidos; job RUNNING, 15 checkpoints completados, 0 fallidos, 0 excepciones.
- Limitaciones: la publicación no se ejercitó; el reparto por shard es una estimación; los casos temporales usan parámetros provisorios (ventana 60 s, watermark 10 s); los inválidos solo deben publicarse cuando 1.6 implemente su tratamiento.

### Bloque 1.6 — procesamiento Flink (08/12/2026, compilado, sin commit)

- Diagnóstico confirmado: `LakehouseJob.java` usaba `WatermarkStrategy.noWatermarks()` en `fromSource` y asignaba timestamps y watermarks después del parseo, con un único generador para los dos shards. Conector `flink-connector-aws-kinesis-streams` 5.1.0-1.20 (`KinesisStreamsSource`); su lector extiende `SingleThreadMultiplexSourceReaderBase`, que crea una salida de watermark por split (verificado en el bytecode de `flink-dist` 1.20.5). La estrategia pasó a `fromSource`.
- Archivos nuevos: `JobSettings.java`, `ParsedEvent.java`, `EventContract.java`, `EventTime.java`, `EventRouting.java`, `Quarantine.java`; pruebas `EventContractTest.java` (7) y `EventTimeAndRoutingTest.java` (10), fixture `producer-batch.jsonl` (46 registros del productor consolidado, 7 inválidos). Modificados: `LakehouseJob.java`, `pom.xml` (dependencias de prueba), `docker-compose.yml` (variables opcionales vacías) y `.env.example` (claves comentadas).
- Topología: fuente Kinesis con watermarks por shard → `validate-contract` (inválidos a salida lateral) → `keyBy(transaction_id)` `deduplicate-classify` (duplicados descartados, tardíos a salida lateral) → `keyBy(eventType)` ventana tumbling `transaction-metrics` (+ `sideOutputLateData`) → `transaction_metrics`; `late-events-rows` → `late_events`; `invalid-events-rows` → `invalid_events`. UIDs existentes conservados (`kinesis-source`, `transaction-metrics`).
- Configuración por defecto: ventana 60 s, desorden 10 s, idleness 30 s, allowed lateness 0, TTL 24 h, checkpoints 60 s, UTC, paralelismo 1, backend HashMap (sin cambios en `FLINK_PROPERTIES`).
- Desviación respecto del pedido: dos tablas con el mismo esquema (`late_events` e `invalid_events`) y columna `kind`, en lugar de una tabla única, para preservar el nombre exigido por el ítem [R] de late_events.
- Pruebas: `mvn test` 17/17 (0 fallos, 0 errores). `mvn package`: `lakehouse-local.jar` 162403411 bytes, SHA256 `c07545fa083e98714b1509b730c6a8fba6219f6a8a8faffb0d9dfad3d50335a0`; sin clases de prueba dentro. JAR anterior (162383354 bytes, SHA256 `f5b37b09…aebe5b`) respaldado fuera del repositorio en `%LOCALAPPDATA%\DataEngineering\artifacts\flink-jar-backups\lakehouse-local-f5b37b09\`.
- Compatibilidad: el JAR nuevo no puede restaurar los checkpoints del job vigente (cambió el tipo de salida de la fuente y el estado de la ventana), y no es necesario: el stream de gen3 está vacío. El reemplazo del job requiere autorización.
- Estado al cierre: job `362d87f83680ff11fb4b86498d57243d` RUNNING con el JAR anterior (34 checkpoints completados, 0 fallidos); los 2 shards de gen3 tienen 0 registros; no se publicaron eventos ni se tocaron el consumidor, Terraform ni el productor. Ningún ítem pasó a `[x]`: sin ejecución en gen3.

### Bloque 1.6.R — reemplazo del job en gen3 (08/12/2026, detenido por fallo)

- Controles previos superados:
  - Laboratorio gen3 sano, con un contenedor por servicio.
  - Un único job, RUNNING.
  - 0 registros en los 2 shards.
  - Sin intenciones pendientes.
  - SHA256 del JAR nuevo correcto y respaldo del anterior presente.
  - Retención al cancelar activa (`delete_on_cancellation=false`).
  - Variables temporales ausentes en ambos contenedores, por lo que rigen los valores por defecto acordados; contenedores en UTC.
  - Catálogo con solo `transaction_metrics` (metadata `00004`).
  - Plan previo: 13 controles superados; bloqueaba solo por el job activo.
- Job `362d87f83680ff11fb4b86498d57243d` cancelado por REST. Quedó `CANCELED`, con 42 checkpoints completados y 0 fallidos; `chk-42` y su `_metadata` siguen en el volumen. Plan posterior: 14/14.
- Submit (sin `-Build`, sin restauración):
  - Intención `6149e39f…` registrada y copia temporal verificada.
  - `flink run` terminó con código 1 en `translateToJobGraph`, sin crear ningún job.
  - Causa: `Hash collision on user-specified ID "transaction-metrics"`. `IcebergSink.Builder.append()` usa `uidSuffix` como UID del sink (si queda vacío, el nombre de la tabla), y coincide con el UID de la ventana.
  - El script registró `SUBMIT_AMBIGUOUS`, conservó la copia temporal y no reenvió.
- Efectos laterales: se crearon `late_events` e `invalid_events`, vacías (metadata `00000`); `transaction_metrics` sigue igual. No se eliminó nada.
- Evidencia fuera del repositorio: `capstone-runs\data-engineering-capstone-gen3\evidence-1.6\` (REST antes y después de cancelar, extracto del log del cliente).
- Estado tras el primer intento: gen3 activo sin jobs. Un nuevo submit quedaba bloqueado hasta registrar la resolución manual del `SUBMIT_AMBIGUOUS`.
- Corrección autorizada:
  - UID de los sinks Iceberg: `transaction-metrics-sink`, `late-events-sink` e `invalid-events-sink`; los demás UID no cambiaron.
  - Sin prueba del grafo completo, porque exigiría un catálogo real o una refactorización. Unicidad revisada: 9 UID distintos.
  - `mvn test` 17/17 y `mvn package`: JAR de 162403421 bytes, SHA256 `e7d8a9f8b9674f88f5bd5951e2fbc8904022c1528d8c5602ae3e7b8f0eae1ff3`. El JAR `c07545fa…` quedó respaldado en `flink-jar-backups\lakehouse-local-c07545fa\`.
- Resolución manual del intento fallido, verificada antes de registrarla:
  - En el log, la colisión de UID.
  - Ningún job creado y ningún proceso de submit en curso.
  - Shards con 0 registros.
  - `late_events` e `invalid_events` con 0 snapshots; `transaction_metrics` con 0 registros.
  - `chk-42` presente.
  - El archivo `resolution-submit-…42b9b389….json` separa la autorización de Gabriela de las verificaciones de Claude Code.
  - La copia temporal se retiró tras verificar su ruta exacta, su SHA256 y que ningún proceso la usaba.
- Submit corregido:
  - Plan con 14 controles superados; Submit sin `-Build` y sin restauración.
  - JobID `31c63d44fb53b281abcb58d84fdcce68`, RUNNING y único activo.
  - 10 vértices, con los 3 sinks esperados.
  - Configuración efectiva: ventana 60 s, watermark 10 s, idleness 30 s, lateness 0, TTL 24 h, checkpoints cada 60 s; `exactly_once`, HashMap, retención al cancelar.
  - chk-1 COMPLETED en 31 ms (10527 bytes); luego 2 completados, 0 fallidos y 0 restaurados.
  - Métricas `validEvents`, `invalidEvents`, `duplicateEventsDiscarded` y `lateEvents` disponibles, todas en 0.
- **Fallo nuevo durante el arranque (bloque detenido; sin segunda invocación ni commit):**
  - El pre-commit aggregator de `late-events-sink` falló con `No suitable driver found for jdbc:postgresql://postgres:5432/lakehouse`.
  - La falla de región escaló a reinicio global, porque la fuente Kinesis no admite recuperación parcial (`Partial recovery is not supported`).
  - Flink reinició el job solo: los vértices van por el intento 2.
  - Causa: el driver PostgreSQL está dentro del JAR de la aplicación y `/opt/flink/lib` no tiene drivers. Este es el segundo job en la misma JVM del TaskManager, y `DriverManager` conserva el driver registrado con el classloader del job anterior. El arranque depende del orden de inicialización.
  - Riesgo: la estrategia `fixed-delay` (3 intentos) no repone intentos, así que quedaría 1 reinicio disponible para este job.
- Evidencia: `evidence-1.6\post-submit-*.json`.
- Estado: gen3 con el job nuevo RUNNING; stream vacío, verificado antes del submit; sin eventos publicados.

### Bloque 1.6.D — imagen Flink con driver JDBC y regresión del classloader (08/12/2026)

- **Imagen:** `docker/flink/Dockerfile` (el contexto contiene solo ese archivo).
  - Base `flink:1.20.5-scala_2.12-java11`, fijada por digest `sha256:1cfcfb1a…7695`.
  - `ADD --checksum` del driver `postgresql-42.7.8.jar` desde Maven Central, con SHA256 `2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7`. Ese valor coincide con la copia del repositorio Maven local; el SHA1 coincide con el publicado en Central.
  - `--chmod=0644`, una sola copia en `/opt/flink/lib`. Usuario, entrypoint, comando y directorio de trabajo sin cambios.
  - Tag `data-engineering-capstone-flink:1.20.5-pg42.7.8`, compartido por el JobManager y el TaskManager.
- **pom.xml:** PostgreSQL con scope `provided`. JAR de 161269237 bytes, SHA256 `7954eb5f588e380a16b2af6bf9250861a99c1990e7adf0a5ddf136c6effc45cc`; 0 entradas `org/postgresql`, 0 registros de `java.sql.Driver` y 0 clases de prueba. `mvn test` 17/17.
- **Compose:**
  - Estrategia de reinicio `exponential-delay`, definida solo en el JobManager; se quitó el bloque fixed-delay duplicado del TaskManager. El job no fija una estrategia por código.
  - Variables `FLINK_*` opcionales cargadas, vacías, por lo que rigen los valores por defecto acordados.
  - `docker compose config` válido.
- **Submit:** solo cambió la constante de la imagen esperada. El parser de PowerShell 5.1 no reporta errores y ninguna prueba de `tests/submit/` alcanza ese control.
- **Reemplazo en gen3:**
  - Stream vacío y sin intenciones pendientes.
  - Job `31c63d44…` cancelado, con `chk-15` retenido.
  - `docker compose up -d --no-deps --no-build --pull never --force-recreate jobmanager taskmanager`: el JobManager pasó de `93c8e6f9` a `f52ad5d3` y el TaskManager de `c2422d1e` a `223f505c`. LocalStack, PostgreSQL y checkpoint-init no cambiaron.
  - Checkpoints `362d87f8…/chk-42` y `31c63d44…/chk-15` presentes.
  - Driver legible por `flink` en ambos contenedores; UTC.
- **Job 1** (`d5531b390e7dcf119acab930760b2efc`, primer job en la JVM nueva):
  - Plan 14/14 y RUNNING, con 10 vértices y 3 sinks.
  - chk-1 COMPLETED en 139 ms; 0 excepciones; intento 0 en las 10 subtareas.
  - 0 errores JDBC en el log del TaskManager.
- **Regresión del classloader, job 2** (`5c476467cc247c9f67f391d8c8654b26`):
  - Condiciones de la regresión:
    - 0 eventos procesados por el job 1.
    - Job 1 cancelado, con `chk-1` retenido.
    - Mismo JAR, sin restaurar.
    - Mismos contenedores.
    - Misma JVM: ResourceID `172.25.0.5:46829-975c50` y el mismo instante de arranque del proceso; 20 tareas recibidas.
  - Resultado: RUNNING y chk-1 COMPLETED en 41 ms; 0 excepciones; intento 0; 0 `No suitable driver` y 0 `SQLException`.
- **Idempotencia:** `ALREADY_ACTIVE_VERIFIED`, `SIN REENVIO`, mismo JobID.
- **Evidencia:** `evidence-1.6\` (`pre-recreate-*`, `job1-fixed-*`, `job2-regression-*`).
- **Alcance:** valida el arranque, el classloading y el checkpointing en reposo. El procesamiento con eventos, la deduplicación, los tardíos y la consistencia siguen pendientes.

### Bloque 1.5.C — consumidor continuo, contrato común, refresco y cierre de ventanas (08/12/2026; consolidado en commit el 09/12/2026)

- **Contrato común:**
  - `common/event_contract.py`, equivalente a `EventContract.java`.
  - Fixture `tests/fixtures/contract_cases.jsonl`: 31 casos, 8 válidos y los 7 tipos inválidos del productor, con resultado esperado explícito. La leen JUnit (`testResources`) y Python.
  - `mvn test` 17/17. Se retiró `flink-app/src/test/resources/producer-batch.jsonl`, reemplazado por la fixture.
- **Productor (`--close-window`):**
  - Eventos de avance en ambos shards, con `event_time ≥ fin de la última ventana objetivo + watermark + margen`, identificados por UUID.
  - Fases `main`, `advance` y `late_invalid`, publicables por separado con `--phase` y `--expect-fingerprint`; la huella SHA256 es reproducible.
  - El avance cuenta como publicado y llega a Bronze, pero queda fuera de `target_windows`.
  - Pruebas: 28/28.
- **Consumidor continuo:** `ingest-consumer/consumer_kinesis_postgres.py`, con los nombres públicos de la PE06 conservados.
  - Una transacción por GetRecords: válidos + rechazados + checkpoint.
  - Rollback o commit incierto: se resincroniza desde el checkpoint persistido.
  - `ON CONFLICT` por secuencia y `transaction_id`.
  - Reintentos acotados con backoff y jitter. Salidas con código 75 (transitorios agotados) y 78 (error permanente).
  - Límite de cupo tratado por shard.
  - Instancia única; cierre ordenado con SIGTERM o Ctrl+C.
  - Logs JSON sin payloads.
- **Refresco:** `scripts/refresh_materialized_view.py`, con `mv_refresh_app`.
  - REFRESH CONCURRENTLY y registro OK en la misma transacción; FAILED aparte.
  - Candado consultivo contra refrescos simultáneos.
  - Intervalo de 30 s por defecto.
  - Se comprobó en PostgreSQL 16 que el REFRESH CONCURRENTLY funciona dentro de una transacción y que la columna identidad no requiere permisos sobre la secuencia.
- **Migración `sql/migrations/001_capstone_pipeline.sql`** (SHA256 `e4b1637ac5aa13b02201454c93be6a30ceb5aeaf3767856370599918123fdd43`):
  - Precondiciones: vista, índice único válido, propietario y roles.
  - `mv_refresh_log` con restricciones; INSERT para `mv_refresh_owner` y SELECT para `analytics_reader`; comentarios F06-02.
  - Montada como `02_capstone_pipeline.sql` en el init.
  - En gen3 se aplicó solo la migración, tras verificar el proyecto y la ausencia de la tabla, y se reaplicó para comprobar la idempotencia. 0 filas de ingesta antes y después.
- **Compose, perfil `pipeline`:** servicios `ingest-consumer` y `mv-refresh`.
  - Imagen `data-engineering-capstone-pipeline:py3.13.7-r1`, con base `python:3.13.7-slim@sha256:5f55cdf0…ef689`, contexto por lista blanca (`docker/pipeline/Dockerfile.dockerignore`) y uid 10001.
  - Contenedores con raíz de solo lectura, tmpfs en `/tmp`, `cap_drop: ALL` y `no-new-privileges`; sin puertos.
  - Healthcheck por latido; `stop_grace_period` de 30 s; `restart: on-failure:5`.
  - Endpoints internos `localstack:4566` y `postgres:5432`.
  - `docker compose config` válido; sin el perfil, los servicios no aparecen.
  - Imagen inspeccionada: solo los 3 archivos de la lista blanca, sin `.env`, `.venv`, estados ni JAR. Las guardas rechazan un endpoint AWS real y un usuario administrador (salida 78).
- **Pruebas:** `tests/test_ingest_consumer.py`, 22 unitarias y 9 de integración.
  - Las de integración corrieron en un PostgreSQL 16 efímero: contenedor `--rm` sobre tmpfs, en un puerto de loopback aleatorio, fuera de Compose, inicializado con los scripts de init y la migración (ruta de instalación nueva), contraseñas aleatorias solo de prueba y un `stream_name` único por prueba, sin borrar nada.
  - Cubren lote atómico, rollback, relectura idempotente, checkpoint monótono, payload no canónico con la vista refrescable, bucle contra la base, candado de instancia, refresco OK/FAILED/omitido y matriz de privilegios.
  - Corridas: versión anterior con base efímera, 73 aprobadas (incluidas las 9 de integración). Versión final (agrega solo el manejo del límite de cupo en la lectura de Kinesis), 65 aprobadas, 9 omitidas (integración sin base efímera) y 0 fallidas. Las 9 de integración no se ejecutaron sobre la versión final. No se repitieron las pruebas de submit.
- **Activación en gen3:**
  - Verificaciones previas: LocalStack y PostgreSQL saludables; job `5c476467…` RUNNING con 35 checkpoints completados, 0 fallidos y 0 excepciones; ambos shards con 0 registros; cuenta STS `000000000000`.
  - `--dry-run` y luego `up -d --no-deps --no-build --pull never` de los dos servicios: proyecto `data-engineering-capstone-gen3`, red del proyecto, 0 reinicios. LocalStack, PostgreSQL y Flink no se recrearon.
  - El consumidor creó iteradores TRIM_HORIZON en ambos shards y sondea.
  - Se observó el límite de cupo compartido (25 en 77 s). Se corrigió con backoff por shard; tras recrear solo los dos servicios: 41 limitaciones en 92 s, 0 errores, 0 reintentos. El límite es real en Kinesis: los consumidores estándar comparten por shard 5 GetRecords/s y 2 MB/s. Las cifras del emulador no se extrapolan a AWS. Insumo del DAAT; Enhanced Fan-Out no se implementa en esta etapa.
  - El refresco registró 9 OK con `mv_refresh_app` (0 filas).
  - `docker compose stop` produjo SIGTERM, estadísticas finales y salida 0 en ambos servicios.
  - Flink al cierre: RUNNING, 39 checkpoints completados, 0 fallidos y 0 excepciones.
- **Estado:**
  - No se publicaron eventos; `kinesis_events`, `kinesis_rejected_events` y `kinesis_checkpoints` en 0.
  - Sin cambios en Terraform ni en el job Flink. Ningún ítem pasó a `[x]`: falta la validación con eventos.
  - Riesgo: los cambios en `flink-app/src/test` y `pom.xml` hacen que el control de frescura del script de submit exija `mvn package` antes del próximo Plan o Submit; el código principal del job no cambió.

### Primer lote integrado — preparación y ejecución en gen4 (09/12/2026)

- **Consolidación de 1.5.C:** commit `4dbfe37` publicado en `origin/feature/capstone-realtime` (push normal: 1 commit saliente, sin divergencia, sin secretos, estados, binarios ni `AGENTS.md`; `main` sin cambios; 3 stashes conservados). Pruebas Python sobre el código final: 65 aprobadas, 9 omitidas (integración sin base efímera) y 0 fallidas.
- **Manifiesto `lote-01`** (fuera del repositorio: `%LOCALAPPDATA%\DataEngineering\capstone-runs\batches\lote-01\`, con `manifest.jsonl`, `summary.json` y `expected.txt`):
  - Semilla 2026; base `2026-12-09T12:00:30Z`; huella `276f47d0c1fc9db15512d960da4af4e159b2991998e7e52a72819fad166542df`.
  - 60 registros: `main` 48, `advance` 2 (uno por mitad de hash) y `late_invalid` 10.
- **Esperados, calculados de forma independiente** a partir del manifiesto, sin funciones del productor:
  - PostgreSQL: 49 filas (47 de negocio + 2 de avance) y 7 rechazados.
  - Flink: 44 transacciones en las ventanas 12:00 y 12:01; `late_events` 3, todas en la ventana 11:59; `invalid_events` 7; 4 duplicados exactos descartados.
  - Avance en la ventana 12:02, abierta y excluida.
  - Universo de conciliación: ventanas 11:59, 12:00 y 12:01 por tipo. Se cumple `PostgreSQL = Iceberg + late_events` en conteos e importes en los 5 grupos; la ventana 11:59 existe solo en PostgreSQL y en `late_events`.
  - Watermark mínimo tras el avance: `12:02:04.999`.
- **Bloqueo inicial:** Docker Desktop estaba cerrado al retomar, con todos los contenedores de gen3 detenidos. Con `PERSISTENCE=0` existe riesgo de pérdida del stream, S3 (Bronze e Iceberg) y Firehose de gen3, y el job Flink no se conserva sin HA; esto es un riesgo, no una pérdida comprobada. Si los recursos faltaran, el catálogo JDBC de gen3 conservaría referencias a metadatos Iceberg inexistentes. No se publicó ningún evento en gen3.
- **Estado observado de gen3 (solo lectura, sin intervenir):**
  - LocalStack, PostgreSQL, JobManager y TaskManager salieron con código 255 (cierre abrupto de Docker); `checkpoint-init`, con 0.
  - Por su política de reinicio, `ingest-consumer` salió con 75 y `mv-refresh` quedó en ejecución pero no saludable.
  - El volumen de LocalStack de gen3 contiene solo `cache`, `lib`, `logs` y `tmp` (76 KB), sin directorio `state`. Es evidencia indirecta de que no hay instantánea persistida; la pérdida no se verificó porque LocalStack de gen3 no se inició.
  - Estados, volúmenes y checkpoints de gen3, L4568 y L4569 conservados; `urban-data-control-plane` arrancó solo por su política de reinicio y no se tocó.
- **Reconstrucción gen4** (`data-engineering-capstone-gen4`; LocalStack 4571, PostgreSQL 5436, Flink UI 8084), con los scripts existentes de sesión, bootstrap y despliegue:
  - Volúmenes nuevos `gen4_localstack_data`, `gen4_postgres_data` y `gen4_flink_checkpoints`.
  - Directorio de ejecución nuevo `capstone-runs\data-engineering-capstone-gen4\`; backend nuevo; catálogo JDBC nuevo; cuenta STS `000000000000`.
  - Bootstrap: plan auditado de 4 creaciones (SHA256 `A9ED9DC5…3DEA`), aplicado 4/4; versionado, AES256 y bloqueo público.
  - Infraestructura modular: plan auditado de 25 creaciones, 0 modificaciones y 0 eliminaciones (SHA256 `2934B117…40AA`), aplicado 25/25; estado remoto respaldado (SHA256 `8DBA84A4…9866`); idempotencia con 0 cambios; override auditado y retirado; backend original intacto. Ejecución `modular-automation-45d277e4c31b495aab085ac0814f2aa6`.
  - PostgreSQL 16.16 inicializado con los scripts 01, 02 (migración 001) y 99, sin errores; 8 roles; `mv_refresh_log` presente.
- **Compilación y submit:**
  - `mvn package`: 17/17 pruebas. JAR SHA256 `7E4F04F6…FDC1E` (161269417 bytes), sin clases `org/postgresql` ni de prueba; el JAR anterior `7954eb5f…45cc` quedó respaldado.
  - Imagen Flink propia reutilizada. Submit en modo Plan con 14/14 controles; Submit sin restaurar checkpoints.
  - JobID `74c5d561745bd1f795095df9a04e1e00`, RUNNING, único job.
  - No se repitieron la regresión del classloader ni las pruebas del script de submit.
- **Línea de base antes de publicar:** 1 checkpoint completado, 0 excepciones, 0 errores JDBC, 3 tablas Iceberg; PostgreSQL 0/0/0; consumidor sondeando 2 shards; refresco OK; stream con 0/0 registros; Bronze con 0 objetos. El manifiesto regenerado es idéntico y la huella coincide completa: el cambio de laboratorio no altera los eventos.
- **Publicación por fases** (resultados en `publish-gen4-main.jsonl`, `publish-gen4-advance.jsonl` y `publish-gen4-late_invalid.jsonl`, junto al manifiesto):
  - `main`: 48/48 aceptados (shard 0: 25, shard 1: 23), 0 errores.
    - Consumidor: 44 insertados, 4 duplicados.
    - Flink: 48 → deduplicación → 44 (`duplicateEventsDiscarded` = 4).
    - Watermark `12:00:57.999`: ventanas todavía abiertas, como se esperaba.
  - `advance`: 2/2, uno por shard. El watermark efectivo llegó exactamente a `2026-12-09T12:02:04.999Z` (~30 s).
    - Tras el checkpoint siguiente, `transaction_metrics` mostró las 4 filas de 12:00 y 12:01 con conteos e importes esperados.
  - `late_invalid`: 10/10 (shard 0: 3 inválidos; shard 1: 4 inválidos y 3 tardíos), 0 errores. Publicada solo después de comprobar el cierre de las ventanas.
  - No hubo reenvíos.
- **Validación (esperado = obtenido en todos los controles):**

  | Control | Esperado | Obtenido |
  |---|---|---|
  | Bronze | 60 registros | 6 objetos bajo `bronze/ingesta/2026/12/09/13/`; 10664 bytes = suma de los 60 payloads del manifiesto. Comprobación de contenido: cada objeto se segmentó de forma unívoca en payloads del manifiesto (sin prefijos ambiguos ni bytes sin reconocer; 25, 23, 1, 1, 3 y 7 registros); el multiconjunto obtenido es idéntico al del manifiesto (56 payloads distintos, 4 con multiplicidad 2 = los 4 duplicados exactos) |
  | PostgreSQL `kinesis_events` | 49 | 49 (49 `transaction_id` distintos) |
  | PostgreSQL rechazados | 7 | 7, un motivo cada uno (shard 0: 3, shard 1: 4) |
  | Checkpoints del consumidor | 2 shards | 2, con secuencias finales de cada shard; 0 errores, 0 reintentos, 0 reinicios |
  | Refresco de la vista | posterior a las nuevas filas, 49 filas | OK con `row_count` 49, `max_arrival` 13:47:53 y fin 13:48:22 |
  | Flink agregadas | 44 | 44 (importe 123065.00) |
  | `late_events` | 3, ventana 11:59, 8350.45 | 3 PURCHASE, `window_closed`, 8350.45 |
  | `invalid_events` | 7 | 7, motivos coincidentes con PostgreSQL |
  | Duplicados descartados | 4 | 4 en Flink (53 → 49) y 4 en el consumidor |
  | Job Flink | RUNNING, checkpoints OK | RUNNING; 14 checkpoints completados, 0 fallidos, 0 excepciones, 0 errores JDBC |

- **Conciliación de ventanas cerradas** (PostgreSQL = Iceberg + `late_events`, conteo/importe):

  | Ventana | Tipo | PostgreSQL | Iceberg | `late_events` |
  |---|---|---|---|---|
  | 11:59 | PURCHASE | 3 / 8350.45 | sin grupo | 3 / 8350.45 |
  | 12:00 | PURCHASE | 29 / 79211.29 | 29 / 79211.29 | 0 |
  | 12:00 | REFUND | 4 / 11587.00 | 4 / 11587.00 | 0 |
  | 12:01 | PURCHASE | 7 / 19980.68 | 7 / 19980.68 | 0 |
  | 12:01 | REFUND | 4 / 12286.03 | 4 / 12286.03 | 0 |

  La ventana 12:02 (2 PURCHASE de avance, 3116.16 en PostgreSQL) queda excluida por estar abierta. Iceberg guarda `total_amount` como `double`: la suma de 12:00 PURCHASE se lee 79211.29000000001; la comparación usa redondeo a centavos.
- **Latencia observada en el emulador:** diferencia `arrival_timestamp − approximate_arrival_timestamp` con media de 4.3 s y máximo de 8.1 s. Incluye el intervalo de sondeo, la espera por limitación (backoff ante el cupo compartido de GetRecords, con 442 y 417 limitaciones acumuladas por shard) y la confirmación transaccional; no se midió la contribución de cada parte, por lo que no se atribuye toda la latencia al backoff. No se extrapola a AWS.
- **Alcance:** primera ejecución integrada válida, con lecturas de Iceberg por DuckDB (script temporal fuera del repositorio). No es todavía la corrida definitiva de evidencias: faltan la recuperación de Flink desde checkpoint, el replay del consumidor, la consulta de conciliación versionada en DuckDB y la auditoría desde un clon limpio (1.7). No se cambió ningún ítem a `[x]` en este bloque.

### Conciliación híbrida reproducible (09/12/2026)

- **Consolidación previa:** commit local `492fca1` (`docs(capstone): record first end-to-end integration results`). Bronze verificado por contenido antes del commit: cada objeto se segmentó de forma unívoca en payloads del manifiesto y el multiconjunto resultó idéntico (60 registros, 56 distintos, 4 con multiplicidad 2).
- **Implementación:**
  - `app/reconcile_batch.py`: herramienta parametrizada, sin puertos fijos. Valida que los endpoints sean loopback, usa credenciales S3 ficticias explícitas (`test/test`) con alcance `s3://lakehouse/` y toma la metadata Iceberg vigente del catálogo JDBC con un patrón de ruta estricto.
  - PostgreSQL se lee con `duckdb_app`, ATTACH `READ_ONLY` y sesión `default_transaction_read_only`. La contraseña sale solo de `DUCKDB_DB_PASSWORD` y se oculta en los errores.
  - Extensiones solo con `LOAD`, sin descargas; resultados con `fetchall`, sin numpy ni pandas.
  - Esperados derivados del manifiesto y contrastados con `expected.txt`. Los eventos de avance se excluyen por `transaction_id`, verificando que estén en PostgreSQL y fuera del universo.
  - Control de lectura estable: `total-records` de Iceberg y filas y `max(arrival_timestamp)` de la vista, antes y después.
  - Evidencia en un JSON nuevo, sin sobrescribir. Salidas: 0 OK, 1 MISMATCH, 2 error o lectura inestable.
  - `sql/validation/reconcile_batch.sql`: consulta comentada (ventanas UTC alineadas al epoch como en Flink, regla `PostgreSQL = Iceberg + late_events`, importes `DOUBLE` redondeados a centavos y llevados a `DECIMAL(18,2)` antes de operar, presencia antes de COALESCE).
  - `tests/test_reconcile_batch.py`: 19 pruebas sin red (DuckDB en memoria con tablas temporales).
- **Permisos (`duckdb_app` hereda de `duckdb_reader`):** no falta ningún GRANT. 13/13 pruebas en gen4:
  - Positivas: SELECT de `analytics.mv_transactions` y `public.iceberg_tables`.
  - Negativas en PostgreSQL directo: SELECT de `kinesis_events`, `kinesis_rejected_events`, `kinesis_checkpoints` y `mv_refresh_log`; INSERT y UPDATE de `iceberg_tables`; REFRESH; CREATE en `public`.
  - Negativas en DuckDB: INSERT sobre la base adjunta READ_ONLY y `postgres_execute` en una transacción de solo lectura.
  - Las escrituras de prueba eran `... WHERE false` dentro de transacciones revertidas.
  - GRANT opcional, no aplicado: `GRANT SELECT ON analytics.mv_refresh_log TO duckdb_reader;`, para que la herramienta pueda informar la frescura de la vista. Hoy la verifica el operador.
- **Ejecución real en gen4** (DuckDB 2.0.1; `httpfs` f71cfdb4bf, `iceberg` f979b5b28a, `postgres_scanner` 8b9d0bbe8d; universo `[2026-12-09T11:59:00Z, 2026-12-09T12:02:00Z)`):
  - Leídos: `transaction_metrics` snapshot `7086784629911831925` (4 registros); `late_events` snapshot `1875030776468605517` (3); vista con 49 filas.
  - `expected.txt` coincide con el manifiesto. Los 2 eventos de avance están en PostgreSQL, en la ventana 12:02, fuera del universo.
  - 5 grupos OK: PostgreSQL 47 / 131415.45 = Iceberg 44 / 123065.00 + tardíos 3 / 8350.45; diferencia 0 / 0.00; lectura estable; salida 0.
  - Demostración sobre datos reales: universo hasta 12:03 sin manifiesto → 12:02 PURCHASE MISMATCH 2 / 3116.16, salida 1.
  - Sin publicaciones durante la lectura: contadores del consumidor (29 + 31 leídos), checkpoints por shard, entradas de Deduplicate (53) y registros de publicación sin cambios. El conteo directo del stream con GetRecords fue rechazado por el cupo compartido del shard.
  - Evidencias fuera del repositorio, en `capstone-runs\data-engineering-capstone-gen4\evidence-reconcile\` (salida de texto, JSON y pruebas de privilegios).
- **Pruebas:** batería Python completa con 93 pruebas: 84 aprobadas, 9 omitidas (integración sin base efímera) y 0 fallidas.
- **Insumos para el DAAT registrados en este bloque:**
  - Cupo compartido de GetRecords: real en Kinesis (5 llamadas/s y 2 MB/s por shard entre consumidores estándar). En gen4 lo comparten Flink, Firehose, el consumidor y cualquier lectura de diagnóstico; incluso el conteo de verificación fue rechazado. Enhanced Fan-Out daría 2 MB/s dedicados por consumidor con costo adicional; no se implementa.
  - Tiempos: evento (`timestamp`, gobierna ventanas y watermarks), llegada a Kinesis (`ApproximateArrivalTimestamp`), inserción analítica (`arrival_timestamp`) y procesamiento en Flink (`processed_at` en las cuarentenas). La latencia medida en PostgreSQL (media 4.3 s, máximo 8.1 s) no se descompuso por causa.
  - Deduplicación por `transaction_id` con TTL de 24 h en tiempo de procesamiento: descarta 4 duplicados exactos; no equivale a exactly-once ante un replay sin estado.
  - Tardíos e inválidos: persistidos en Iceberg (`late_events`, `invalid_events`) y en PostgreSQL (`kinesis_rejected_events`); los tardíos sí entran en PostgreSQL, por eso se suman al lado Iceberg al conciliar.
  - Importes: `double` en Iceberg; se recomienda `DECIMAL(18,2)` para una evolución productiva.
  - Laboratorio: LocalStack con `PERSISTENCE=0` y Flink sin HA; un cierre de Docker obliga a reconstruir una generación nueva.
  - Iceberg genera un snapshot `append` vacío cada ~10 checkpoints sin datos, porque el sink de Flink avanza el checkpoint confirmado. Se observaron 4 snapshots para 1 commit con datos; en producción hace falta mantenimiento (expiración de snapshots).

### Recuperación, idempotencia, frescura y promedios (09/12/2026, gen4)

- **Línea base:** HEAD `5c4f4f8`; job `74c5d561…` RUNNING con 58 checkpoints y 0 fallidos; PostgreSQL 49/7/2; conciliación de `lote-01` OK.
- **Migración 002** (`sql/migrations/002_duckdb_refresh_freshness.sql`, SHA256 `f83c914e…5daf`): `GRANT SELECT ON analytics.mv_refresh_log TO duckdb_reader`.
  - Aplicada sola en gen4, dos veces (idempotente), y montada como `03_` en el init de Compose sin recrear PostgreSQL.
  - Permisos de `duckdb_app`: 16/16 pruebas (lectura de la bitácora permitida; INSERT, UPDATE y DELETE sobre ella denegados; el resto como antes).
- **Conciliación ampliada** (`app/reconcile_batch.py`, `sql/validation/reconcile_batch.sql`; 25 pruebas; batería Python 99: 90 aprobadas y 9 omitidas):
  - Frescura: último refresco OK frente a las filas y el máximo `arrival_timestamp` visibles y frente a las filas que exigen los manifiestos.
  - Promedios ponderados por grupo (PostgreSQL; Iceberg + tardíos; esperado) y coherencia del `average_amount` almacenado.
  - Varios manifiestos y varios `expected.txt` (esperado acumulado). Un evento de avance cuenta como válido si su ventana está dentro del universo y se excluye si queda fuera.
  - `lote-01` revalidado: 5 grupos OK con frescura y promedios.
- **`lote-02`** (fuera del repositorio, `capstone-runs\batches\lote-02\`): semilla 2027, base `12:03:15Z`, huella `2e7b0567…7771`.
  - 16 registros: 12 válidos, 1 duplicado, 1 fuera de orden y 2 de avance.
  - Manifiesto aparte con el duplicado exacto de `lote-01` (`e69bbfde…`, payload y clave originales).
  - Esperados acumulados independientes (`expected.txt`): 12:02 PURCHASE 2 / 3116.16 (avances de `lote-01` al cerrar su ventana, no una duplicación); 12:03 PURCHASE 9 / 19199.70; 12:03 REFUND 4 / 15547.19.
- **Recuperación automática de Flink:**
  - MAIN 14/14. Watermark efectivo `12:03:15.999`: el `idleness` de 30 s excluyó del mínimo al shard sin datos. Ventana 12:02 cerrada; 12:03 abierta.
  - `chk-65` y `chk-66` completados después de la ingesta.
  - `docker stop` del TaskManager: falla detectada en ~4 s; `docker start` del mismo contenedor.
  - Mismo JobID, RUNNING a los ~81 s, restaurado desde `chk-66` (`restored` 4 por reintentos sin slots), nuevos checkpoints, sin relectura de la fuente.
  - Watermark tras restaurar: `None` y luego `12:00:19.999`. No se restaura con el checkpoint; se regenera con los registros nuevos.
- **Deduplicación tras recuperar Flink:** duplicado de `lote-01` descartado. En Flink, `duplicateEventsDiscarded` 1 y `lateEvents` 0; en PostgreSQL, 1 fila por `transaction_id` y 3 duplicados en el consumidor del shard 1.
- **ADVANCE de `lote-02`:** watermark `12:04:04.999`; ventana 12:03 completa en Iceberg (estado conservado tras la falla). Conciliación acumulada `[11:59, 12:04)`: 8 grupos OK; 62 / 169278.50 = 59 / 160928.05 + 3 / 8350.45.
- **Recuperación manual de Flink:**
  - Cancelación REST del job `74c5d561…`; `chk-71` retenido con `_metadata` legible.
  - Submit en modo Plan con 15/15 controles; Submit con `-RestoreFromCheckpoint` (`no_claim`, sin `allowNonRestoredState`, mismo JAR `7e4f04f6…`).
  - Nuevo job `82d67a56007ef6a6290f56fea12f069c` restaurado desde `chk-71`, checkpoints nuevos, 0 excepciones, sin relectura; conciliación acumulada OK.
- **Consumidor:**
  - SIGKILL (137). La política `on-failure` no actúa ante una detención manual; se arrancó el mismo contenedor, que retomó desde los checkpoints persistidos (`AFTER_SEQUENCE_NUMBER`). No había trabajo pendiente: no se afirma que se interrumpiera una transacción; el rollback está cubierto por las pruebas de base efímera.
  - Replay: SIGTERM, sin otra instancia, respaldo de la fila del shard 1 (`capstone-runs\data-engineering-capstone-gen4\backups\`), 38 registros disponibles dentro de la retención de 24 h, DELETE de exactamente esa fila y arranque.
  - Resultado: 38 leídos en una transacción, 0 válidos y 0 rechazados nuevos, 34 duplicados, 4 rechazados ya existentes, checkpoint restablecido en la secuencia respaldada; conciliación final OK.
  - Observación: los 31 válidos releídos se cuentan como `duplicates` y no como `replayed` (métrica, no dato).
- **Estado final:** job `82d67a56…` RUNNING, servicios en ejecución (saludables los que tienen healthcheck), 64/7/2. Ningún checkpoint ni volumen eliminado; `chk-71` del job anterior conservado.
- **Insumos para el DAAT:**
  - Los watermarks no forman parte del estado restaurado. Después de una recuperación, hasta que vuelvan a avanzar, un evento de una ventana ya emitida no se clasifica como tardío y genera una fila adicional en Iceberg; la conciliación lo detecta (`metrics_rows` > 1) sin diferencia de conteo.
  - El `idleness` adelanta el watermark con el shard activo: es un trade-off entre latencia y tardíos.
  - El estado de deduplicación sí se restaura: un duplicado entre lotes dentro del TTL se descartó después de la falla.
  - Con un único TaskManager, el job queda en RESTARTING hasta que vuelve un TaskManager (el mismo contenedor u otro); en el laboratorio no hay HA del JobManager.
- **Capturas recomendadas** [EVIDENCIA RECOMENDADA — DAAT/Repositorio], distintas de las tres obligatorias de la corrida definitiva:
  - `05w_flink_restauracion_automatica_chk66.png`: historial de checkpoints del job `74c5d561…` con `Restored` 66.
  - `05x_flink_restauracion_manual_chk71.png`: job `82d67a56…` con el origen restaurado `chk-71`.
  - `05y_deduplicacion_post_recuperacion.png`: métricas `duplicateEventsDiscarded` y `lateEvents`.
  - `05z_replay_consumidor_shard1.png`: salida del replay.
  - `05za_conciliacion_acumulada_promedios_frescura.png`: archivo 16 de evidencias.

### Requisitos registrados para la integración (1.6/1.7)

- Enviar eventos válidos de avance temporal en ambos shards activos para cerrar las ventanas que se van a conciliar.
- Verificar el watermark del operador antes de enviar los casos intencionalmente tardíos.
- Excluir de las comparaciones la ventana final, que sigue abierta.
- Consumidor continuo (F06-04/F06-05): incluir el refresco periódico de `mv_transactions` con el rol de refresco correspondiente y demostrar un refresco posterior a la llegada de nuevos registros.
- Estado 1.5.C: avance temporal, fases y exclusión de la ventana de avance implementados en el productor; consumidor y refresco activos en gen3. La verificación del watermark y el refresco posterior a nuevas filas quedan para el primer lote.
- Estado 09/12: verificados en gen4 con `lote-01`: watermark `12:02:04.999` antes de `late_invalid`, ventana 12:02 excluida, refresco con 49 filas posterior a las nuevas filas (ver "Primer lote integrado").

### Inconsistencias registradas

1. Recuento de `Resource = "*"`: 5 actuales frente a los seis registrados en 1.4.
2. Tamaño del JAR: 1.3 registró 162382933 bytes; el build vigente pesa 162383354 bytes.
3. El `.env` local no contiene las seis claves `FLINK_*` de `.env.example`.
4. Las guardas de endpoint del consumidor y de `producer_local_test.py` exigen el puerto 4566; los laboratorios del Capstone usan 4568, 4569 y 4570. Resuelto para el consumidor en 1.5.C; `producer_local_test.py` se conserva como histórico.
5. `backend.local.hcl` versionado apunta a 4566; los despliegues del Capstone generan su propia configuración de backend.
6. La corrección del prefijo Firehose (18ab283) se aplicó en L4569, pero no en L4568.
