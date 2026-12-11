# DATA ENGINEERING - CAPSTONE REALTIME
# Submit controlado del job Flink Java (LakehouseJob) en un laboratorio local aislado.
#
# Plan (predeterminado): simulacion de SOLO LECTURA. No es un "terraform plan":
#   no ejecuta Terraform, Maven ni submits; no crea archivos, directorios,
#   registros ni copias temporales. Informa los controles superados y el
#   primer bloqueo encontrado.
# Submit: copia temporal del JAR al JobManager y "flink run" en modo detached,
#   con exclusion mutua por laboratorio y registro operativo fuera del repositorio.
#
# Nunca cancela jobs ni modifica o elimina checkpoints. No inicia ni detiene Docker.
# Requiere una sesion preparada con Initialize-CapstoneSession.ps1 para el mismo laboratorio.
#
# Limitacion: el mutex protege frente a ejecuciones concurrentes cooperativas de este
# script en el mismo host. No impide submits externos realizados directamente contra Flink.
#
# Registro de intencion: tras el mutex y todas las validaciones, y ANTES de copiar el JAR
# o ejecutar "flink run", Submit persiste "intent-<utc>-<intentId>.json" (escritura en
# ".partial" con CreateNew y FlushFileBuffers, renombrado sin sobrescritura y relectura).
# Si no puede persistirse y verificarse, aborta antes de cualquier operacion externa.
# Cada resultado final ("submit-*.json") referencia el intentId; la copia temporal usa el
# mismo identificador: /tmp/capstone-submit-<sha16>-<intentId>.jar.
# Una intencion sin resultado concluyente (interrupcion abrupta, cierre de ventana, kill,
# Ctrl+C, SUBMIT_AMBIGUOUS) bloquea Plan y Submit aunque Flink no muestre jobs. Tambien
# bloquean registros corruptos, incompletos (.partial) o inconsistentes.
# Limitacion: el flush reduce el riesgo ante cortes de energia o caidas del sistema, pero
# la durabilidad final depende del sistema de archivos, la cache del disco y el hardware.
# Submit ambiguo (timeout, codigo distinto de 0 o sin JobID): se registra SUBMIT_AMBIGUOUS,
# se conserva la copia temporal dentro del JobManager y no se reenvia.
# Procedimiento de resolucion (manual y explicito, sin cancelar jobs ni borrar artefactos
# de forma automatica; el script nunca crea resoluciones):
#   1. Inspeccionar /jobs/overview, los logs del JobManager y la copia temporal conservada
#      (el modo Plan lista las copias /tmp/capstone-submit-*.jar y su intencion).
#   2. Decidir el tratamiento y, si corresponde, retirar la copia temporal manualmente.
#   3. Crear en el directorio de registros "resolution-<archivo bloqueante>.json" (la
#      intencion o el registro ambiguo/corrupto) con los campos no vacios "decision",
#      "resolvedBy", "verified" (que se comprobo) y "utc" (fecha ISO 8601). Los registros
#      originales se conservan.
# La comprobacion por fecha del JAR no prueba por si sola la procedencia del artefacto.
[CmdletBinding()]
param(
    [ValidateSet('Plan','Submit')][string]$Mode = 'Plan',
    [ValidatePattern('^[a-z0-9][a-z0-9_-]*$')]
    [string]$ProjectName = 'data-engineering-capstone-realtime',
    [ValidateRange(1024,65535)][int]$LocalStackPort = 4566,
    [ValidateRange(1024,65535)][int]$PostgresHostPort = 5433,
    [ValidateRange(1024,65535)][int]$FlinkUiPort = 8081,
    # Compilacion opcional: solo con Submit y con autorizacion expresa.
    [switch]$Build,
    # Directorio de checkpoint retenido dentro del contenedor, por ejemplo:
    # /opt/flink/checkpoints/<jobId de 32 hex>/chk-<n>
    [string]$RestoreFromCheckpoint = '',
    [ValidateRange(30,900)][int]$TimeoutSeconds = 180
)
$ErrorActionPreference = 'Stop'

# ============================================================
# CONSTANTES DEL LABORATORIO Y DEL JOB
# ============================================================

$repo = Split-Path -Parent $PSScriptRoot
$python = Join-Path $repo '.venv\Scripts\python.exe'
$jarPath = Join-Path $repo 'flink-app\target\lakehouse-local.jar'
$pomPath = Join-Path $repo 'flink-app\pom.xml'
$srcDir = Join-Path $repo 'flink-app\src'
$jobSource = Join-Path $srcDir 'main\java\com\dataengineering\LakehouseJob.java'
$entryClass = 'com.dataengineering.LakehouseJob'
$entryClassFile = 'com/dataengineering/LakehouseJob.class'
$jobName = 'Capstone - Local Iceberg Lakehouse'
$flinkImage = 'data-engineering-capstone-flink:1.20.5-pg42.7.8'  # docker/flink/Dockerfile (oficial + driver JDBC)
$endpoint = "http://127.0.0.1:$LocalStackPort"
$internalEndpoint = 'http://localstack:4566'
$stateBucket = 'data-engineering-tfstate-local'
$stateKey = 'local/terraform.tfstate'
$checkpointRoot = '/opt/flink/checkpoints'
$checkpointPattern = '^/opt/flink/checkpoints/[0-9a-f]{32}/chk-[1-9][0-9]{0,9}$'
$mutexName = "Global\DataEngineeringCapstoneFlinkSubmit_$ProjectName"

# Proyectos historicos o de generaciones anteriores: se conservan y no se reutilizan.
$protectedProjects = @(
    'data-engineering-capstone',
    'data-engineering-capstone-clean',
    'data-engineering-pre05',
    'data-engineering-local',
    'data-engineering-capstone-final',
    'data-engineering-capstone-rebuild'
)
$terminalStates = @('FINISHED','CANCELED','FAILED')
$activeStates = @('INITIALIZING','CREATED','RUNNING','FAILING','CANCELLING',
    'RESTARTING','SUSPENDED','RECONCILING')
# Resultados del registro que acreditan procedencia de un job enviado por este script.
$provenanceResults = @('SUBMIT_RUNNING','SUBMIT_ACCEPTED_NOT_RUNNING')

# ============================================================
# FUNCIONES DE CONTROL
# ============================================================

$script:passed = New-Object System.Collections.Generic.List[string]

function Pass([string]$Name,[string]$Detail = '') {
    $script:passed.Add($Name)
    if ($Detail) { Write-Host "[OK] $Name | $Detail" } else { Write-Host "[OK] $Name" }
}

function Assert-Native([string]$Message,[int]$Code) {
    if ($Code -ne 0) { throw "$Message (codigo $Code)." }
}

function Assert-Session {
    if ($env:COMPOSE_PROJECT_NAME -cne $ProjectName) { throw 'Sesion de otro laboratorio: COMPOSE_PROJECT_NAME.' }
    if ($env:AWS_ACCESS_KEY_ID -cne 'test' -or $env:AWS_SECRET_ACCESS_KEY -cne 'test') {
        throw 'Credenciales de la sesion distintas de las ficticias.'
    }
    foreach ($name in @('AWS_ENDPOINT_URL','KINESIS_ENDPOINT_URL')) {
        if ([Environment]::GetEnvironmentVariable($name,'Process') -cne $endpoint) {
            throw "Endpoint de sesion incorrecto: $name"
        }
    }
    $ports = @{ LOCALSTACK_PORT = $LocalStackPort; POSTGRES_HOST_PORT = $PostgresHostPort; FLINK_UI_PORT = $FlinkUiPort }
    foreach ($name in $ports.Keys) {
        if ([Environment]::GetEnvironmentVariable($name,'Process') -cne [string]$ports[$name]) {
            throw "Puerto de sesion distinto del parametro: $name"
        }
    }
    if ($env:AWS_REGION -notmatch '^[a-z]{2}(-[a-z]+)+-[0-9]$' -or $env:AWS_DEFAULT_REGION -cne $env:AWS_REGION) {
        throw 'Region de sesion invalida.'
    }
    if ($env:AWS_EC2_METADATA_DISABLED -cne 'true' -or $env:AWS_USE_FIPS_ENDPOINT -cne 'false' -or
        $env:AWS_USE_DUALSTACK_ENDPOINT -cne 'false') {
        throw 'Protecciones AWS de la sesion incompletas.'
    }
    $forbidden = @('AWS_PROFILE','AWS_DEFAULT_PROFILE','AWS_SESSION_TOKEN','AWS_SECURITY_TOKEN',
        'AWS_ROLE_ARN','AWS_ROLE_SESSION_NAME','AWS_WEB_IDENTITY_TOKEN_FILE','DOCKER_HOST','DOCKER_CONTEXT')
    $inherited = @(Get-ChildItem Env: | Where-Object {
        $_.Value -and ($_.Name -in $forbidden -or $_.Name -match '^AWS_ENDPOINT_URL_')
    })
    if ($inherited.Count) {
        throw ('Configuracion heredada no autorizada: ' + (($inherited | ForEach-Object { $_.Name }) -join ', '))
    }
}

function Get-ArtifactInfo {
    if (-not (Test-Path -LiteralPath $jarPath -PathType Leaf)) { throw "JAR ausente: $jarPath" }
    $file = Get-Item -LiteralPath $jarPath
    if ($file.Length -lt 1MB) { throw 'JAR con tamano insuficiente.' }
    Add-Type -AssemblyName System.IO.Compression.FileSystem
    $zip = [System.IO.Compression.ZipFile]::OpenRead($jarPath)
    try {
        $entries = @($zip.Entries | Where-Object { $_.FullName -ceq $entryClassFile })
    }
    finally { $zip.Dispose() }
    if ($entries.Count -ne 1) { throw "Clase principal ausente en el JAR: $entryClassFile" }
    if (-not (Test-Path -LiteralPath $jobSource -PathType Leaf)) { throw 'Codigo fuente del job ausente.' }
    if (-not (Select-String -LiteralPath $jobSource -SimpleMatch -Pattern ('"' + $jobName + '"') -Quiet)) {
        throw 'El nombre esperado del job no figura en el codigo fuente.'
    }
    $sources = @(Get-ChildItem -LiteralPath $srcDir -Recurse -File) + @(Get-Item -LiteralPath $pomPath)
    $newest = $sources | Sort-Object LastWriteTimeUtc -Descending | Select-Object -First 1
    if ($newest.LastWriteTimeUtc -gt $file.LastWriteTimeUtc) {
        throw "JAR anterior a $($newest.Name). Recompilar solo en un Submit autorizado con -Build."
    }
    $sha = (Get-FileHash -LiteralPath $jarPath -Algorithm SHA256).Hash.ToLowerInvariant()
    return [pscustomobject]@{ Sha = $sha; Bytes = $file.Length; WriteUtc = $file.LastWriteTimeUtc }
}

function Get-ServiceContainer([string]$Service,[bool]$Healthcheck) {
    $ids = @(docker ps -a --no-trunc --filter "label=com.docker.compose.project=$ProjectName" `
        --filter "label=com.docker.compose.service=$Service" --format '{{.ID}}')
    Assert-Native "Consulta Docker fallida ($Service)" $LASTEXITCODE
    $ids = @($ids | Where-Object { $_ })
    if ($ids.Count -ne 1) {
        throw "Servicio ${Service}: se esperaba exactamente 1 contenedor del proyecto; encontrados $($ids.Count)."
    }
    $id = [string]$ids[0]
    if ($id -notmatch '^[0-9a-f]{64}$') { throw "Identificador de contenedor inesperado ($Service)." }
    # La inspeccion incluye variables sensibles: se procesa en memoria y nunca se imprime.
    $raw = docker inspect $id
    Assert-Native "Inspeccion Docker fallida ($Service)" $LASTEXITCODE
    $info = @(($raw -join "`n") | ConvertFrom-Json)[0]
    $labels = $info.Config.Labels
    if ($info.Id -cne $id -or $labels.'com.docker.compose.project' -cne $ProjectName -or
        $labels.'com.docker.compose.service' -cne $Service) { throw "Etiquetas Compose inesperadas ($Service)." }
    $workingDir = [string]$labels.'com.docker.compose.project.working_dir'
    if (-not $workingDir -or
        [System.IO.Path]::GetFullPath($workingDir).TrimEnd('\') -ine [System.IO.Path]::GetFullPath($repo).TrimEnd('\')) {
        throw "El contenedor $Service no fue creado desde este repositorio."
    }
    if ($info.State.Running -ne $true -or $info.State.Restarting -eq $true) { throw "Contenedor $Service detenido o reiniciandose." }
    if ($Healthcheck -and (-not $info.State.Health -or $info.State.Health.Status -cne 'healthy')) {
        throw "Contenedor $Service no saludable."
    }
    $envMap = @{}
    foreach ($pair in @($info.Config.Env)) {
        $index = $pair.IndexOf('=')
        if ($index -gt 0) { $envMap[$pair.Substring(0,$index)] = $pair.Substring($index + 1) }
    }
    return [pscustomobject]@{ Service = $Service; Id = $id; Info = $info; Env = $envMap }
}

function Assert-Port($Container,[string]$ContainerPort,[int]$HostPort) {
    $binding = @(docker port $Container.Id $ContainerPort)
    Assert-Native "Consulta de puerto fallida ($($Container.Service))" $LASTEXITCODE
    $binding = @($binding | Where-Object { $_ })
    if ($binding.Count -ne 1 -or $binding[0] -cne "127.0.0.1:$HostPort") {
        throw "Puerto publicado de $($Container.Service) distinto de 127.0.0.1:$HostPort."
    }
}

function Assert-CheckpointVolume($Container) {
    $mounts = @($Container.Info.Mounts | Where-Object {
        $_.Type -eq 'volume' -and $_.Name -ceq "${ProjectName}_flink_checkpoints" -and
        $_.Destination -ceq $checkpointRoot
    })
    if ($mounts.Count -ne 1) { throw "Volumen de checkpoints incorrecto en $($Container.Service)." }
}

# Consultas a APIs locales con endpoints explicitos. Python descarta perfiles,
# proxies y endpoints heredados antes de cargar boto3; nunca imprime el estado.
$helper = @'
import hashlib
import json
import os
import re
import sys
import tempfile
import uuid
from pathlib import Path

for name in list(os.environ):
    upper = name.upper()
    if upper.startswith('AWS_') or upper in ('HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'NO_PROXY'):
        del os.environ[name]
absent = str(Path(tempfile.gettempdir()) / ('capstone-no-aws-config-' + uuid.uuid4().hex))
os.environ['AWS_CONFIG_FILE'] = absent
os.environ['AWS_SHARED_CREDENTIALS_FILE'] = absent
os.environ['AWS_EC2_METADATA_DISABLED'] = 'true'


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def identity(endpoint, region, bucket, key):
    require(re.fullmatch(r'http://127\.0\.0\.1:[0-9]{4,5}', endpoint) is not None, 'Endpoint no local')
    import boto3
    from botocore.config import Config

    def client(service):
        return boto3.client(service, endpoint_url=endpoint, region_name=region,
            aws_access_key_id='test', aws_secret_access_key='test',
            config=Config(s3={'addressing_style': 'path'}, proxies={}, connect_timeout=5,
                          read_timeout=20, retries={'max_attempts': 1}))

    account = client('sts').get_caller_identity()['Account']
    require(re.fullmatch(r'[0-9]{12}', account) is not None, 'Cuenta STS local invalida')
    body = client('s3').get_object(Bucket=bucket, Key=key)['Body']
    try:
        raw = body.read()
    finally:
        body.close()
    state = json.loads(raw)
    lineage = state.get('lineage')
    serial = state.get('serial', 0)
    require(bool(lineage) and isinstance(serial, int) and serial > 0, 'Estado remoto invalido')
    outputs = {k: v.get('value') for k, v in state.get('outputs', {}).items()}
    needed = ('stream_arn', 'stream_name', 'aws_region', 'shard_count',
              'localstack_endpoint', 'data_bucket_name', 'warehouse_uri')
    require(all(k in outputs for k in needed), 'Outputs requeridos ausentes en el estado remoto')
    require(outputs['localstack_endpoint'] == endpoint, 'Output localstack_endpoint distinto del laboratorio')
    require(outputs['aws_region'] == region, 'Output aws_region distinto de la sesion')
    arn = str(outputs['stream_arn'])
    match = re.fullmatch(r'arn:aws:kinesis:([a-z0-9-]+):([0-9]{12}):stream/([A-Za-z0-9_.-]{1,128})', arn)
    require(match is not None, 'Formato de ARN Kinesis invalido')
    require(match.group(1) == region, 'Region del ARN distinta de la sesion')
    require(match.group(2) == account, 'Cuenta del ARN distinta de la identidad STS local')
    require(match.group(3) == outputs['stream_name'], 'Nombre del stream distinto del ARN')
    summary = client('kinesis').describe_stream_summary(
        StreamName=outputs['stream_name'])['StreamDescriptionSummary']
    require(summary['StreamARN'] == arn, 'ARN del output distinto del stream local')
    require(summary['StreamStatus'] == 'ACTIVE', 'Stream local no ACTIVE')
    require(summary['OpenShardCount'] == outputs['shard_count'], 'Shards abiertos distintos del output')
    print(json.dumps({
        'account': account, 'lineage': lineage, 'serial': serial,
        'state_sha256': hashlib.sha256(raw).hexdigest(),
        'stream_arn': arn, 'stream_name': outputs['stream_name'], 'region': region,
        'shard_count': outputs['shard_count'], 'open_shards': summary['OpenShardCount'],
        'retention_hours': summary['RetentionPeriodHours'],
        'data_bucket_name': outputs['data_bucket_name'], 'warehouse_uri': outputs['warehouse_uri'],
    }))


def flink_get(port, path):
    import urllib.request
    require(re.fullmatch(r'[0-9]{4,5}', port) is not None, 'Puerto REST invalido')
    require(re.fullmatch(r'/[A-Za-z0-9/_-]*', path) is not None, 'Ruta REST invalida')
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open('http://127.0.0.1:%s%s' % (port, path), timeout=10) as response:
        require(response.status == 200, 'Respuesta REST inesperada')
        data = json.loads(response.read().decode('utf-8'))
    print(json.dumps(data))


try:
    if len(sys.argv) == 6 and sys.argv[1] == 'identity':
        identity(*sys.argv[2:6])
    elif len(sys.argv) == 4 and sys.argv[1] == 'flink':
        flink_get(sys.argv[2], sys.argv[3])
    else:
        raise RuntimeError('Operacion no soportada')
except Exception as exc:
    sys.stderr.write('Consulta local rechazada: %s: %s\n' % (type(exc).__name__, exc))
    sys.exit(1)
'@

function Invoke-Helper([string[]]$Arguments) {
    # -I aisla de variables PYTHON*; -B evita escribir archivos .pyc.
    $out = $helper | & $python -I -B - @Arguments
    Assert-Native "Consulta local fallida: $($Arguments[0])" $LASTEXITCODE
    return (($out -join "`n") | ConvertFrom-Json)
}

function Get-FlinkJson([string]$Path) {
    return Invoke-Helper @('flink', [string]$FlinkUiPort, $Path)
}

function Get-JobSnapshot {
    $overview = Get-FlinkJson '/jobs/overview'
    $jobs = @($overview.jobs | Where-Object { $_ })
    foreach ($job in $jobs) {
        if ($job.jid -notmatch '^[0-9a-f]{32}$') { throw 'JobID inesperado en Flink.' }
        if ($job.state -notin ($terminalStates + $activeStates)) {
            throw "Estado de job desconocido: $($job.state). Abortar sin reenviar."
        }
    }
    $active = @($jobs | Where-Object { $_.state -in $activeStates })
    return [pscustomobject]@{
        All = $jobs
        Active = $active
        Expected = @($active | Where-Object { $_.name -ceq $jobName })
        Foreign = @($active | Where-Object { $_.name -cne $jobName })
    }
}

# Lectura tolerante: un JSON ilegible, vacio o que no sea un objeto devuelve $null y el
# llamador lo trata de forma conservadora (bloqueo).
function Read-JsonFile([string]$Path) {
    try {
        $doc = Get-Content -LiteralPath $Path -Raw -Encoding UTF8 | ConvertFrom-Json
        if ($doc -is [System.Management.Automation.PSCustomObject]) { return $doc }
    }
    catch { }
    return $null
}

# Resolucion manual valida: "resolution-<archivo>.json" con decision, resolvedBy, verified
# y utc no vacios (utc con fecha interpretable). La crea una persona; nunca el script.
function Test-Resolution([string]$Directory,[string]$FileName) {
    $path = Join-Path $Directory ('resolution-' + $FileName)
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { return $false }
    $resolution = Read-JsonFile $path
    if ($null -eq $resolution) { return $false }
    foreach ($field in @('decision','resolvedBy','verified','utc')) {
        if (-not ([string]$resolution.$field).Trim()) { return $false }
    }
    $parsed = [datetime]::MinValue
    return [datetime]::TryParse([string]$resolution.utc, [System.Globalization.CultureInfo]::InvariantCulture,
        [System.Globalization.DateTimeStyles]::AdjustToUniversal, [ref]$parsed)
}

# Auditoria de intenciones y resultados. Devuelve los registros validos, las intenciones
# con su estado y la lista de elementos bloqueantes. Criterio conservador: todo lo que no
# pueda clasificarse como concluido o resuelto manualmente bloquea.
function Get-SubmitAudit([string]$Directory) {
    # JobID confirmado o fallo comprobado antes de iniciar el comando remoto.
    $conclusive = @('SUBMIT_RUNNING','SUBMIT_ACCEPTED_NOT_RUNNING','SUBMIT_FAILED_AFTER_ACCEPT','ABORTED_BEFORE_SUBMIT')
    $blocking = New-Object System.Collections.Generic.List[object]
    $records = New-Object System.Collections.Generic.List[object]
    $intents = @{}
    if (-not (Test-Path -LiteralPath $Directory -PathType Container)) {
        return [pscustomobject]@{ Blocking = @(); Records = @(); Intents = $intents }
    }
    $files = @(Get-ChildItem -LiteralPath $Directory -File)

    foreach ($f in @($files | Where-Object { $_.Name -like 'intent-*.json.partial' })) {
        if (-not (Test-Resolution $Directory $f.Name)) {
            $blocking.Add([pscustomobject]@{ recordFile = $f.Name; reason = 'intencion con escritura no finalizada' })
        }
    }
    foreach ($f in @($files | Where-Object { $_.Name -like 'intent-*.json' })) {
        $doc = Read-JsonFile $f.FullName
        $id = ''
        if ($doc) { $id = [string]$doc.intentId }
        if (-not $doc -or $doc.kind -cne 'SUBMIT_INTENT' -or $id -cnotmatch '^[0-9a-f]{32}$' -or
            -not $f.Name.EndsWith("-$id.json", [StringComparison]::Ordinal) -or $intents.ContainsKey($id)) {
            if (-not (Test-Resolution $Directory $f.Name)) {
                $blocking.Add([pscustomobject]@{ recordFile = $f.Name; reason = 'intencion corrupta, incompleta o duplicada' })
            }
            continue
        }
        $intents[$id] = [pscustomobject]@{ recordFile = $f.Name; intentId = $id; doc = $doc
            results = @(); status = ''; pending = $false }
    }
    foreach ($f in @($files | Where-Object { $_.Name -like 'submit-*.json' })) {
        $doc = Read-JsonFile $f.FullName
        if (-not $doc -or -not ([string]$doc.result).Trim()) {
            if (-not (Test-Resolution $Directory $f.Name)) {
                $blocking.Add([pscustomobject]@{ recordFile = $f.Name; reason = 'registro de resultado corrupto o incompleto' })
            }
            continue
        }
        $doc | Add-Member -NotePropertyName recordFile -NotePropertyValue $f.Name -Force
        $records.Add($doc)
        $id = [string]$doc.intentId
        if ($id) {
            if ($intents.ContainsKey($id)) { $intents[$id].results += $doc }
            elseif (-not (Test-Resolution $Directory $f.Name)) {
                $blocking.Add([pscustomobject]@{ recordFile = $f.Name; reason = "resultado que referencia una intencion inexistente o invalida ($id)" })
            }
        } elseif ($doc.result -ceq 'SUBMIT_AMBIGUOUS' -and -not (Test-Resolution $Directory $f.Name)) {
            # Registro sin intencion (formato anterior): el ambiguo sigue bloqueando.
            $blocking.Add([pscustomobject]@{ recordFile = $f.Name; reason = 'submit ambiguo sin resolucion' })
        }
    }
    foreach ($intent in $intents.Values) {
        $found = @($intent.results)
        if (Test-Resolution $Directory $intent.recordFile) { $intent.status = 'RESUELTA_MANUALMENTE'; continue }
        $reason = ''
        if ($found.Count -eq 0) {
            $intent.status = 'SIN_RESULTADO'; $reason = 'intencion registrada sin resultado'
        } elseif ($found.Count -gt 1) {
            $intent.status = 'INCONSISTENTE'; $reason = 'mas de un resultado para la misma intencion'
        } else {
            $r = $found[0]
            if ($r.project -cne $intent.doc.project -or $r.jarSha256 -cne $intent.doc.jarSha256 -or
                $r.streamArn -cne $intent.doc.streamArn) {
                $intent.status = 'INCONSISTENTE'; $reason = "resultado $($r.recordFile) no coincide con la intencion"
            } elseif ($r.result -ceq 'SUBMIT_AMBIGUOUS') {
                if (Test-Resolution $Directory $r.recordFile) { $intent.status = 'AMBIGUO_RESUELTO' }
                else { $intent.status = 'AMBIGUO'; $reason = "submit ambiguo sin resolucion ($($r.recordFile))" }
            } elseif ($r.result -cin $conclusive) {
                $intent.status = 'CONCLUIDA_' + $r.result
            } else {
                $intent.status = 'INCONSISTENTE'; $reason = "resultado desconocido $($r.result)"
            }
        }
        if ($reason) {
            $intent.pending = $true
            $blocking.Add([pscustomobject]@{ recordFile = $intent.recordFile; reason = $reason })
        }
    }
    return [pscustomobject]@{ Blocking = $blocking.ToArray(); Records = $records.ToArray(); Intents = $intents }
}

function Get-SubmitRecords([string]$Directory) {
    return @((Get-SubmitAudit $Directory).Records)
}

function Get-UnresolvedSubmits([string]$Directory) {
    return @((Get-SubmitAudit $Directory).Blocking)
}

# Liberar el mutex no confirma que el comando remoto haya terminado: una intencion sin
# resultado concluyente bloquea aunque Flink no muestre ningun job. No hay resolucion
# automatica por ausencia de jobs.
function Assert-NoUnresolvedSubmits([string]$Directory) {
    $pending = @(Get-UnresolvedSubmits $Directory)
    if ($pending.Count) {
        $detail = ($pending | ForEach-Object { "$($_.recordFile): $($_.reason)" }) -join '; '
        throw ("Registros de submit sin resultado concluyente ($detail). No se envia hasta registrar " +
            "'resolution-<archivo>.json' con decision, resolvedBy, verified y utc, tras inspeccionar " +
            'Flink, los logs del JobManager y la copia temporal conservada.')
    }
}

# Clasifica copias temporales del mecanismo de submit encontradas en el JobManager.
# Rutas ajenas al patron propio se ignoran: nunca se informan como propias ni se tocan.
function Get-TempCopyReport([string[]]$Paths, $Audit) {
    $report = @()
    foreach ($p in @($Paths | Where-Object { $_ })) {
        $m = [regex]::Match($p.Trim(), '^/tmp/capstone-submit-[0-9a-f]{16}-([0-9a-f]{32})\.jar$')
        if (-not $m.Success) { continue }
        $id = $m.Groups[1].Value
        if (-not $Audit.Intents.ContainsKey($id)) {
            $status = 'SIN INTENCION REGISTRADA: conservar y revisar manualmente'
        } elseif ($Audit.Intents[$id].pending) {
            $status = "VINCULADA A INTENCION PENDIENTE ($($Audit.Intents[$id].status)): conservar"
        } else {
            $status = "INTENCION $($Audit.Intents[$id].status): retiro manual solo tras verificar"
        }
        $report += [pscustomobject]@{ Path = $p.Trim(); IntentId = $id; Status = $status }
    }
    return @($report)
}

# Persistencia de la intencion: ".partial" con CreateNew (nunca sobrescribe), escritura y
# FlushFileBuffers; renombrado sin sobrescritura al nombre final y relectura verificada.
# Si algo falla, lanza y el llamador aborta antes de copiar el JAR o ejecutar flink run.
# Un ".partial" remanente bloquea futuros submits.
function Write-IntentRecord([string]$Directory,[string]$IntentId,[datetime]$Utc,$Document) {
    if ($IntentId -cnotmatch '^[0-9a-f]{32}$') { throw 'Identificador de intencion invalido.' }
    if ($Document.intentId -cne $IntentId -or $Document.kind -cne 'SUBMIT_INTENT') {
        throw 'Documento de intencion inconsistente.'
    }
    if (-not (Test-Path -LiteralPath $Directory -PathType Container)) {
        New-Item -ItemType Directory -Path $Directory | Out-Null
    }
    $final = Join-Path $Directory ('intent-{0}-{1}.json' -f $Utc.ToString('yyyyMMddTHHmmssfffZ'), $IntentId)
    $partial = $final + '.partial'
    $bytes = (New-Object System.Text.UTF8Encoding($false)).GetBytes(($Document | ConvertTo-Json -Depth 6))
    $stream = [System.IO.File]::Open($partial, [System.IO.FileMode]::CreateNew,
        [System.IO.FileAccess]::Write, [System.IO.FileShare]::None)
    try {
        $stream.Write($bytes, 0, $bytes.Length)
        $stream.Flush($true)
    }
    finally { $stream.Dispose() }
    [System.IO.File]::Move($partial, $final)
    $check = Read-JsonFile $final
    if (-not $check -or $check.intentId -cne $IntentId -or $check.kind -cne 'SUBMIT_INTENT' -or
        $check.jarSha256 -cne $Document.jarSha256 -or $check.plannedTempArtifact -cne $Document.plannedTempArtifact) {
        throw 'La intencion persistida no pudo verificarse.'
    }
    return $final
}

# La copia temporal solo se elimina si no hubo intento de submit o si el cliente
# termino y confirmo un JobID. Ante incertidumbre se conserva.
function Test-TempRemovable([bool]$Attempted,[bool]$Confirmed) {
    return ((-not $Attempted) -or $Confirmed)
}

function Enter-SubmitLock([string]$Name,[int]$WaitSeconds) {
    $created = $false
    $mutex = [System.Threading.Mutex]::new($false, $Name, [ref]$created)
    $acquired = $false
    try {
        $acquired = $mutex.WaitOne([TimeSpan]::FromSeconds($WaitSeconds))
    }
    catch [System.Threading.AbandonedMutexException] {
        # Se obtiene la propiedad, pero una ejecucion previa termino sin liberarla.
        $mutex.ReleaseMutex()
        $mutex.Dispose()
        throw 'Bloqueo abandonado por una ejecucion previa interrumpida. Revisar registros y jobs antes de reintentar.'
    }
    if (-not $acquired) {
        $mutex.Dispose()
        throw 'Otra ejecucion Submit mantiene el bloqueo de este laboratorio.'
    }
    return $mutex
}

function Exit-SubmitLock($Mutex) {
    if ($Mutex) {
        try { $Mutex.ReleaseMutex() } finally { $Mutex.Dispose() }
    }
}

function Invoke-NativeTimed([string]$Exe,[string[]]$Arguments,[int]$Seconds) {
    # Proceso auxiliar con limite de tiempo. Los argumentos viajan como arreglo.
    $job = Start-Job -ScriptBlock {
        param([string]$e, [string[]]$a)
        $lines = & $e @a 2>&1 | ForEach-Object { [string]$_ }
        [pscustomobject]@{ Lines = @($lines); Code = $LASTEXITCODE }
    } -ArgumentList $Exe, $Arguments
    try {
        if (-not (Wait-Job -Job $job -Timeout $Seconds)) {
            Stop-Job -Job $job
            return [pscustomobject]@{ TimedOut = $true; Code = $null; Lines = @() }
        }
        $result = Receive-Job -Job $job
        return [pscustomobject]@{ TimedOut = $false; Code = $result.Code; Lines = @($result.Lines) }
    }
    finally { Remove-Job -Job $job -Force }
}

function Write-SubmitRecord([string]$Result,[string]$Notes,[string]$JobId) {
    if ($Mode -cne 'Submit') { throw 'Registro operativo solo permitido en Submit.' }
    if (-not (Test-Path -LiteralPath $script:recordDir -PathType Container)) {
        New-Item -ItemType Directory -Path $script:recordDir | Out-Null
    }
    $utc = (Get-Date).ToUniversalTime()
    $file = Join-Path $script:recordDir ('submit-{0}-{1}.json' -f $utc.ToString('yyyyMMddTHHmmssfffZ'),
        [guid]::NewGuid().ToString('N'))
    $doc = [ordered]@{
        schema = 2
        utc = $utc.ToString('o')
        project = $ProjectName
        result = $Result
        # Vacio solo si la ejecucion termino antes de persistir una intencion.
        intentId = [string]$script:intentId
        intentFile = [string]$script:intentFile
        jobId = $JobId
        jobName = $jobName
        jarSha256 = $script:artifact.Sha
        jarBytes = $script:artifact.Bytes
        configSha256 = $script:configSha
        config = $script:config
        streamArn = $script:identity.stream_arn
        account = $script:identity.account
        restoreFrom = $RestoreFromCheckpoint
        tempArtifact = $script:tempPath
        tempArtifactRetained = (-not (Test-TempRemovable $script:submitAttempted $script:submitConfirmed))
        lab = [ordered]@{
            stateLineage = $script:identity.lineage
            stateSerial = $script:identity.serial
            localstackPort = $LocalStackPort
            postgresHostPort = $PostgresHostPort
            flinkUiPort = $FlinkUiPort
            localstackId = $script:containers.localstack.Id
            jobmanagerId = $script:containers.jobmanager.Id
            taskmanagerId = $script:containers.taskmanager.Id
            flinkVersion = $script:flinkVersion
        }
        notes = $Notes
    }
    $json = $doc | ConvertTo-Json -Depth 6
    $stream = [System.IO.File]::Open($file, [System.IO.FileMode]::CreateNew,
        [System.IO.FileAccess]::Write, [System.IO.FileShare]::None)
    try {
        $bytes = (New-Object System.Text.UTF8Encoding($false)).GetBytes($json)
        $stream.Write($bytes, 0, $bytes.Length)
        $stream.Flush($true)
    }
    finally { $stream.Dispose() }
    $script:recorded = $true
    Write-Host "Registro operativo: $file"
}

# ============================================================
# EJECUCION
# ============================================================

$script:recorded = $false
$script:lockHeld = $false
$lock = $null
$script:tempPath = $null
$tempCreated = $false
$script:submitAttempted = $false
$script:submitConfirmed = $false
$script:intentId = ''
$script:intentFile = ''
$submittedJobId = $null
$failed = $false

if ($Mode -eq 'Plan') {
    Write-Host "`n===== SIMULACION DE SUBMIT FLINK (solo lectura; NO es terraform plan) =====" -ForegroundColor Cyan
} else {
    Write-Host "`n===== SUBMIT FLINK CONTROLADO =====" -ForegroundColor Cyan
}
Write-Host "Proyecto: $ProjectName | LocalStack: $LocalStackPort | PostgreSQL: $PostgresHostPort | Flink UI: $FlinkUiPort"

try {
    # ---------- 1. Parametros ----------
    if ($Build -and $Mode -ne 'Submit') { throw 'Build solo se admite con Submit. Plan no compila ni escribe archivos.' }
    if ($ProjectName -in $protectedProjects) { throw "Proyecto historico protegido: $ProjectName" }
    if (@(@($LocalStackPort, $PostgresHostPort, $FlinkUiPort) | Select-Object -Unique).Count -ne 3) {
        throw 'Los tres puertos publicados deben ser distintos.'
    }
    if ($RestoreFromCheckpoint -and $RestoreFromCheckpoint -cnotmatch $checkpointPattern) {
        throw "Ruta de checkpoint no autorizada. Formato: $checkpointRoot/<jobId 32 hex>/chk-<n>"
    }
    Pass 'Parametros' "Modo $Mode"

    # ---------- 2. Sesion local ----------
    Assert-Session
    Pass 'Sesion aislada' "endpoint $endpoint, credenciales ficticias, sin perfiles ni endpoints heredados"

    # ---------- 3. Herramientas ----------
    if (-not $env:LOCALAPPDATA) { throw 'LOCALAPPDATA no definido.' }
    if (-not (Test-Path -LiteralPath $python -PathType Leaf)) { throw 'Python del entorno virtual ausente.' }
    if (-not (Get-Command docker -ErrorAction SilentlyContinue)) { throw 'Docker CLI ausente.' }
    $script:recordDir = Join-Path $env:LOCALAPPDATA "DataEngineering\capstone-runs\$ProjectName\flink-submits"
    Pass 'Herramientas locales'

    # ---------- 4. Artefacto ----------
    if ($Build) {
        if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) { throw 'Maven ausente.' }
        Write-Host 'Compilando flink-app (autorizado por -Build)...'
        $mvn = Invoke-NativeTimed 'mvn' @('-B','-q','-f',$pomPath,'clean','package') 900
        if ($mvn.TimedOut) { throw 'Compilacion Maven excedio el limite de tiempo.' }
        Assert-Native 'Compilacion Maven fallida' $mvn.Code
    }
    $script:artifact = Get-ArtifactInfo
    Pass 'Artefacto' ("{0} bytes, clase principal presente, posterior a fuente y pom.xml, SHA256 {1}" -f
        $script:artifact.Bytes, $script:artifact.Sha)

    # ---------- 5. Laboratorio Docker ----------
    $context = docker context show
    Assert-Native 'Consulta de contexto Docker fallida' $LASTEXITCODE
    if ($context -cne 'desktop-linux') { throw 'Contexto Docker incorrecto.' }
    $script:containers = @{
        localstack = Get-ServiceContainer 'localstack' $true
        postgres = Get-ServiceContainer 'postgres' $true
        jobmanager = Get-ServiceContainer 'jobmanager' $false
        taskmanager = Get-ServiceContainer 'taskmanager' $false
    }
    Assert-Port $script:containers.localstack '4566/tcp' $LocalStackPort
    Assert-Port $script:containers.postgres '5432/tcp' $PostgresHostPort
    Assert-Port $script:containers.jobmanager '8081/tcp' $FlinkUiPort
    $jm = $script:containers.jobmanager
    $tm = $script:containers.taskmanager
    foreach ($c in @($jm, $tm)) {
        if ($c.Info.Config.Image -cne $flinkImage) { throw "Imagen Flink inesperada en $($c.Service)." }
        Assert-CheckpointVolume $c
    }
    Pass 'Laboratorio Docker' '1 contenedor por servicio, etiquetas, salud, puertos y volumen de checkpoints'

    $work = Join-Path $env:LOCALAPPDATA "DataEngineering\capstone-runs\$ProjectName"
    if (-not (Test-Path -LiteralPath $work -PathType Container)) {
        throw 'Directorio privado de ejecucion del laboratorio ausente.'
    }
    Pass 'Directorio privado de ejecucion'

    # ---------- 6. Identidad y ARN ----------
    $script:identity = Invoke-Helper @('identity', $endpoint, $env:AWS_REGION, $stateBucket, $stateKey)
    Pass 'ARN del stream' ("{0} | cuenta STS {1} | {2}/{3} shards abiertos | estado serial {4}" -f
        $script:identity.stream_arn, $script:identity.account, $script:identity.open_shards,
        $script:identity.shard_count, $script:identity.serial)

    # ---------- 7. Configuracion en JobManager y TaskManager ----------
    $names = @('FLINK_LOCALSTACK_ENDPOINT','AWS_REGION','AWS_DEFAULT_REGION','FLINK_WAREHOUSE_URI',
        'FLINK_CATALOG_NAME','FLINK_ICEBERG_DATABASE','FLINK_ICEBERG_TABLE','FLINK_CATALOG_JDBC_URL',
        'FLINK_PARALLELISM','FLINK_SINK_PARALLELISM')
    foreach ($c in @($jm, $tm)) {
        foreach ($name in $names) {
            if (-not $c.Env.ContainsKey($name) -or -not $c.Env[$name]) { throw "Variable ausente en $($c.Service): $name" }
            if ($c.Env[$name] -cne $jm.Env[$name]) { throw "Variable distinta entre JobManager y TaskManager: $name" }
        }
        foreach ($name in @('POSTGRES_USER','POSTGRES_PASSWORD')) {
            if (-not $c.Env.ContainsKey($name) -or -not $c.Env[$name]) { throw "Credencial de catalogo ausente en $($c.Service): $name" }
        }
        if ($c.Env['AWS_ACCESS_KEY_ID'] -cne 'test' -or $c.Env['AWS_SECRET_ACCESS_KEY'] -cne 'test') {
            throw "Credenciales AWS no ficticias en $($c.Service)."
        }
        $leak = @($c.Env.Keys | Where-Object {
            $c.Env[$_] -and ($_ -match '^AWS_ENDPOINT_URL' -or $_ -match '^(?i)(http|https|all)_proxy$' -or
            $_ -in @('AWS_PROFILE','AWS_DEFAULT_PROFILE','AWS_SESSION_TOKEN','AWS_ROLE_ARN','AWS_WEB_IDENTITY_TOKEN_FILE'))
        })
        if ($leak.Count) { throw "Configuracion AWS o proxy no autorizada en $($c.Service)." }
    }
    $e = $jm.Env
    if ($e['FLINK_LOCALSTACK_ENDPOINT'] -cne $internalEndpoint) { throw 'Endpoint interno distinto de http://localstack:4566.' }
    if ($e['AWS_REGION'] -cne $script:identity.region -or $e['AWS_DEFAULT_REGION'] -cne $script:identity.region) {
        throw 'Region de los contenedores distinta del ARN.'
    }
    foreach ($name in @('FLINK_CATALOG_NAME','FLINK_ICEBERG_DATABASE','FLINK_ICEBERG_TABLE')) {
        if ($e[$name] -cnotmatch '^[A-Za-z0-9_]+$') { throw "Identificador invalido: $name" }
    }
    foreach ($name in @('FLINK_PARALLELISM','FLINK_SINK_PARALLELISM')) {
        if ($e[$name] -cnotmatch '^[1-9][0-9]{0,2}$') { throw "Paralelismo invalido: $name" }
    }
    if ($e['FLINK_CATALOG_JDBC_URL'] -cnotmatch '^jdbc:postgresql://postgres:5432/[A-Za-z0-9_]+$') {
        throw 'URL JDBC del catalogo fuera del laboratorio.'
    }
    $warehouse = $e['FLINK_WAREHOUSE_URI'].TrimEnd('/')
    if ($warehouse -cne ([string]$script:identity.warehouse_uri).TrimEnd('/') -or
        -not $warehouse.StartsWith("s3://$($script:identity.data_bucket_name)/")) {
        throw 'Warehouse de Flink distinto del output del estado remoto.'
    }
    $script:config = [ordered]@{
        entryClass = $entryClass
        jobName = $jobName
        streamArn = $script:identity.stream_arn
        region = $e['AWS_REGION']
        internalEndpoint = $e['FLINK_LOCALSTACK_ENDPOINT']
        warehouseUri = $e['FLINK_WAREHOUSE_URI']
        catalog = $e['FLINK_CATALOG_NAME']
        database = $e['FLINK_ICEBERG_DATABASE']
        table = $e['FLINK_ICEBERG_TABLE']
        jdbcUrl = $e['FLINK_CATALOG_JDBC_URL']
        parallelism = [int]$e['FLINK_PARALLELISM']
        sinkParallelism = [int]$e['FLINK_SINK_PARALLELISM']
    }
    $configText = ($script:config.GetEnumerator() | ForEach-Object { "$($_.Key)=$($_.Value)" }) -join "`n"
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $script:configSha = (($sha.ComputeHash([System.Text.Encoding]::UTF8.GetBytes($configText)) |
            ForEach-Object { $_.ToString('x2') }) -join '')
    }
    finally { $sha.Dispose() }
    Pass 'Configuracion JobManager/TaskManager' ("endpoint interno, region, warehouse y JDBC coherentes; paralelismo {0}/{1}; huella {2}" -f
        $script:config.parallelism, $script:config.sinkParallelism, $script:configSha.Substring(0,16))

    # ---------- 8. Flink REST ----------
    $flinkConfig = Get-FlinkJson '/config'
    $script:flinkVersion = [string]$flinkConfig.'flink-version'
    if ($script:flinkVersion -notmatch '^1\.20\.') { throw "Version de Flink no soportada: $($script:flinkVersion)" }
    $overview = Get-FlinkJson '/overview'
    if ([int]$overview.taskmanagers -lt 1) { throw 'Sin TaskManagers registrados.' }
    Pass 'Flink REST' ("version {0}, TaskManagers {1}, slots libres {2}/{3}" -f $script:flinkVersion,
        $overview.taskmanagers, $overview.'slots-available', $overview.'slots-total')

    # ---------- 9. Compatibilidad CLI ----------
    if ($Mode -eq 'Submit') {
        # La ayuda del CLI escribe un log de cliente en el contenedor: solo en Submit.
        $help = Invoke-NativeTimed 'docker' @('exec','--user','flink',$jm.Id,'flink','run','-h') 120
        if ($help.TimedOut) { throw 'Consulta de ayuda del CLI excedio el limite de tiempo.' }
        Assert-Native 'Ayuda del CLI Flink fallida' $help.Code
        $helpText = $help.Lines -join "`n"
        $required = @('--detached','--class')
        if ($RestoreFromCheckpoint) { $required += @('--fromSavepoint','--restoreMode','no_claim') }
        foreach ($token in $required) {
            if ($helpText.IndexOf($token, [StringComparison]::OrdinalIgnoreCase) -lt 0) {
                throw "Opcion CLI no disponible en este Flink: $token"
            }
        }
        Pass 'CLI Flink' ('opciones verificadas: ' + ($required -join ', '))
    } else {
        Pass 'CLI Flink' 'compatibilidad por version 1.20 (la ayuda del CLI se verifica solo en Submit)'
    }

    # ---------- 10. Restauracion opcional ----------
    if ($RestoreFromCheckpoint) {
        foreach ($c in @($jm, $tm)) {
            $real = docker exec --user flink $c.Id readlink -f -- $RestoreFromCheckpoint
            Assert-Native "Resolucion de ruta fallida en $($c.Service)" $LASTEXITCODE
            if ([string]$real -cne $RestoreFromCheckpoint) { throw "Ruta de checkpoint ambigua o enlazada en $($c.Service)." }
            docker exec --user flink $c.Id test -r "$RestoreFromCheckpoint/_metadata"
            Assert-Native "Metadatos de checkpoint no accesibles en $($c.Service)" $LASTEXITCODE
        }
        Pass 'Checkpoint de restauracion' "$RestoreFromCheckpoint (sin allowNonRestoredState; modo no_claim)"
    }

    # ---------- 11. Exclusion mutua ----------
    if ($Mode -eq 'Submit') {
        $lock = Enter-SubmitLock $mutexName 5
        $script:lockHeld = $true
        Pass 'Bloqueo exclusivo del laboratorio' $mutexName
    } else {
        [System.Threading.Mutex]$existing = $null
        if ([System.Threading.Mutex]::TryOpenExisting($mutexName, [ref]$existing)) {
            $existing.Dispose()
            throw 'Hay una ejecucion Submit en curso para este laboratorio.'
        }
        Pass 'Bloqueo del laboratorio' 'sin ejecuciones Submit en curso (solo consulta)'
    }

    # ---------- 12. Copias temporales, intenciones y submits ambiguos ----------
    # Consulta de solo lectura de las copias del mecanismo de submit en el JobManager,
    # antes del control de intenciones para informarlas aun cuando haya bloqueo.
    # Nunca se eliminan desde aqui.
    $audit = Get-SubmitAudit $script:recordDir
    $found = docker exec --user flink $jm.Id find /tmp -maxdepth 1 -type f -name 'capstone-submit-*.jar'
    Assert-Native 'Consulta de copias temporales en el JobManager fallida' $LASTEXITCODE
    $copies = @(Get-TempCopyReport @($found) $audit)
    foreach ($copyInfo in $copies) {
        Write-Host ("  Copia temporal existente: {0} -> {1}" -f $copyInfo.Path, $copyInfo.Status) -ForegroundColor Yellow
    }
    Pass 'Copias temporales' ("{0} copia(s) del mecanismo de submit en el JobManager (solo consulta)" -f $copies.Count)
    # Liberar el mutex no confirma que el comando remoto haya terminado: una intencion sin
    # resultado concluyente o un SUBMIT_AMBIGUOUS sin resolucion bloquea, aunque Flink no
    # muestre ningun job.
    Assert-NoUnresolvedSubmits $script:recordDir
    Pass 'Intenciones y submits ambiguos' 'ninguna intencion ni registro pendiente de resolucion'

    # ---------- 13. Jobs activos e idempotencia ----------
    $snapshot = Get-JobSnapshot
    if ($snapshot.Foreign.Count) { throw "Hay $($snapshot.Foreign.Count) job(s) activos ajenos al Capstone. No se envia." }
    if ($snapshot.Expected.Count -gt 1) { throw "Hay $($snapshot.Expected.Count) jobs activos con el nombre esperado. Abortar." }
    if ($snapshot.Expected.Count -eq 1) {
        $active = $snapshot.Expected[0]
        if ($RestoreFromCheckpoint) { throw 'Restauracion solicitada con un job activo. No se envia.' }
        if ($active.state -cne 'RUNNING') { throw "Job activo en estado $($active.state). No se reenvia." }
        $records = @(Get-SubmitRecords $script:recordDir | Where-Object {
            $_.jobId -ceq $active.jid -and $_.result -in $provenanceResults
        })
        if (-not $records.Count) { throw "Job activo $($active.jid) sin procedencia verificable. No se reenvia." }
        $record = $records | Sort-Object utc | Select-Object -Last 1
        if ($record.jarSha256 -cne $script:artifact.Sha -or $record.configSha256 -cne $script:configSha -or
            $record.streamArn -cne $script:identity.stream_arn -or $record.lab.stateLineage -cne $script:identity.lineage) {
            throw "Job activo $($active.jid) con artefacto, configuracion o laboratorio diferente. No se reenvia."
        }
        Pass 'Job activo verificado' "$($active.jid) RUNNING con el mismo artefacto y configuracion"
        if ($Mode -eq 'Submit') {
            Write-SubmitRecord 'ALREADY_ACTIVE_VERIFIED' 'Sin reenvio: job activo con procedencia verificada.' $active.jid
        }
        Write-Host "`nRESULTADO: SIN REENVIO (job ya activo y verificado)" -ForegroundColor Green
        return
    }
    $maxParallelism = [Math]::Max($script:config.parallelism, $script:config.sinkParallelism)
    if ([int]$overview.'slots-available' -lt $maxParallelism) {
        throw "Slots libres insuficientes: $($overview.'slots-available') para paralelismo $maxParallelism."
    }
    Pass 'Jobs activos' 'ninguno; slots suficientes'

    if ($Mode -eq 'Plan') {
        Write-Host "`n===== RESULTADO DE LA SIMULACION =====" -ForegroundColor Green
        Write-Host "Accion que ejecutaria Submit: registrar la intencion, copiar JAR SHA256 $($script:artifact.Sha)"
        Write-Host "al JobManager y ejecutar flink run -d -c $entryClass con ARN $($script:identity.stream_arn)"
        if ($RestoreFromCheckpoint) { Write-Host "Restaurando desde $RestoreFromCheckpoint (no_claim)" }
        Write-Host 'Archivos creados: 0 | Submits: 0 | Terraform/Maven: NO EJECUTADOS'
        Write-Host "Controles superados: $($script:passed.Count)"
        return
    }

    # ---------- 14. Revalidacion del artefacto ----------
    $current = Get-Item -LiteralPath $jarPath
    $currentSha = (Get-FileHash -LiteralPath $jarPath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($current.Length -ne $script:artifact.Bytes -or $current.LastWriteTimeUtc -ne $script:artifact.WriteUtc -or
        $currentSha -cne $script:artifact.Sha) { throw 'El JAR cambio despues de la comprobacion inicial.' }

    # ---------- 15. Registro persistente de intencion ----------
    # Despues del mutex y de todas las validaciones; antes de cualquier operacion externa.
    $newIntentId = [guid]::NewGuid().ToString('N')
    $plannedTemp = '/tmp/capstone-submit-{0}-{1}.jar' -f $script:artifact.Sha.Substring(0,16), $newIntentId
    $intentUtc = (Get-Date).ToUniversalTime()
    $intentDoc = [ordered]@{
        schema = 2
        kind = 'SUBMIT_INTENT'
        intentId = $newIntentId
        utc = $intentUtc.ToString('o')
        project = $ProjectName
        mode = $Mode
        jobName = $jobName
        entryClass = $entryClass
        jarSha256 = $script:artifact.Sha
        jarBytes = $script:artifact.Bytes
        streamArn = $script:identity.stream_arn
        account = $script:identity.account
        configSha256 = $script:configSha
        config = $script:config
        restoreFrom = $RestoreFromCheckpoint
        plannedTempArtifact = $plannedTemp
        lab = [ordered]@{
            stateBucket = $stateBucket
            stateKey = $stateKey
            stateLineage = $script:identity.lineage
            stateSerial = $script:identity.serial
            localstackPort = $LocalStackPort
            postgresHostPort = $PostgresHostPort
            flinkUiPort = $FlinkUiPort
            localstackId = $script:containers.localstack.Id
            jobmanagerId = $script:containers.jobmanager.Id
            taskmanagerId = $script:containers.taskmanager.Id
            flinkVersion = $script:flinkVersion
        }
    }
    $intentPath = Write-IntentRecord $script:recordDir $newIntentId $intentUtc $intentDoc
    $script:intentId = $newIntentId
    $script:intentFile = Split-Path -Leaf $intentPath
    Pass 'Intencion registrada' "$($script:intentFile) (persistida y verificada antes de operaciones externas)"

    # ---------- 16. Copia temporal verificada ----------
    $script:tempPath = $plannedTemp
    docker exec $jm.Id test ! -e $script:tempPath
    Assert-Native 'La ruta temporal ya existe en el JobManager' $LASTEXITCODE
    $tempCreated = $true
    $copy = Invoke-NativeTimed 'docker' @('cp', $jarPath, "$($jm.Id):$($script:tempPath)") $TimeoutSeconds
    if ($copy.TimedOut) { throw 'Copia del JAR excedio el limite de tiempo.' }
    Assert-Native 'Copia del JAR fallida' $copy.Code
    docker exec --user 0 $jm.Id chmod 0644 $script:tempPath
    Assert-Native 'Permisos de la copia temporal fallidos' $LASTEXITCODE
    $remote = docker exec --user flink $jm.Id sha256sum -- $script:tempPath
    Assert-Native 'Hash de la copia temporal fallido' $LASTEXITCODE
    if ((([string]$remote) -split '\s+')[0] -cne $script:artifact.Sha) { throw 'SHA256 de la copia temporal distinto del JAR.' }
    Pass 'Copia temporal' "$($script:tempPath) (SHA256 verificado)"

    # ---------- 17. Submit ----------
    $before = @($snapshot.All | ForEach-Object { $_.jid })
    $runArgs = @('exec','--user','flink',$jm.Id,'flink','run','-d')
    if ($RestoreFromCheckpoint) { $runArgs += @('-s', $RestoreFromCheckpoint, '-rm', 'no_claim') }
    $runArgs += @('-c', $entryClass, $script:tempPath, $script:identity.stream_arn)
    # A partir de aqui el cliente remoto puede necesitar la copia temporal.
    $script:submitAttempted = $true
    $run = Invoke-NativeTimed 'docker' $runArgs $TimeoutSeconds
    $match = [regex]::Match(($run.Lines -join "`n"), 'Job has been submitted with JobID ([0-9a-f]{32})')
    if ($run.TimedOut -or $run.Code -ne 0 -or -not $match.Success) {
        # Timeout: el cliente dentro del contenedor puede seguir ejecutandose.
        $after = Get-JobSnapshot
        $new = @($after.Active | Where-Object { $_.jid -notin $before } | ForEach-Object { $_.jid })
        $detail = "timeout=$($run.TimedOut); codigo=$($run.Code); jobs nuevos activos=$($new -join ',')"
        Write-SubmitRecord 'SUBMIT_AMBIGUOUS' "Resultado ambiguo; no se reenvia; copia temporal conservada. $detail" ''
        $tail = @($run.Lines | Select-Object -Last 15) -join "`n"
        if ($tail) { Write-Host $tail }
        throw "Submit sin JobID confirmado ($detail). No se reenvia automaticamente."
    }
    # Cliente terminado con codigo 0 y JobID confirmado: ya no necesita la copia.
    $script:submitConfirmed = $true
    $submittedJobId = $match.Groups[1].Value
    Pass 'Submit aceptado' "JobID $submittedJobId"

    # ---------- 18. Verificacion posterior ----------
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $state = 'UNKNOWN'
    $allRunning = $false
    do {
        $detailJob = Get-FlinkJson "/jobs/$submittedJobId"
        $state = [string]$detailJob.state
        $vertices = @($detailJob.vertices | Where-Object { $_ })
        $allRunning = ($state -ceq 'RUNNING' -and $vertices.Count -gt 0 -and
            @($vertices | Where-Object { $_.status -cne 'RUNNING' }).Count -eq 0)
        if ($allRunning -or $state -in $terminalStates) { break }
        Start-Sleep -Seconds 3
    } while ((Get-Date) -lt $deadline)

    if ($state -in $terminalStates) {
        Write-SubmitRecord 'SUBMIT_FAILED_AFTER_ACCEPT' "Estado final $state tras el submit." $submittedJobId
        throw "Job $submittedJobId termino en estado $state."
    }
    if (-not $allRunning) {
        Write-SubmitRecord 'SUBMIT_ACCEPTED_NOT_RUNNING' "Estado $state al vencer el limite; no se reenvia." $submittedJobId
        throw "Job $submittedJobId aceptado, pero no RUNNING dentro del limite (estado $state)."
    }
    $final = Get-JobSnapshot
    if ($final.Expected.Count -ne 1 -or $final.Expected[0].jid -cne $submittedJobId -or $final.Foreign.Count) {
        Write-SubmitRecord 'SUBMIT_RUNNING' 'RUNNING, pero se detectaron jobs activos adicionales.' $submittedJobId
        throw 'Unicidad no verificada: hay jobs activos adicionales.'
    }
    Pass 'Job RUNNING' "$submittedJobId, todos los vertices RUNNING, unico activo"
    $checkpoints = Get-FlinkJson "/jobs/$submittedJobId/checkpoints"
    $completed = [int]$checkpoints.counts.completed
    $failedCheckpoints = [int]$checkpoints.counts.failed
    Write-SubmitRecord 'SUBMIT_RUNNING' ("Checkpoints completados {0}, fallidos {1} al registrar." -f $completed, $failedCheckpoints) $submittedJobId

    Write-Host "`n===== RESULTADO DEL SUBMIT =====" -ForegroundColor Green
    Write-Host "Submit aceptado: SI ($submittedJobId)"
    Write-Host 'RUNNING: SI'
    if ($completed -gt 0) {
        Write-Host "Checkpoints completados: $completed (fallidos: $failedCheckpoints)"
    } else {
        Write-Host "Checkpoint exitoso: PENDIENTE DE VERIFICAR (completados 0, fallidos $failedCheckpoints)"
    }
    Write-Host 'RUNNING no equivale a validar el procesamiento integral del pipeline.'
}
catch {
    $failed = $true
    Write-Host "[BLOQUEO] $($_.Exception.Message)" -ForegroundColor Red
    Write-Host "Controles superados: $($script:passed.Count)"
    if ($Mode -eq 'Submit' -and $script:lockHeld -and -not $script:recorded) {
        $message = $_.Exception.Message
        try {
            if ($submittedJobId) {
                # JobID conocido: la procedencia es verificable en la proxima ejecucion.
                $result = 'SUBMIT_ACCEPTED_NOT_RUNNING'
            } elseif ($script:submitAttempted) {
                $result = 'SUBMIT_AMBIGUOUS'
            } else {
                $result = 'ABORTED_BEFORE_SUBMIT'
            }
            Write-SubmitRecord $result $message $submittedJobId
        }
        catch { Write-Host "ADVERTENCIA: no se pudo escribir el registro operativo: $($_.Exception.Message)" -ForegroundColor Yellow }
    }
}
finally {
    # Eliminar exclusivamente la copia temporal propia y solo si ya no puede ser necesaria.
    if ($tempCreated -and $script:tempPath -cmatch '^/tmp/capstone-submit-[0-9a-f]{16}-[0-9a-f]{32}\.jar$') {
        if (Test-TempRemovable $script:submitAttempted $script:submitConfirmed) {
            docker exec --user 0 $jm.Id rm -f -- $script:tempPath
            if ($LASTEXITCODE -ne 0) {
                Write-Host "ADVERTENCIA: no se pudo eliminar la copia temporal $($script:tempPath)" -ForegroundColor Yellow
            } else {
                Write-Host 'Copia temporal: ELIMINADA'
            }
        } else {
            Write-Host "Copia temporal CONSERVADA por resultado incierto: $($script:tempPath)" -ForegroundColor Yellow
        }
    }
    # Liberar el mutex no confirma que el comando remoto haya terminado.
    if ($lock) { Exit-SubmitLock $lock }
}
if ($failed) { exit 1 }
