# DATA ENGINEERING - CAPSTONE REALTIME
# Inspect: lectura del estado remoto existente, sin Terraform ni cambios.
# Deploy: primer despliegue modular, despues de Start-CapstoneBootstrap.ps1.
# No inicia ni detiene Docker, no borra estados, no migra backends.
# El apply usa el plan guardado y el override exacto generado por tflocal.
# -ApplyTool tflocal: aplica ESE MISMO plan auditado con la invocacion literal
# "tflocal apply <plan>" (retira el override auditado porque tflocal lo regenera,
# inyecta el bucket del backend solo durante el apply y restaura ambos con hash).
[CmdletBinding()]
param(
    [ValidateSet('Inspect','Deploy')][string]$Mode = 'Inspect',
    [ValidateSet('terraform','tflocal')][string]$ApplyTool = 'terraform',
    [ValidatePattern('^[a-z0-9][a-z0-9_-]*$')]
    [string]$ProjectName = 'data-engineering-capstone-realtime',
    [ValidateRange(1024,65535)][int]$LocalStackPort = 4566,
    [ValidateRange(1024,65535)][int]$PostgresHostPort = 5433,
    [ValidateRange(1024,65535)][int]$FlinkUiPort = 8081,
    [ValidatePattern('^([A-Fa-f0-9]{64})?$')][string]$ExpectedStateHash = ''
)
$ErrorActionPreference = 'Stop'
# El codigo 2 de terraform plan -detailed-exitcode no es un error nativo.
$PSNativeCommandUseErrorActionPreference = $false
$repo = Split-Path -Parent $PSScriptRoot
$root = Join-Path $repo 'terraform\environments\local'
$python = Join-Path $repo '.venv\Scripts\python.exe'
$initializer = Join-Path $PSScriptRoot 'Initialize-CapstoneSession.ps1'
$endpoint = "http://127.0.0.1:$LocalStackPort"
$bucket = 'data-engineering-tfstate-local'
$key = 'local/terraform.tfstate'
$work = Join-Path $env:LOCALAPPDATA "DataEngineering\capstone-runs\$ProjectName"
$bootstrap = Join-Path $work 'bootstrap.tfstate'
$backend = Join-Path $root 'backend.tf'
$override = Join-Path $root 'localstack_providers_override.tf'

# Lista explicita para no autorizar un recurso diferente por tener el mismo total.
$expected = @(
    'module.identity.aws_iam_policy.audit_readonly',
    'module.identity.aws_iam_policy.data_processing_s3',
    'module.identity.aws_iam_role.audit_readonly',
    'module.identity.aws_iam_role.data_processing_execution',
    'module.identity.aws_iam_role_policy_attachment.audit_readonly',
    'module.identity.aws_iam_role_policy_attachment.data_processing_s3',
    'module.kinesis.aws_cloudwatch_log_group.firehose',
    'module.kinesis.aws_cloudwatch_log_stream.firehose',
    'module.kinesis.aws_cloudwatch_metric_alarm.read_throughput_exceeded',
    'module.kinesis.aws_cloudwatch_metric_alarm.write_throughput_exceeded',
    'module.kinesis.aws_iam_role.firehose',
    'module.kinesis.aws_iam_role_policy.firehose',
    'module.kinesis.aws_kinesis_firehose_delivery_stream.ingestion',
    'module.kinesis.aws_kinesis_stream.ingestion',
    'module.network.aws_route_table.private',
    'module.network.aws_route_table_association.private_a',
    'module.network.aws_route_table_association.private_b',
    'module.network.aws_subnet.private_a',
    'module.network.aws_subnet.private_b',
    'module.network.aws_vpc.main',
    'module.network.aws_vpc_endpoint.s3',
    'module.storage.aws_s3_bucket.data_lake',
    'module.storage.aws_s3_bucket_public_access_block.data_lake',
    'module.storage.aws_s3_bucket_server_side_encryption_configuration.data_lake',
    'module.storage.aws_s3_bucket_versioning.data_lake'
)
function Assert-Native([string]$Message,[int]$Code) {
    if ($Code -ne 0) { throw "$Message (codigo $Code)." }
}
function Assert-Addresses([string[]]$Actual) {
    if ($Actual.Count -ne $expected.Count -or
        @(Compare-Object -ReferenceObject $expected -DifferenceObject $Actual).Count -ne 0) {
        throw 'Direcciones de recursos diferentes de las autorizadas.'
    }
}
function Get-Sha([string]$Path) {
    (Get-FileHash -LiteralPath $Path -Algorithm SHA256).Hash
}
function Assert-Session {
    if ($env:COMPOSE_PROJECT_NAME -ne $ProjectName -or
        $env:AWS_ACCESS_KEY_ID -cne 'test' -or $env:AWS_SECRET_ACCESS_KEY -cne 'test' -or
        $env:TF_WORKSPACE -ne 'default' -or $env:S3_HOSTNAME -ne '127.0.0.1') {
        throw 'Sesion local incorrecta.'
    }
    foreach ($name in @('AWS_ENDPOINT_URL','S3_ENDPOINT','STS_ENDPOINT','MWAA_ENDPOINT',
        'TF_VAR_localstack_endpoint','KINESIS_ENDPOINT_URL')) {
        if ([Environment]::GetEnvironmentVariable($name,'Process') -ne $endpoint) {
            throw "Endpoint incorrecto: $name"
        }
    }
    if (@(Get-ChildItem Env: | Where-Object {
        $_.Name -match '^(TF_CLI_ARGS($|_)|TF_REATTACH_PROVIDERS$)' -and $_.Value
    }).Count) { throw 'Argumentos Terraform heredados inesperados.' }
}
function Assert-Lab {
    $context = docker context show
    Assert-Native 'Consulta de contexto Docker fallida' $LASTEXITCODE
    if ($context -ne 'desktop-linux') { throw 'Contexto Docker incorrecto.' }
    $container = "$ProjectName-localstack-1"
    $labelsJson = docker inspect --format '{{json .Config.Labels}}' $container
    Assert-Native 'Consulta de etiquetas Docker fallida' $LASTEXITCODE

    $labels = ($labelsJson -join "`n") | ConvertFrom-Json
    $label = $labels.'com.docker.compose.project'
    if ($label -ne $ProjectName) { throw 'Proyecto Docker incorrecto.' }
    $health = docker inspect --format '{{.State.Health.Status}}' $container
    Assert-Native 'Healthcheck no disponible' $LASTEXITCODE
    if ($health -ne 'healthy') { throw 'LocalStack no saludable.' }
    $binding = @(docker port $container 4566/tcp)
    Assert-Native 'Consulta de puerto fallida' $LASTEXITCODE
    if ($binding.Count -ne 1 -or $binding[0] -ne "127.0.0.1:$LocalStackPort") {
        throw 'Puerto LocalStack incorrecto.'
    }
    $mountJson = docker inspect --format '{{json .Mounts}}' $container
    Assert-Native 'Consulta de volumen fallida' $LASTEXITCODE
    $mounts = @(($mountJson -join "`n") | ConvertFrom-Json | Where-Object {
        $_.Type -eq 'volume' -and $_.Name -eq "${ProjectName}_localstack_data" -and
        $_.Destination -eq '/var/lib/localstack'
    })
    if ($mounts.Count -ne 1) { throw 'Volumen LocalStack incorrecto.' }
    Write-Host "LocalStack: HEALTHY | $endpoint"
}
function Assert-Metadata([string]$Data) {
    $meta = Get-Content -LiteralPath (Join-Path $Data 'terraform.tfstate') -Raw | ConvertFrom-Json
    $c = $meta.backend.config
    if ($meta.backend.type -ne 's3' -or $c.bucket -ne $bucket -or $c.key -ne $key -or
        $c.region -ne 'us-east-1' -or $c.encrypt -ne $true -or $c.use_lockfile -ne $true -or
        $c.use_path_style -ne $true) { throw 'Metadata S3 incorrecta.' }
    foreach ($service in @('s3','sts','iam')) {
        if ($c.endpoints.$service -ne $endpoint) { throw "Endpoint backend incorrecto: $service" }
    }
    foreach ($property in $c.endpoints.PSObject.Properties) {
        if ($property.Value -and $property.Value -ne $endpoint) { throw 'Endpoint backend externo.' }
    }
    Write-Host 'Metadata S3: VALIDADA'
}
function Assert-Override([string]$Path) {
    $text = [System.IO.File]::ReadAllText($Path)
    $urls = @([regex]::Matches($text,'https?://[^"\s]+') | ForEach-Object { $_.Value })
    if (-not $urls.Count -or @($urls | Where-Object { $_ -cne $endpoint }).Count) {
        throw 'Override sin endpoints o con endpoints no autorizados.'
    }
    foreach ($service in @('s3','sts','iam','ec2','kinesis','firehose','cloudwatch','(?:logs|cloudwatchlog|cloudwatchlogs)')) {
        $pattern = '(?m)^\s*' + $service + '\s*=\s*"' + [regex]::Escape($endpoint) + '"\s*$'
        if ($text -notmatch $pattern) { throw "Endpoint ausente: $service" }
    }
    foreach ($pair in @(@{Name='bucket';Value=$bucket},@{Name='key';Value=$key})) {
        $pattern = '(?m)^\s*' + $pair.Name + '\s*=\s*"([^"]+)"'
        $matchesFound = [regex]::Matches($text,$pattern)
        if ($matchesFound.Count -ne 1 -or $matchesFound[0].Groups[1].Value -cne $pair.Value) {
            throw "Valor incorrecto en override: $($pair.Name)"
        }
    }
    foreach ($setting in @('encrypt','use_lockfile','use_path_style')) {
        if ($text -notmatch "(?m)^\s*$setting\s*=\s*true\s*$") { throw "Override sin $setting" }
    }
    Write-Host "Override: 8/8 servicios | $($urls.Count) URLs | 0 externas"
}

# API local: no se imprime el contenido del estado ni credenciales.
# Inspect comprueba estado y huella; Deploy exige backend inicialmente sin historial y luego
# guarda un respaldo exacto del estado aplicado en un directorio privado nuevo.
$api = @'
import hashlib
import json
import sys
from pathlib import Path
import boto3
from botocore.config import Config

endpoint, bucket, key, phase, expected_hash, backup, expected_json = sys.argv[1:]
expected = set(expected_json.split(','))

def client(service):
    return boto3.client(service, endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(s3={'addressing_style':'path'}, proxies={}, connect_timeout=5,
                      read_timeout=20, retries={'max_attempts':1}))

def require(condition, message):
    if not condition:
        raise RuntimeError(message)

def firehose_names():
    service = client('firehose')
    seen = set()
    args = {}
    while True:
        page = service.list_delivery_streams(**args)
        names = page['DeliveryStreamNames']
        for name in names:
            require(name not in seen, 'Paginacion Firehose duplicada')
            seen.add(name)
        if not page['HasMoreDeliveryStreams']:
            return seen
        require(bool(names), 'Paginacion Firehose sin avance')
        args['ExclusiveStartDeliveryStreamName'] = names[-1]

s3 = client('s3')
require(client('sts').get_caller_identity()['Account'] == '000000000000',
        'Cuenta emulada distinta de la esperada')
require(s3.get_bucket_versioning(Bucket=bucket).get('Status') == 'Enabled',
        'Versionado backend incorrecto')
rules = s3.get_bucket_encryption(Bucket=bucket)['ServerSideEncryptionConfiguration']['Rules']
require(any(r['ApplyServerSideEncryptionByDefault']['SSEAlgorithm'] == 'AES256' for r in rules),
        'Cifrado backend incorrecto')
block = s3.get_public_access_block(Bucket=bucket)['PublicAccessBlockConfiguration']
require(all(block.get(k) is True for k in ('BlockPublicAcls','IgnorePublicAcls',
        'BlockPublicPolicy','RestrictPublicBuckets')), 'Bloqueo publico backend incorrecto')
buckets = {item['Name'] for item in s3.list_buckets()['Buckets']}
if phase in ('empty', 'preapply'):
    require(buckets == {bucket}, 'Inventario S3 no corresponde a bootstrap nuevo')
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket):
        require(not page.get('Contents'), 'Backend contiene objetos')
    for page in s3.get_paginator('list_object_versions').paginate(Bucket=bucket):
        history = page.get('Versions', []) + page.get('DeleteMarkers', [])
        # El plan con locking S3 puede dejar versiones historicas de la llave .tflock.
        # Antes del primer plan exigimos cero historial; antes del apply solo
        # permitimos historial de esa llave, nunca un lock activo ni estado previo.
        require(not history or (phase == 'preapply' and
                all(item['Key'] == key + '.tflock' for item in history)),
                'Backend con historial de estado o de objetos no autorizados')
    require(not any(page.get('StreamNames') for page in client('kinesis').get_paginator('list_streams').paginate()),
            'Kinesis contiene recursos')
    require(not firehose_names(), 'Firehose contiene recursos')
    require(not any(page.get('TableNames') for page in client('dynamodb').get_paginator('list_tables').paginate()),
            'DynamoDB contiene recursos')
    # Los servicios pueden incluir recursos predeterminados. Se buscan los nombres del proyecto.
    ec2 = client('ec2')
    require(not ec2.describe_vpcs(Filters=[{'Name':'tag:Project','Values':['data-engineering']}])['Vpcs'],
            'VPC del proyecto preexistente')
    iam = client('iam')
    role_names = {'local-audit-readonly-role','local-data-processing-execution-role',
                  'data-engineering-local-firehose-role'}
    for page in iam.get_paginator('list_roles').paginate():
        require(not (role_names & {r['RoleName'] for r in page['Roles']}), 'Roles del proyecto preexistentes')
    for page in iam.get_paginator('list_policies').paginate(Scope='Local'):
        require(not ({'local-data-audit-readonly-policy','local-data-processing-s3-policy'} &
                     {p['PolicyName'] for p in page['Policies']}), 'Politicas del proyecto preexistentes')
    require(not client('logs').describe_log_groups(logGroupNamePrefix='/aws/kinesisfirehose/data-engineering-local')['logGroups'],
            'Logs del proyecto preexistentes')
    require(not client('cloudwatch').describe_alarms(AlarmNamePrefix='data-engineering-local-kinesis-')['MetricAlarms'],
            'Alarmas del proyecto preexistentes')
    print('Backend sin estado ni bloqueo activo; recursos del proyecto consultados: AUSENTES')
else:
    require(buckets == {bucket,'lakehouse'}, 'Inventario S3 inesperado')
    with_body = s3.get_object(Bucket=bucket, Key=key)['Body']
    try:
        raw = with_body.read()
    finally:
        with_body.close()
    digest = hashlib.sha256(raw).hexdigest().upper()
    if expected_hash != '-':
        require(digest == expected_hash.upper(), 'Estado remoto distinto de la huella esperada')
    state = json.loads(raw)
    require(bool(state.get('lineage')) and state.get('serial',0) > 0, 'Estado invalido')
    managed = [r for r in state['resources'] if r['mode'] == 'managed']
    addresses = [r['module'] + '.' + r['type'] + '.' + r['name'] for r in managed]
    require(len(addresses) == len(expected) and set(addresses) == expected and
            all(len(r['instances']) == 1 for r in managed), 'Recursos distintos de los esperados')
    outputs = {k:v['value'] for k,v in state['outputs'].items()}
    require(outputs['localstack_endpoint'] == endpoint and outputs['aws_region'] == 'us-east-1' and
            outputs['data_bucket_name'] == 'lakehouse' and outputs['shard_count'] == 2 and
            outputs['retention_hours'] == 24, 'Outputs inesperados')
    stream = client('kinesis').describe_stream_summary(StreamName=outputs['stream_name'])['StreamDescriptionSummary']
    require(stream['StreamStatus'] == 'ACTIVE' and stream['OpenShardCount'] == 2 and
            stream['RetentionPeriodHours'] == 24, 'Kinesis no coincide con lo esperado')
    delivery = client('firehose').describe_delivery_stream(DeliveryStreamName=outputs['firehose_name'])['DeliveryStreamDescription']
    require(delivery['DeliveryStreamStatus'] == 'ACTIVE' and delivery['DeliveryStreamType'] == 'KinesisStreamAsSource' and
            delivery['Source']['KinesisStreamSourceDescription']['KinesisStreamARN'] == stream['StreamARN'], 'Firehose incorrecto')
    dest = delivery['Destinations']
    require(len(dest) == 1, 'Cantidad de destinos Firehose incorrecta')
    target = dest[0]['ExtendedS3DestinationDescription']
    require(target['BucketARN'] == 'arn:aws:s3:::lakehouse' and target['Prefix'].startswith('bronze/ingesta/'),
            'Destino Bronze incorrecto')
    if backup != '-':
        path = Path(backup)
        with path.open('xb') as file:
            file.write(raw)
        require(hashlib.sha256(path.read_bytes()).hexdigest().upper() == digest, 'Respaldo corrupto')
        print('Respaldo privado: INTEGRIDAD OK')
    print(f'Recursos administrados: {len(addresses)}/25 | Serial: {state["serial"]}')
    print('SHA256 estado remoto: ' + digest)
    print('Kinesis y Firehose: ACTIVE | Destino Bronze: OK')
'@

# No se usa JSON como argumento: PowerShell 5.1 puede modificar comillas al
# invocar procesos nativos. Se pasa la lista de direcciones como CSV sin espacios.
function Invoke-LocalApi([string]$Phase,[string]$Hash = '-',[string]$Backup = '-') {
    if (-not $Hash) { $Hash = '-' }
    $api | & $python - $endpoint $bucket $key $Phase $Hash $Backup ($expected -join ',')
    Assert-Native "Control API $Phase fallido" $LASTEXITCODE
}

Push-Location $repo
try {
    foreach ($path in @($initializer,$python,$backend,$bootstrap,(Join-Path $root '.terraform.lock.hcl'))) {
        if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { throw "Archivo requerido ausente: $path" }
    }
    # Reusar el inicializador versionado. No altera politicas ni archivos .env.
    & $initializer -ProjectName $ProjectName -LocalStackPort $LocalStackPort `
        -PostgresHostPort $PostgresHostPort -FlinkUiPort $FlinkUiPort
    Assert-Session
    Assert-Lab
    if (Test-Path -LiteralPath $override) { throw 'Override preexistente. Revisar sin modificar.' }
    $boot = Get-Content -LiteralPath $bootstrap -Raw | ConvertFrom-Json
    $bootExpected = @('aws_s3_bucket.terraform_state','aws_s3_bucket_versioning.terraform_state',
        'aws_s3_bucket_server_side_encryption_configuration.terraform_state','aws_s3_bucket_public_access_block.terraform_state')
    $bootManaged = @($boot.resources | Where-Object { $_.mode -eq 'managed' })
    $bootAddresses = @($bootManaged | ForEach-Object { "$($_.type).$($_.name)" })
    if (-not $boot.lineage -or $boot.serial -le 0 -or $bootAddresses.Count -ne 4 -or
        @(Compare-Object -ReferenceObject $bootExpected -DifferenceObject $bootAddresses).Count) {
        throw 'Estado bootstrap no valido.'
    }
    foreach ($r in $bootManaged) {
        if (@($r.instances).Count -ne 1 -or $r.instances[0].attributes.bucket -ne $bucket) {
            throw 'Instancia bootstrap incorrecta.'
        }
    }
    Write-Host 'Bootstrap externo: 4/4'

    if ($Mode -eq 'Inspect') {
        Write-Host "`n===== INSPECCION DEL DESPLIEGUE EXISTENTE =====" -ForegroundColor Cyan
        Invoke-LocalApi 'existing' $ExpectedStateHash
        Write-Host 'Terraform: NO EJECUTADO | Apply: NO EJECUTADO'
        Write-Host 'INSPECCION MODULAR: COMPLETADA' -ForegroundColor Green
        return
    }

    # El modo Deploy nunca recupera automaticamente un intento anterior.
    if ($ExpectedStateHash) { throw 'ExpectedStateHash solo se admite con Inspect.' }
    foreach ($cmd in @('terraform','tflocal')) {
        if (-not (Get-Command $cmd -ErrorAction SilentlyContinue)) { throw "Comando ausente: $cmd" }
    }
    $otherRuns = @(Get-ChildItem -LiteralPath $work -Force | Where-Object {
        $_.Name -like 'modular-*' -or $_.Name -like 'terraform-local-*' -or $_.Name -eq 'backend.generated.hcl'
    })
    if ($otherRuns.Count) { throw 'Artefactos modulares preexistentes. No reutilizar ni eliminar.' }
    if (Test-Path -LiteralPath (Join-Path $root 'terraform.tfstate')) { throw 'Estado inesperado en el root.' }
    $extraVars = @(Get-ChildItem Env: | Where-Object {
        $_.Name -like 'TF_VAR_*' -and $_.Name -ne 'TF_VAR_localstack_endpoint'
    })
    if ($extraVars.Count) { throw 'Variables Terraform heredadas no autorizadas.' }
    $varFiles = @(Get-ChildItem -LiteralPath $root -File -Force | Where-Object {
        $_.Name -in @('terraform.tfvars','terraform.tfvars.json') -or $_.Name -like '*.auto.tfvars' -or $_.Name -like '*.auto.tfvars.json'
    })
    if ($varFiles.Count) { throw 'Archivos tfvars automaticos no autorizados.' }
    $otherOverrides = @(Get-ChildItem -LiteralPath $root -File -Force | Where-Object {
        $_.Name -in @('override.tf','override.tf.json') -or $_.Name -like '*_override.tf' -or $_.Name -like '*_override.tf.json'
    })
    if ($otherOverrides.Count) { throw 'Overrides adicionales no autorizados.' }

    # ============================================================
    # AUDITORIA DE VARIABLES TFLOCAL Y ENDPOINTS HEREDADOS
    # ============================================================

    # Variables autorizadas con valores estrictamente controlados.
    $allowedEndpointVars = @{
        'S3_ENDPOINT'                = $endpoint
        'STS_ENDPOINT'               = $endpoint
        'MWAA_ENDPOINT'              = $endpoint
        'TF_VAR_localstack_endpoint' = $endpoint
        'AWS_USE_DUALSTACK_ENDPOINT' = 'false'
        'AWS_USE_FIPS_ENDPOINT'      = 'false'
    }

    foreach ($name in $allowedEndpointVars.Keys) {

        $actual = [Environment]::GetEnvironmentVariable(
            $name, 'Process'
        )

        if ($actual -cne $allowedEndpointVars[$name]) {
            throw "Configuracion no autorizada: $name"
        }
    }

    # Rechazar configuraciones adicionales del wrapper.
    $wrapperVars = @(
        'TF_CMD',
        'USE_EXEC',
        'SKIP_ALIASES',
        'LS_PROVIDERS_FILE',
        'ADDITIONAL_TF_OVERRIDE_LOCATIONS',
        'TF_UNPROXIED_CMDS',
        'CUSTOMIZE_ACCESS_KEY',
        'LOCALSTACK_HOSTNAME',
        'EDGE_PORT'
    )

    $unsafe = @(Get-ChildItem Env: | Where-Object {
        ($_.Name -in $wrapperVars -and $_.Value) -or
        ($_.Name -like '*_ENDPOINT' -and
        -not $allowedEndpointVars.ContainsKey($_.Name) -and
        $_.Value)
    })

    if ($unsafe.Count) {

        $names = ($unsafe | ForEach-Object {
            $_.Name
        }) -join ', '

        throw "Configuracion tflocal heredada no autorizada: $names"
    }

    Write-Host 'Variables tflocal autorizadas: 6/6'
    Write-Host 'Configuraciones heredadas no autorizadas: 0'

    Invoke-LocalApi 'empty'

    $run = Join-Path $work ('modular-automation-' + [guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $run | Out-Null
    $data = Join-Path $run 'terraform-data'
    $config = Join-Path $run 'backend.generated.hcl'
    $plan = Join-Path $run 'modular.tfplan'
    $audit = Join-Path $run 'modular-override-audited.txt'
    $originalBackup = Join-Path $run 'backend.original.tf.bak'
    $stateBackup = Join-Path $run 'modular-applied.tfstate'
    $original = [System.IO.File]::ReadAllBytes($backend)
    $backendHash = Get-Sha $backend
    [System.IO.File]::WriteAllBytes($originalBackup,$original)
    if ((Get-Sha $originalBackup) -ne $backendHash) { throw 'Respaldo backend incorrecto.' }
    $text = [System.IO.File]::ReadAllText($backend)
    $pattern = '(?m)^(\s*backend\s+"s3"\s*\{)'
    if ([regex]::Matches($text,$pattern).Count -ne 1 -or
        $text -match '(?m)^\s*(bucket|region)\s*=') { throw 'Backend parcial inesperado.' }
    $hcl = @"
bucket = "$bucket"
region = "us-east-1"

endpoints = {
  s3  = "$endpoint"
  sts = "$endpoint"
  iam = "$endpoint"
}
"@
    [System.IO.File]::WriteAllText($config,$hcl,[System.Text.UTF8Encoding]::new($false))
    Write-Host "Directorio privado de ejecucion: $run"
    $previousData = $env:TF_DATA_DIR
    $previousDry = $env:DRY_RUN
    Push-Location $root
    try {
        $env:TF_DATA_DIR = $data
        # tflocal necesita conocer el bucket antes de interpretar -backend-config.
        # Restaurar inmediatamente los bytes originales, aun si el wrapper falla.
        try {
            $replacement = '$1' + "`r`n" + "    bucket = `"$bucket`"`r`n" + '    region = "us-east-1"'
            $temporary = [regex]::Replace($text,$pattern,$replacement)
            [System.IO.File]::WriteAllText($backend,$temporary,[System.Text.UTF8Encoding]::new($false))
            $env:DRY_RUN = '1'
            Write-Host "`n===== TFLOCAL DRY RUN =====" -ForegroundColor Cyan
            tflocal plan -input=false -no-color
            Assert-Native 'Generacion override fallida' $LASTEXITCODE
        }
        finally {
            [System.IO.File]::WriteAllBytes($backend,$original)
            Remove-Item Env:DRY_RUN -ErrorAction SilentlyContinue
        }
        if ((Get-Sha $backend) -ne $backendHash) { throw 'Backend original no restaurado.' }
        if (-not (Test-Path -LiteralPath $override -PathType Leaf)) { throw 'Override no generado.' }
        Assert-Override $override
        Copy-Item -LiteralPath $override -Destination $audit
        $overrideHash = Get-Sha $audit
        if ((Get-Sha $override) -ne $overrideHash) { throw 'Respaldo de override incorrecto.' }

        Write-Host "`n===== INIT CON OVERRIDE AUDITADO =====" -ForegroundColor Cyan
        terraform init -input=false -no-color -lockfile=readonly "-backend-config=$config"
        Assert-Native 'Init modular fallido' $LASTEXITCODE
        Assert-Metadata $data
        terraform validate -no-color
        Assert-Native 'Terraform validate fallido' $LASTEXITCODE

        Write-Host "`n===== PLAN MODULAR =====" -ForegroundColor Cyan
        terraform plan -input=false -no-color -lock-timeout=60s "-var=localstack_endpoint=$endpoint" `
            '-var=aws_region=us-east-1' "-out=$plan"
        Assert-Native 'Plan modular fallido' $LASTEXITCODE
        $json = terraform show -json $plan
        Assert-Native 'Lectura del plan fallida' $LASTEXITCODE
        $doc = ($json -join "`n") | ConvertFrom-Json
        $changes = @($doc.resource_changes | Where-Object { $_.mode -eq 'managed' })
        if (@($changes | Where-Object { ($_.change.actions -join ',') -ne 'create' }).Count) {
            throw 'Plan contiene operaciones no autorizadas.'
        }
        Assert-Addresses @($changes | ForEach-Object { $_.address })
        $stream = @($changes | Where-Object { $_.address -eq 'module.kinesis.aws_kinesis_stream.ingestion' })[0].change.after
        $storage = @($changes | Where-Object { $_.address -eq 'module.storage.aws_s3_bucket.data_lake' })[0].change.after
        $firehose = @($changes | Where-Object { $_.address -eq 'module.kinesis.aws_kinesis_firehose_delivery_stream.ingestion' })[0].change.after
        if ($stream.name -ne 'data-engineering-local-stream' -or $stream.shard_count -ne 2 -or
            $stream.retention_period -ne 24 -or $storage.bucket -ne 'lakehouse' -or
            $firehose.name -ne 'data-engineering-local-firehose' -or $firehose.destination -ne 'extended_s3') {
            throw 'Configuracion planificada distinta del contrato local.'
        }
        $planHash = Get-Sha $plan
        Write-Host "Plan auditado: 25 CREATE, 0 UPDATE, 0 DELETE | SHA256: $planHash"
        # Revalidar identidad del laboratorio y artefactos antes de aplicar.
        Assert-Session
        Assert-Lab
        Assert-Metadata $data
        Invoke-LocalApi 'preapply'
        if ((Get-Sha $backend) -ne $backendHash -or (Get-Sha $override) -ne $overrideHash -or
            (Get-Sha $plan) -ne $planHash) { throw 'Artefactos auditados modificados.' }

        Write-Host "`n===== APPLY DEL PLAN AUDITADO ($ApplyTool) =====" -ForegroundColor Cyan
        if ($ApplyTool -eq 'tflocal') {
            # tflocal aborta si ya existe un override y, con backend parcial, crearia
            # el bucket por defecto tf-test-state: retirar el override auditado e
            # inyectar el bucket solo durante el apply. El plan guardado conserva la
            # configuracion y el backend con los que fue auditado.
            Remove-Item -LiteralPath $override
            $applyCode = -1
            try {
                $temporary = [regex]::Replace($text,$pattern,$replacement)
                [System.IO.File]::WriteAllText($backend,$temporary,[System.Text.UTF8Encoding]::new($false))
                Remove-Item Env:DRY_RUN -ErrorAction SilentlyContinue
                Write-Host "Comando: tflocal apply -input=false -no-color -lock-timeout=60s $plan"
                Write-Host "Plan SHA256 antes del apply: $(Get-Sha $plan)"
                tflocal apply -input=false -no-color -lock-timeout=60s $plan
                $applyCode = $LASTEXITCODE
            }
            finally { [System.IO.File]::WriteAllBytes($backend,$original) }
            if ((Get-Sha $backend) -ne $backendHash) { throw 'Backend original no restaurado tras tflocal apply.' }
            if ((Get-Sha $plan) -ne $planHash) { throw 'Plan auditado modificado durante tflocal apply.' }
            Write-Host "tflocal apply: codigo $applyCode | override temporal de tflocal retirado: $(-not (Test-Path -LiteralPath $override))"
            Assert-Native 'Apply incompleto; conservar artefactos y no repetir automaticamente' $applyCode
            # El plan de idempotencia usa el override auditado, no el regenerado.
            if (Test-Path -LiteralPath $override) { throw 'tflocal dejo un override sin retirar.' }
            Copy-Item -LiteralPath $audit -Destination $override
            if ((Get-Sha $override) -ne $overrideHash) { throw 'Override auditado no restaurado.' }
        }
        else {
            terraform apply -input=false -no-color -lock-timeout=60s $plan
            Assert-Native 'Apply incompleto; conservar artefactos y no repetir automaticamente' $LASTEXITCODE
        }
        $addresses = @(terraform state list)
        Assert-Native 'Lectura del estado remoto fallida' $LASTEXITCODE
        Assert-Addresses @($addresses | Where-Object { $_ -notmatch '(^|\.)data\.' })
        Invoke-LocalApi 'existing' '-' $stateBackup

        Write-Host "`n===== IDEMPOTENCIA =====" -ForegroundColor Cyan
        terraform plan -input=false -no-color -refresh=true -detailed-exitcode -lock-timeout=60s `
            "-var=localstack_endpoint=$endpoint" '-var=aws_region=us-east-1'
        $code = $LASTEXITCODE
        if ($code -eq 2) { throw 'Idempotencia: cambios detectados. No aplicar.' }
        Assert-Native 'Plan de idempotencia fallido' $code
        Write-Host 'IDEMPOTENCIA: VALIDADA (0 cambios)'
        Invoke-LocalApi 'existing' (Get-Sha $stateBackup)
        Write-Host 'Estado remoto y respaldo: CONSISTENTES'
    }
    finally {
        [System.IO.File]::WriteAllBytes($backend,$original)
        if (Test-Path -LiteralPath $override) { Remove-Item -LiteralPath $override }
        [Environment]::SetEnvironmentVariable('TF_DATA_DIR',$previousData,'Process')
        [Environment]::SetEnvironmentVariable('DRY_RUN',$previousDry,'Process')
        Pop-Location
        if ((Get-Sha $backend) -ne $backendHash) { throw 'Integridad backend comprometida.' }
        Write-Host 'Backend original: INTEGRO | Override temporal: RETIRADO'
    }
    Write-Host "`n===== RESULTADO FINAL =====" -ForegroundColor Green
    Write-Host 'Despliegue: 25/25 | Plan auditado aplicado | Idempotencia: OK'
    Write-Host "Artefactos privados: $run"
    Write-Host 'DESPLIEGUE MODULAR AUTOMATIZADO: COMPLETADO'
}
finally {
    Pop-Location
}
