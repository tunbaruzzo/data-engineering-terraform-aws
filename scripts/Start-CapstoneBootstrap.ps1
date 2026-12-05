# DATA ENGINEERING - CAPSTONE REALTIME
# Primer despliegue de un laboratorio NUEVO. No borra ni recupera recursos.
# Ejecutar desde PowerShell con .venv activa. Los estados quedan fuera de Git.
[CmdletBinding()]
param(
    [ValidatePattern('^[a-z0-9][a-z0-9_-]*$')]
    [string]$ProjectName = 'data-engineering-capstone-realtime',
    [ValidateRange(1024,65535)][int]$LocalStackPort = 4566,
    [ValidateRange(1024,65535)][int]$PostgresHostPort = 5433,
    [ValidateRange(1024,65535)][int]$FlinkUiPort = 8081
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$root = Join-Path $repo 'terraform\bootstrap\local'
$python = Join-Path $repo '.venv\Scripts\python.exe'
$bucket = 'data-engineering-tfstate-local'
$endpoint = "http://127.0.0.1:$LocalStackPort"
$work = Join-Path $env:LOCALAPPDATA "DataEngineering\capstone-runs\$ProjectName"
$state = Join-Path $work 'bootstrap.tfstate'
$data = Join-Path $work 'bootstrap-data'
$plan = Join-Path $work 'bootstrap.tfplan'
$override = Join-Path $root 'localstack_providers_override.tf'

function Assert-Native([string]$Message, [int]$Code) {
    if ($Code -ne 0) { throw "$Message (codigo $Code)." }
}

# Las consultas API usan endpoint y credenciales explicitos, sin AWS real.
$apiCheck = @'
import sys
import boto3
from botocore.config import Config
endpoint, bucket, phase = sys.argv[1:]
def client(service):
    return boto3.client(service, endpoint_url=endpoint,
        region_name='us-east-1', aws_access_key_id='test',
        aws_secret_access_key='test', config=Config(
            s3={'addressing_style': 'path'}, connect_timeout=5,
            read_timeout=20, retries={'max_attempts': 1}))
def require(condition, message):
    if not condition:
        raise RuntimeError(message)
s3 = client('s3')
buckets = [x['Name'] for x in s3.list_buckets()['Buckets']]
streams = [x for page in client('kinesis').get_paginator('list_streams').paginate()
           for x in page.get('StreamNames', [])]
deliveries = client('firehose').list_delivery_streams()['DeliveryStreamNames']
tables = [x for page in client('dynamodb').get_paginator('list_tables').paginate()
          for x in page.get('TableNames', [])]
require(not streams and not deliveries and not tables,
        'Recursos Kinesis, Firehose o DynamoDB residuales')
if phase == 'empty':
    require(not buckets, 'Se encontraron buckets en un laboratorio nuevo')
    print('S3 / Kinesis / Firehose / DynamoDB: SIN RECURSOS')
else:
    require(set(buckets) == {bucket}, 'Inventario S3 inesperado')
    require(s3.get_bucket_versioning(Bucket=bucket).get('Status') == 'Enabled',
            'Versionado incorrecto')
    rules = s3.get_bucket_encryption(Bucket=bucket)['ServerSideEncryptionConfiguration']['Rules']
    require(any(r['ApplyServerSideEncryptionByDefault']['SSEAlgorithm'] == 'AES256'
                for r in rules), 'Cifrado incorrecto')
    block = s3.get_public_access_block(Bucket=bucket)['PublicAccessBlockConfiguration']
    fields = ('BlockPublicAcls','IgnorePublicAcls','BlockPublicPolicy','RestrictPublicBuckets')
    require(all(block.get(k) is True for k in fields), 'Bloqueo publico incorrecto')
    require(not s3.list_objects_v2(Bucket=bucket).get('Contents'), 'Backend no vacio')
    versions = s3.list_object_versions(Bucket=bucket)
    require(not versions.get('Versions') and not versions.get('DeleteMarkers'),
            'Backend con historial inesperado')
    print('Bucket backend: ' + bucket)
    print('Versionado: Enabled | Cifrado: AES256 | Acceso publico bloqueado: 4/4')
    print('Objetos y versiones previas: AUSENTES')
'@

Push-Location $repo
try {
    Write-Host "`n===== CONTROL PREVIO =====" -ForegroundColor Cyan
    if ((docker context show) -ne 'desktop-linux') { throw 'Contexto Docker incorrecto.' }
    docker info --format 'Docker: {{.ServerVersion}}'
    Assert-Native 'Docker no disponible' $LASTEXITCODE
    foreach ($cmd in @('terraform','tflocal')) {
        if (-not (Get-Command $cmd -ErrorAction SilentlyContinue)) { throw "Comando no disponible: $cmd" }
    }
    foreach ($file in @($python, (Join-Path $root 'main.tf'), (Join-Path $root '.terraform.lock.hcl'), (Join-Path $PSScriptRoot 'Initialize-CapstoneSession.ps1'))) {
        if (-not (Test-Path -LiteralPath $file -PathType Leaf)) { throw "Archivo requerido ausente: $file" }
    }
    & (Join-Path $PSScriptRoot 'Initialize-CapstoneSession.ps1') `
        -ProjectName $ProjectName -LocalStackPort $LocalStackPort `
        -PostgresHostPort $PostgresHostPort -FlinkUiPort $FlinkUiPort
    if ($env:AWS_ENDPOINT_URL -ne $endpoint -or $env:AWS_ACCESS_KEY_ID -cne 'test' -or
        $env:AWS_SECRET_ACCESS_KEY -cne 'test') { throw 'Sesion local incorrecta.' }
    $unsafe = @(Get-ChildItem Env: | Where-Object {
        $_.Name -in @('TF_CMD','USE_EXEC','SKIP_ALIASES','ADDITIONAL_TF_OVERRIDE_LOCATIONS') -and $_.Value
    })
    if ($unsafe.Count) { throw 'Variables tflocal adicionales no autorizadas.' }
    if (Test-Path -LiteralPath $override) { throw 'Override preexistente. No modificarlo.' }
    if (Test-Path -LiteralPath $work) { throw 'Directorio de ejecucion existente. No reutilizar ni borrar.' }
    if (Test-Path -LiteralPath (Join-Path $root 'terraform.tfstate')) { throw 'Estado en el root. Revisar sin modificar.' }

    Write-Host "`n===== AISLAMIENTO DEL PROYECTO =====" -ForegroundColor Cyan
    $existing = @(docker ps -aq --filter "label=com.docker.compose.project=$ProjectName")
    Assert-Native 'Inventario de contenedores fallido' $LASTEXITCODE
    $names = @(docker ps -a --format '{{.Names}}')
    Assert-Native 'Inventario de nombres fallido' $LASTEXITCODE
    $volumes = @(docker volume ls --format '{{.Name}}')
    Assert-Native 'Inventario de volumenes fallido' $LASTEXITCODE
    $networks = @(docker network ls --format '{{.Name}}')
    Assert-Native 'Inventario de redes fallido' $LASTEXITCODE
    if ($existing.Count -or @($names | Where-Object { $_ -like "$ProjectName-*" }).Count -or
        @($volumes | Where-Object { $_ -like "${ProjectName}_*" }).Count -or
        @($networks | Where-Object { $_ -like "${ProjectName}_*" }).Count) {
        throw 'El proyecto ya tiene recursos Docker. No reutilizar ni eliminar.'
    }
    # Resolver Compose en memoria; nunca imprimir el JSON con secretos.
    $json = docker compose -f docker-compose.yml -p $ProjectName config --format json
    Assert-Native 'Compose config fallo' $LASTEXITCODE
    $cfg = ($json -join "`n") | ConvertFrom-Json
    $ls = $cfg.services.localstack
    $binding = @($ls.ports | Where-Object {
        $_.host_ip -eq '127.0.0.1' -and "$($_.published)" -eq "$LocalStackPort" -and $_.target -eq 4566
    })
    $mount = @($ls.volumes | Where-Object { $_.type -eq 'volume' -and $_.source -eq 'localstack_data' -and $_.target -eq '/var/lib/localstack' })
    if ($cfg.name -ne $ProjectName -or $ls.environment.PERSISTENCE -ne '0' -or
        $ls.restart -ne 'no' -or $binding.Count -ne 1 -or @($ls.ports).Count -ne 1 -or
        $mount.Count -ne 1 -or $cfg.volumes.localstack_data.name -ne "${ProjectName}_localstack_data" -or
        $cfg.volumes.postgres_data.name -ne "${ProjectName}_postgres_data" -or
        $cfg.networks.default.name -ne "${ProjectName}_default") { throw 'Compose no cumple el aislamiento esperado.' }
    Remove-Variable json,cfg,ls -ErrorAction SilentlyContinue
    # Comprobar los puertos sin abrir servicios de prueba.
    foreach ($port in @($LocalStackPort,$PostgresHostPort,$FlinkUiPort)) {
        $listeners = @(Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)
        if ($listeners.Count) { throw "Puerto ocupado: $port" }
    }
    Write-Host 'Proyecto, volumenes y red: NUEVOS'
    Write-Host 'Puertos: LIBRES'
    New-Item -ItemType Directory -Path $work | Out-Null
    Write-Host "Directorio privado: $work"

    Write-Host "`n===== INICIO LOCALSTACK =====" -ForegroundColor Cyan
    docker compose -f docker-compose.yml -p $ProjectName up -d --wait --wait-timeout 180 localstack
    Assert-Native 'Inicio LocalStack fallido' $LASTEXITCODE
    $id = docker compose -f docker-compose.yml -p $ProjectName ps -q localstack
    Assert-Native 'No se pudo identificar LocalStack' $LASTEXITCODE
    if (@($id).Count -ne 1 -or -not $id) { throw 'Identidad LocalStack inesperada.' }
    $status = docker inspect --format '{{.State.Health.Status}}' $id
    Assert-Native 'Healthcheck no disponible' $LASTEXITCODE
    if ($status -ne 'healthy') { throw 'LocalStack no saludable.' }
    $actualPort = @(docker port $id 4566/tcp)
    Assert-Native 'Puerto LocalStack no disponible' $LASTEXITCODE
    if ($actualPort.Count -ne 1 -or $actualPort[0] -ne "127.0.0.1:$LocalStackPort") { throw 'Puerto publicado incorrecto.' }
    $mountJson = docker inspect --format '{{json .Mounts}}' $id
    Assert-Native 'Volumen LocalStack no disponible' $LASTEXITCODE
    $actualMounts = @(($mountJson -join "`n") | ConvertFrom-Json | Where-Object {
        $_.Type -eq 'volume' -and $_.Name -eq "${ProjectName}_localstack_data" -and $_.Destination -eq '/var/lib/localstack'
    })
    if ($actualMounts.Count -ne 1) { throw 'Volumen efectivo incorrecto.' }
    Write-Host "LocalStack: HEALTHY | $endpoint"
    $apiCheck | & $python - $endpoint $bucket 'empty'
    Assert-Native 'Laboratorio no vacio o APIs no disponibles' $LASTEXITCODE

    Write-Host "`n===== INIT BOOTSTRAP =====" -ForegroundColor Cyan
    $env:TF_DATA_DIR = $data
    Push-Location $root
    try {
        terraform init -input=false -no-color -lockfile=readonly "-backend-config=path=$state"
        Assert-Native 'Init bootstrap fallido' $LASTEXITCODE
        $meta = Get-Content -LiteralPath (Join-Path $data 'terraform.tfstate') -Raw | ConvertFrom-Json
        if ($meta.backend.type -ne 'local' -or $meta.backend.config.path -ne $state) {
            throw 'Backend local de bootstrap incorrecto.'
        }
        Write-Host 'Metadata bootstrap: AISLADA'

        Write-Host "`n===== AUDITORIA TFLOCAL =====" -ForegroundColor Cyan
        $env:DRY_RUN = '1'
        tflocal plan -input=false -no-color "-var=localstack_endpoint=$endpoint" "-var=state_bucket_name=$bucket" '-var=aws_region=us-east-1'
        Assert-Native 'Generacion de override fallida' $LASTEXITCODE
        if (-not (Test-Path -LiteralPath $override -PathType Leaf)) { throw 'Override no generado.' }
        $raw = Get-Content -LiteralPath $override -Raw
        $urls = [regex]::Matches($raw,'https?://[^"\s]+')
        if (-not $urls.Count) { throw 'Override sin URLs.' }
        foreach ($url in $urls) {
            if ($url.Value -ne $endpoint) { throw "Override contiene un endpoint no autorizado: $($url.Value)" }
        }
        Write-Host "Endpoints auditados: $($urls.Count) | TODOS LOCALES"
        Remove-Item Env:DRY_RUN
        # Ejecutar con el override exacto auditado, sin regenerarlo entre plan y apply.
        Write-Host "`n===== PLAN BOOTSTRAP =====" -ForegroundColor Cyan
        terraform plan -input=false -no-color "-out=$plan" "-var=localstack_endpoint=$endpoint" "-var=state_bucket_name=$bucket" '-var=aws_region=us-east-1'
        Assert-Native 'Plan bootstrap fallido' $LASTEXITCODE
        $planJson = terraform show -json $plan
        Assert-Native 'Lectura del plan fallida' $LASTEXITCODE
        $doc = ($planJson -join "`n") | ConvertFrom-Json
        $expected = @('aws_s3_bucket.terraform_state','aws_s3_bucket_versioning.terraform_state',
            'aws_s3_bucket_server_side_encryption_configuration.terraform_state','aws_s3_bucket_public_access_block.terraform_state')
        $changes = @($doc.resource_changes | Where-Object { $_.mode -eq 'managed' })
        if ($changes.Count -ne $expected.Count) { throw 'Cantidad inesperada en el plan bootstrap.' }
        foreach ($change in $changes) {
            if ($change.address -notin $expected -or ($change.change.actions -join ',') -ne 'create') {
                throw 'Plan bootstrap no autorizado.'
            }
        }
        foreach ($address in $expected) {
            if (@($changes | Where-Object { $_.address -eq $address }).Count -ne 1) { throw 'Recurso esperado ausente.' }
        }
        $bucketChange = @($changes | Where-Object { $_.address -eq 'aws_s3_bucket.terraform_state' })[0]
        if ($bucketChange.change.after.bucket -ne $bucket) { throw 'Bucket previsto incorrecto.' }
        $planHash = (Get-FileHash -LiteralPath $plan -Algorithm SHA256).Hash
        Write-Host "Plan: 4 CREATE | SHA256: $planHash"
        if ((Get-FileHash -LiteralPath $plan -Algorithm SHA256).Hash -ne $planHash) { throw 'Plan modificado.' }

        Write-Host "`n===== APPLY BOOTSTRAP =====" -ForegroundColor Cyan
        terraform apply -input=false -no-color $plan
        Assert-Native 'Apply bootstrap fallido. No repetir automaticamente' $LASTEXITCODE
        $addresses = @(terraform state list)
        Assert-Native 'Lectura del estado bootstrap fallida' $LASTEXITCODE
        if ($addresses.Count -ne 4 -or @($expected | Where-Object { $_ -notin $addresses }).Count) { throw 'Estado bootstrap inesperado.' }
        if (-not (Test-Path -LiteralPath $state -PathType Leaf)) { throw 'Estado externo ausente.' }
        $stateHash = (Get-FileHash -LiteralPath $state -Algorithm SHA256).Hash
        Write-Host "Estado bootstrap: 4/4 | SHA256: $stateHash"
    }
    finally {
        Remove-Item Env:DRY_RUN -ErrorAction SilentlyContinue
        if (Test-Path -LiteralPath $override) { Remove-Item -LiteralPath $override }
        Pop-Location
    }
    $apiCheck | & $python - $endpoint $bucket 'bootstrap'
    Assert-Native 'Validacion API del backend fallida' $LASTEXITCODE
    Write-Host "`n===== RESULTADO FINAL =====" -ForegroundColor Green
    Write-Host "Proyecto: $ProjectName"
    Write-Host "Endpoint: $endpoint"
    Write-Host 'LocalStack: HEALTHY'
    Write-Host 'Bootstrap: 4/4 RECURSOS'
    Write-Host 'Backend S3: VALIDADO Y VACIO'
    Write-Host "Estado bootstrap: $state"
    Write-Host 'BOOTSTRAP LOCAL: COMPLETADO'
    Write-Host 'Infraestructura modular: TODAVIA NO DESPLEGADA'
}
finally {
    Remove-Item Env:TF_DATA_DIR -ErrorAction SilentlyContinue
    Pop-Location
}
