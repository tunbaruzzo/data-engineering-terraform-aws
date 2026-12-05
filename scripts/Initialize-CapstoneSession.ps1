# DATA ENGINEERING - CAPSTONE REALTIME
# Configura solamente el entorno del proceso PowerShell actual.
# No inicia Docker, no ejecuta Terraform y no modifica archivos .env.

[CmdletBinding()]
param(
    [ValidatePattern('^[a-z0-9][a-z0-9_-]*$')]
    [string]$ProjectName = 'data-engineering-capstone-realtime',

    [ValidateRange(1024, 65535)]
    [int]$LocalStackPort = 4566,

    [ValidateRange(1024, 65535)]
    [int]$PostgresHostPort = 5433,

    [ValidateRange(1024, 65535)]
    [int]$FlinkUiPort = 8081
)

$ErrorActionPreference = 'Stop'

# Los proyectos historicos se conservan y no se reutilizan.
if ($ProjectName -in @('data-engineering-capstone', 'data-engineering-capstone-clean', 'data-engineering-pre05')) {
    throw 'Nombre de proyecto historico no autorizado.'
}
if (@(@($LocalStackPort, $PostgresHostPort, $FlinkUiPort) | Select-Object -Unique).Count -ne 3) {
    throw 'Los tres puertos publicados deben ser distintos.'
}

# No permitir argumentos Terraform inyectados por otra sesion.
$unexpected = @(Get-ChildItem Env: | Where-Object {
    $_.Name -match '^(TF_CLI_ARGS($|_)|TF_REATTACH_PROVIDERS$)' -and $_.Value
})
if ($unexpected.Count -gt 0) {
    throw ('Variables Terraform incompatibles: ' + (($unexpected | ForEach-Object { $_.Name }) -join ', '))
}

$endpoint = "http://127.0.0.1:$LocalStackPort"

# Descartar perfiles, tokens temporales y endpoints AWS heredados.
# No se modifica el archivo de credenciales AWS ni el entorno del sistema.
$remove = @('AWS_PROFILE', 'AWS_DEFAULT_PROFILE', 'AWS_SESSION_TOKEN',
    'AWS_SECURITY_TOKEN', 'AWS_WEB_IDENTITY_TOKEN_FILE', 'AWS_ROLE_ARN',
    'AWS_ROLE_SESSION_NAME', 'AWS_ENDPOINT_URL', 'TF_DATA_DIR', 'DRY_RUN')
$remove += @(Get-ChildItem Env: | Where-Object {
    $_.Name -match '^AWS_ENDPOINT_URL_'
} | ForEach-Object { $_.Name })
foreach ($name in $remove) {
    Remove-Item -LiteralPath "Env:$name" -ErrorAction SilentlyContinue
}

# Credenciales ficticias exclusivas de LocalStack.
$env:AWS_ACCESS_KEY_ID = 'test'
$env:AWS_SECRET_ACCESS_KEY = 'test'
$env:AWS_REGION = 'us-east-1'
$env:AWS_DEFAULT_REGION = 'us-east-1'
$env:AWS_EC2_METADATA_DISABLED = 'true'
$env:AWS_IGNORE_CONFIGURED_ENDPOINT_URLS = 'false'
$env:AWS_USE_FIPS_ENDPOINT = 'false'
$env:AWS_USE_DUALSTACK_ENDPOINT = 'false'
$env:AWS_ENDPOINT_URL = $endpoint

# Endpoints especificos utilizados por terraform-local.
$env:S3_HOSTNAME = '127.0.0.1'
$env:S3_ENDPOINT = $endpoint
$env:STS_ENDPOINT = $endpoint
$env:MWAA_ENDPOINT = $endpoint
$env:TF_VAR_localstack_endpoint = $endpoint
$env:TF_WORKSPACE = 'default'

# Configuracion host para Compose y clientes Kinesis.
# Los endpoints internos de Docker siguen siendo localstack:4566.
$env:COMPOSE_PROJECT_NAME = $ProjectName
$env:LOCALSTACK_PORT = [string]$LocalStackPort
$env:POSTGRES_HOST_PORT = [string]$PostgresHostPort
$env:FLINK_UI_PORT = [string]$FlinkUiPort
$env:KINESIS_ENDPOINT_URL = $endpoint
$env:KINESIS_REGION = 'us-east-1'

Write-Host "`n===== SESION CAPSTONE LOCAL =====" -ForegroundColor Cyan
Write-Host "Proyecto: $env:COMPOSE_PROJECT_NAME"
Write-Host "Endpoint host: $env:AWS_ENDPOINT_URL"
Write-Host "Endpoint Docker: http://localstack:4566"
Write-Host "S3: $env:S3_ENDPOINT"
Write-Host "STS: $env:STS_ENDPOINT"
Write-Host "MWAA: $env:MWAA_ENDPOINT"
Write-Host "Kinesis host: $env:KINESIS_ENDPOINT_URL"
Write-Host "PostgreSQL host: $env:POSTGRES_HOST_PORT"
Write-Host "Flink UI host: $env:FLINK_UI_PORT"
Write-Host "Region: $env:AWS_REGION"
Write-Host 'Credenciales ficticias: CONFIGURADAS'
Write-Host 'TF_DATA_DIR: PENDIENTE DE ASIGNACION POR ROOT'
Write-Host 'Terraform: NO EJECUTADO'
Write-Host 'SESION LOCAL CONFIGURADA' -ForegroundColor Green