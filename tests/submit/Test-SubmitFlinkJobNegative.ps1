# DATA ENGINEERING - CAPSTONE REALTIME
# Pruebas negativas de scripts/Submit-CapstoneFlinkJob.ps1 (solo modo Plan y validaciones).
# Cada caso corre en un powershell.exe 5.1 hijo: la sesion no contamina la consola.
# No inicia servicios, no ejecuta Terraform ni submits. Usa un proyecto de prueba que
# debe NO existir; si existe cualquier recurso suyo, la prueba se detiene sin ejecutar.
# Uso: powershell -NoProfile -ExecutionPolicy Bypass -File tests\submit\Test-SubmitFlinkJobNegative.ps1
[CmdletBinding()]
param(
    [ValidatePattern('^[a-z0-9][a-z0-9_-]*$')]
    [string]$AbsentProject = 'data-engineering-capstone-selftest-absent',
    [ValidateRange(1024,65535)][int]$LocalStackPort = 4590,
    [ValidateRange(1024,65535)][int]$PostgresHostPort = 5490,
    [ValidateRange(1024,65535)][int]$FlinkUiPort = 8090
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$submit = Join-Path $repo 'scripts\Submit-CapstoneFlinkJob.ps1'
$init = Join-Path $repo 'scripts\Initialize-CapstoneSession.ps1'
$runs = Join-Path $env:LOCALAPPDATA 'DataEngineering\capstone-runs'
$lab = "-ProjectName $AbsentProject -LocalStackPort $LocalStackPort -PostgresHostPort $PostgresHostPort -FlinkUiPort $FlinkUiPort"
$initArgs = $lab
$hex = '0123456789abcdef0123456789abcdef'

# ---------- Precondiciones: el proyecto de prueba no debe existir ----------
$containers = @(docker ps -aq --filter "label=com.docker.compose.project=$AbsentProject")
if ($LASTEXITCODE -ne 0) { throw 'Docker no disponible.' }
$volumes = @(docker volume ls -q --filter "name=$AbsentProject")
if ($containers.Count -or $volumes.Count -or (Test-Path -LiteralPath (Join-Path $runs $AbsentProject))) {
    throw "El proyecto de prueba $AbsentProject tiene recursos. No se ejecutan las pruebas."
}
foreach ($port in @($LocalStackPort,$PostgresHostPort,$FlinkUiPort)) {
    if (Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue) {
        throw "Puerto de prueba ocupado: $port"
    }
}

function Get-Snapshot {
    # Estado y creacion, no el texto de Status ("Up N minutes" cambia con el tiempo en
    # laboratorios activos): detecta arranques, detenciones y recreaciones.
    $c = (docker ps -a --format '{{.ID}} {{.State}} {{.CreatedAt}}' | Sort-Object) -join ';'
    $v = (docker volume ls -q | Sort-Object) -join ';'
    $r = ''
    if (Test-Path -LiteralPath $runs) {
        $r = (Get-ChildItem -LiteralPath $runs -Recurse -Force |
            ForEach-Object { "$($_.FullName)|$($_.LastWriteTimeUtc.Ticks)" }) -join ';'
    }
    return "$c#$v#$r"
}

# Session=$true: se inicializa la sesion del proyecto de prueba en el proceso hijo.
# Binding=$true: rechazo esperado en la validacion de parametros (se invoca con -File).
$cases = @(
    @{ Id='N01'; Name='Modo invalido'; Binding=$true; Argv=@('-Mode','Foo') },
    @{ Id='N02'; Name='Proyecto con formato invalido'; Binding=$true; Argv=@('-ProjectName','Bad Name') },
    @{ Id='N03'; Name='Puerto fuera de rango'; Binding=$true; Argv=@('-LocalStackPort','80') },
    @{ Id='N04'; Name='Timeout fuera de rango'; Binding=$true; Argv=@('-TimeoutSeconds','5') },
    @{ Id='N05'; Name='Plan + Build'; Args="-Mode Plan -Build $lab"; Expect='Build solo se admite con Submit' },
    @{ Id='N06'; Name='Build sin Mode (Plan por defecto)'; Args="-Build $lab"; Expect='Build solo se admite con Submit' },
    @{ Id='N07'; Name='Proyecto historico capstone-final'; Args='-ProjectName data-engineering-capstone-final'; Expect='Proyecto historico protegido' },
    @{ Id='N08'; Name='Proyecto historico pre05'; Args='-ProjectName data-engineering-pre05'; Expect='Proyecto historico protegido' },
    @{ Id='N09'; Name='Puertos duplicados'; Args="-ProjectName $AbsentProject -LocalStackPort $LocalStackPort -PostgresHostPort $LocalStackPort -FlinkUiPort $FlinkUiPort"; Expect='puertos publicados deben ser distintos' },
    @{ Id='N10'; Name='Checkpoint con traversal'; Args="$lab -RestoreFromCheckpoint /opt/flink/checkpoints/../../etc/passwd"; Expect='Ruta de checkpoint no autorizada' },
    @{ Id='N11'; Name='Checkpoint fuera del directorio'; Args="$lab -RestoreFromCheckpoint /tmp/$hex/chk-1"; Expect='Ruta de checkpoint no autorizada' },
    @{ Id='N12'; Name='Checkpoint con barra final'; Args="$lab -RestoreFromCheckpoint /opt/flink/checkpoints/$hex/chk-1/"; Expect='Ruta de checkpoint no autorizada' },
    @{ Id='N13'; Name='Checkpoint con doble barra'; Args="$lab -RestoreFromCheckpoint /opt/flink/checkpoints//$hex/chk-1"; Expect='Ruta de checkpoint no autorizada' },
    @{ Id='N14'; Name='Checkpoint con barras invertidas'; Args="$lab -RestoreFromCheckpoint \opt\flink\checkpoints\$hex\chk-1"; Expect='Ruta de checkpoint no autorizada' },
    @{ Id='N15'; Name='Checkpoint chk-0 y jobId en mayusculas'; Args="$lab -RestoreFromCheckpoint /opt/flink/checkpoints/$($hex.ToUpper())/chk-0"; Expect='Ruta de checkpoint no autorizada' },
    @{ Id='N16'; Name='Checkpoint relativo'; Args="$lab -RestoreFromCheckpoint $hex/chk-1"; Expect='Ruta de checkpoint no autorizada' },
    @{ Id='N17'; Name='Plan sin sesion inicializada'; Args=$lab; Expect='Sesion de otro laboratorio' },
    @{ Id='N18'; Name='Sesion con puerto Flink distinto'; Session=$true; Args="-ProjectName $AbsentProject -LocalStackPort $LocalStackPort -PostgresHostPort $PostgresHostPort -FlinkUiPort $($FlinkUiPort + 1)"; Expect='Puerto de sesion distinto del parametro: FLINK_UI_PORT' },
    @{ Id='N19'; Name='Plan con sesion y laboratorio inexistente'; Session=$true; Args=$lab; Expect='Servicio localstack: se esperaba exactamente 1 contenedor del proyecto; encontrados 0' },
    @{ Id='N20'; Name='Plan con checkpoint de formato valido'; Session=$true; Args="$lab -RestoreFromCheckpoint /opt/flink/checkpoints/$hex/chk-7"; Expect='Servicio localstack: se esperaba exactamente 1 contenedor del proyecto; encontrados 0' }
)

$before = Get-Snapshot
$results = foreach ($case in $cases) {
    $ErrorActionPreference = 'Continue'
    if ($case.Binding) {
        $output = & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $submit @($case.Argv) 2>&1 | ForEach-Object { [string]$_ }
    } else {
        $command = ''
        if ($case.Session) { $command += "& '$init' $initArgs | Out-Null; " }
        $command += "& '$submit' $($case.Args); exit `$LASTEXITCODE"
        $output = & powershell.exe -NoProfile -ExecutionPolicy Bypass -Command $command 2>&1 | ForEach-Object { [string]$_ }
    }
    $code = $LASTEXITCODE
    $ErrorActionPreference = 'Stop'
    $text = $output -join "`n"
    if ($case.Binding) {
        $ok = ($code -ne 0) -and ($text -notmatch 'SIMULACION|SUBMIT FLINK') -and ($text -match 'validar|validate')
    } else {
        $ok = ($code -ne 0) -and $text.Contains($case.Expect)
    }
    $evidence = @($output | Where-Object { $_ -match '\[BLOQUEO\]|validar|validate' } | Select-Object -First 1)
    [pscustomobject]@{
        Id = $case.Id
        Caso = $case.Name
        Exit = $code
        Resultado = $(if ($ok) { 'PASA' } else { 'FALLA' })
        Controles = (@($output | Where-Object { $_ -match '^Controles superados' }) -join '')
        Evidencia = $(if ($evidence.Count) { $evidence[0].Trim() } else { '' })
    }
}
$after = Get-Snapshot
$results | Format-Table -AutoSize -Wrap | Out-String -Width 220
$unchanged = ($before -ceq $after)
Write-Host "Docker y capstone-runs sin cambios: $unchanged"
$failedCases = @($results | Where-Object { $_.Resultado -ne 'PASA' })
Write-Host "Resultado: $($results.Count - $failedCases.Count)/$($results.Count) PASA"
if ($failedCases.Count -or -not $unchanged) { exit 1 }
