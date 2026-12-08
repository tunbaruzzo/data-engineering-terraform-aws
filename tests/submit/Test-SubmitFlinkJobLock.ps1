# DATA ENGINEERING - CAPSTONE REALTIME
# Prueba aislada de la exclusion mutua de scripts/Submit-CapstoneFlinkJob.ps1.
# Usa las funciones reales Enter-SubmitLock y Exit-SubmitLock, extraidas por AST,
# sin ejecutar el cuerpo principal del script. Mutex con nombre exclusivo de la prueba;
# no toca laboratorios, Docker ni archivos.
# Uso: powershell -NoProfile -ExecutionPolicy Bypass -File tests\submit\Test-SubmitFlinkJobLock.ps1
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$scriptPath = Join-Path $repo 'scripts\Submit-CapstoneFlinkJob.ps1'
$name = 'Global\DataEngineeringCapstoneFlinkSubmit_selftest-' + [guid]::NewGuid().ToString('N')

$worker = {
    param([string]$ScriptPath, [string]$Name, [string]$Role, [int]$Hold, [int]$Wait)
    $ErrorActionPreference = 'Stop'
    $ast = [System.Management.Automation.Language.Parser]::ParseFile($ScriptPath, [ref]$null, [ref]$null)
    $functions = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and
        $n.Name -in @('Enter-SubmitLock','Exit-SubmitLock') }, $true)
    foreach ($f in $functions) { . ([scriptblock]::Create($f.Extent.Text)) }
    try {
        $m = Enter-SubmitLock $Name $Wait
        if ($Role -eq 'abandon') {
            Start-Sleep -Seconds $Hold
            # Terminar el proceso sin liberar el mutex.
            [Environment]::Exit(0)
        }
        Start-Sleep -Seconds $Hold
        Exit-SubmitLock $m
        'ADQUIRIDO'
    }
    catch { 'RECHAZADO: ' + $_.Exception.Message }
}

function Start-Worker([string]$Role,[int]$Hold,[int]$Wait) {
    Start-Job -ScriptBlock $worker -ArgumentList $scriptPath, $name, $Role, $Hold, $Wait
}

$results = @()
try {
    # L1/L2: titular durante 6 s; un intento concurrente con espera de 2 s debe rechazarse.
    $holder = Start-Worker 'holder' 6 5
    Start-Sleep -Seconds 3
    $contender = Start-Worker 'contender' 0 2
    $null = Wait-Job $holder, $contender -Timeout 60
    $results += [pscustomobject]@{ Id='L1'; Caso='Titular adquiere'; Esperado='ADQUIRIDO'; Obtenido=[string](Receive-Job $holder) }
    $results += [pscustomobject]@{ Id='L2'; Caso='Intento concurrente'; Esperado='RECHAZADO: Otra ejecucion'; Obtenido=[string](Receive-Job $contender) }

    # L3: liberado el bloqueo, un nuevo intento lo adquiere.
    $after = Start-Worker 'after' 0 2
    $null = Wait-Job $after -Timeout 60
    $results += [pscustomobject]@{ Id='L3'; Caso='Intento posterior a la liberacion'; Esperado='ADQUIRIDO'; Obtenido=[string](Receive-Job $after) }

    # L4: el titular termina sin liberar mientras otro espera: bloqueo abandonado.
    $null = Start-Worker 'abandon' 4 5
    Start-Sleep -Seconds 3
    $waiter = Start-Worker 'waiter' 0 20
    $null = Wait-Job $waiter -Timeout 60
    $results += [pscustomobject]@{ Id='L4'; Caso='Titular termina sin liberar'; Esperado='RECHAZADO: Bloqueo abandonado'; Obtenido=[string](Receive-Job $waiter) }

    # L5: tras informar el abandono, un nuevo intento lo adquiere normalmente.
    $recover = Start-Worker 'recover' 0 2
    $null = Wait-Job $recover -Timeout 60
    $results += [pscustomobject]@{ Id='L5'; Caso='Recuperacion posterior'; Esperado='ADQUIRIDO'; Obtenido=[string](Receive-Job $recover) }
}
finally { Get-Job | Remove-Job -Force }

foreach ($r in $results) {
    $r | Add-Member -NotePropertyName Resultado -NotePropertyValue $(if ($r.Obtenido.StartsWith($r.Esperado)) { 'PASA' } else { 'FALLA' })
}
$results | Format-Table Id, Caso, Resultado, Obtenido -AutoSize -Wrap | Out-String -Width 200
$failed = @($results | Where-Object { $_.Resultado -ne 'PASA' })
Write-Host "Resultado: $($results.Count - $failed.Count)/$($results.Count) PASA"
if ($failed.Count) { exit 1 }
