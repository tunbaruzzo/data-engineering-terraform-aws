# DATA ENGINEERING - CAPSTONE REALTIME
# Prueba aislada del registro de intencion y del tratamiento de submits ambiguos de
# scripts/Submit-CapstoneFlinkJob.ps1. Usa las funciones reales (extraidas por AST, sin
# ejecutar el cuerpo principal) sobre un directorio temporal propio de la prueba, que se
# elimina al finalizar. Las interrupciones se simulan con registros en disco: no se
# interrumpen procesos reales.
# No toca laboratorios, Docker, Flink ni los registros reales de capstone-runs.
# Uso: powershell -NoProfile -ExecutionPolicy Bypass -File tests\submit\Test-SubmitFlinkJobAmbiguity.ps1
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$scriptPath = Join-Path $repo 'scripts\Submit-CapstoneFlinkJob.ps1'

$ast = [System.Management.Automation.Language.Parser]::ParseFile($scriptPath, [ref]$null, [ref]$null)
$wanted = @('Read-JsonFile','Test-Resolution','Get-SubmitAudit','Get-SubmitRecords','Get-UnresolvedSubmits',
    'Assert-NoUnresolvedSubmits','Test-TempRemovable','Get-TempCopyReport','Write-IntentRecord')
$functions = @($ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and
    $n.Name -in $wanted }, $true))
if ($functions.Count -ne $wanted.Count) { throw 'Funciones esperadas ausentes en el script.' }
foreach ($f in $functions) { . ([scriptblock]::Create($f.Extent.Text)) }

$base = [System.IO.Path]::GetTempPath()
$root = Join-Path $base ('capstone-submit-ambiguity-test-' + [guid]::NewGuid().ToString('N'))
$results = New-Object System.Collections.Generic.List[object]
$utf8 = New-Object System.Text.UTF8Encoding($false)
$sha = 'f5b37b098e0935dca36c0db103fd578e3a4c9787282530b40f8795f205aebe5b'
$arn = 'arn:aws:kinesis:us-east-1:000000000000:stream/test-stream'
$job = '0123456789abcdef0123456789abcdef'
$validResolution = '{"decision":"Sin job creado; copia retirada manualmente","resolvedBy":"Gabi","verified":"jobs/overview vacio; logs del JobManager sin submit","utc":"2026-12-08T12:00:00Z"}'

function Add-Result([string]$Id,[string]$Case,[bool]$Ok,[string]$Observed) {
    $results.Add([pscustomobject]@{ Id = $Id; Caso = $Case; Resultado = $(if ($Ok) { 'PASA' } else { 'FALLA' }); Observado = $Observed })
}

function New-CaseDir([string]$Id) {
    $d = Join-Path $root $Id
    New-Item -ItemType Directory -Path $d | Out-Null
    return $d
}

function Write-Json([string]$Dir,[string]$Name,[string]$Json) {
    [System.IO.File]::WriteAllText((Join-Path $Dir $Name), $Json, $utf8)
}

function New-IntentId { return [guid]::NewGuid().ToString('N') }

function Write-Intent([string]$Dir,[string]$Id,[string]$JarSha = $sha) {
    Write-Json $Dir "intent-20261208T120000000Z-$Id.json" (
        '{{"schema":2,"kind":"SUBMIT_INTENT","intentId":"{0}","project":"p","jarSha256":"{1}","streamArn":"{2}","plannedTempArtifact":"/tmp/capstone-submit-{3}-{0}.jar"}}' -f
        $Id, $JarSha, $arn, $JarSha.Substring(0,16))
    return "intent-20261208T120000000Z-$Id.json"
}

function Write-Outcome([string]$Dir,[string]$Name,[string]$Result,[string]$IntentId,[string]$JobId = '',[string]$JarSha = $sha) {
    Write-Json $Dir $Name ('{{"schema":2,"result":"{0}","intentId":"{1}","jobId":"{2}","project":"p","jarSha256":"{3}","streamArn":"{4}"}}' -f
        $Result, $IntentId, $JobId, $JarSha, $arn)
}

function Test-Blocks([string]$Dir) {
    try { Assert-NoUnresolvedSubmits $Dir; return 'SIN BLOQUEO' }
    catch { return 'BLOQUEO: ' + $_.Exception.Message }
}

try {
    New-Item -ItemType Directory -Path $root | Out-Null

    # ===== A: submits ambiguos (incluye registros sin intencion, formato anterior) =====
    $d = New-CaseDir 'A'
    $observed = Test-Blocks (Join-Path $root 'inexistente')
    Add-Result 'A1' 'Directorio de registros inexistente' ($observed -eq 'SIN BLOQUEO') $observed

    Write-Json $d 'submit-20260101T000000000Z-a2.json' "{`"result`":`"SUBMIT_RUNNING`",`"jobId`":`"$job`"}"
    $observed = Test-Blocks $d
    Add-Result 'A2' 'Solo SUBMIT_RUNNING' ($observed -eq 'SIN BLOQUEO') $observed

    Write-Json $d 'submit-20260101T000100000Z-a3.json' '{"result":"SUBMIT_AMBIGUOUS","jobId":""}'
    $observed = Test-Blocks $d
    Add-Result 'A3' 'Ambiguo sin resolucion ni job visible' ($observed -like 'BLOQUEO:*submit-20260101T000100000Z-a3.json: submit ambiguo sin resolucion*') $observed

    Write-Json $d 'resolution-submit-20260101T000100000Z-a3.json' '{"decision":"  ","resolvedBy":"Gabi","verified":"x","utc":"2026-12-08T12:00:00Z"}'
    $observed = Test-Blocks $d
    Add-Result 'A4' 'Resolucion con decision vacia' ($observed -like 'BLOQUEO:*a3.json*') $observed

    Write-Json $d 'resolution-submit-20260101T000100000Z-a3.json' '{decision: sin comillas'
    $observed = Test-Blocks $d
    Add-Result 'A5' 'Resolucion con JSON invalido' ($observed -like 'BLOQUEO:*a3.json*') $observed

    Write-Json $d 'resolution-submit-20260101T000100000Z-a3.json' $validResolution
    $observed = Test-Blocks $d
    Add-Result 'A6' 'Resolucion completa' ($observed -eq 'SIN BLOQUEO') $observed

    Write-Json $d 'submit-20260101T000200000Z-a7.json' '{"result":"SUBMIT_AMBIGUOUS","jobId":""}'
    $observed = Test-Blocks $d
    Add-Result 'A7' 'Segundo ambiguo sin resolver: solo ese bloquea' ($observed -like 'BLOQUEO:*a7.json*' -and $observed -notlike '*a3.json*') $observed

    # ===== I: intenciones y su asociacion con resultados =====
    $d = New-CaseDir 'I1'; $id = New-IntentId; $file = Write-Intent $d $id
    $observed = Test-Blocks $d
    Add-Result 'I1' 'Intencion sin resultado y sin job visible' ($observed -like "BLOQUEO:*${file}: intencion registrada sin resultado*") $observed

    $d = New-CaseDir 'I2'; $id = New-IntentId; $null = Write-Intent $d $id
    Write-Outcome $d 'submit-20261208T120100000Z-i2.json' 'SUBMIT_RUNNING' $id $job
    $audit = Get-SubmitAudit $d
    $observed = "$(Test-Blocks $d) | estado $($audit.Intents[$id].status)"
    Add-Result 'I2' 'Intencion con resultado concluyente (RUNNING)' ($observed -eq 'SIN BLOQUEO | estado CONCLUIDA_SUBMIT_RUNNING') $observed

    $d = New-CaseDir 'I3'; $id = New-IntentId; $null = Write-Intent $d $id
    Write-Outcome $d 'submit-20261208T120100000Z-i3.json' 'ABORTED_BEFORE_SUBMIT' $id
    $audit = Get-SubmitAudit $d
    $observed = "$(Test-Blocks $d) | estado $($audit.Intents[$id].status)"
    Add-Result 'I3' 'Fallo comprobado antes del comando remoto' ($observed -eq 'SIN BLOQUEO | estado CONCLUIDA_ABORTED_BEFORE_SUBMIT') $observed

    $d = New-CaseDir 'I4'; $id = New-IntentId; $null = Write-Intent $d $id
    Write-Outcome $d 'submit-20261208T120100000Z-i4.json' 'SUBMIT_AMBIGUOUS' $id
    $observed = Test-Blocks $d
    Add-Result 'I4a' 'Intencion asociada a submit ambiguo' ($observed -like 'BLOQUEO:*submit ambiguo sin resolucion (submit-20261208T120100000Z-i4.json)*') $observed
    Write-Json $d 'resolution-submit-20261208T120100000Z-i4.json' $validResolution
    $audit = Get-SubmitAudit $d
    $observed = "$(Test-Blocks $d) | estado $($audit.Intents[$id].status)"
    Add-Result 'I4b' 'Ambiguo con resolucion manual valida' ($observed -eq 'SIN BLOQUEO | estado AMBIGUO_RESUELTO') $observed

    $d = New-CaseDir 'I5'; $id = New-IntentId; $other = New-IntentId; $file = Write-Intent $d $id
    Write-Outcome $d 'submit-20261208T120100000Z-i5.json' 'SUBMIT_RUNNING' $other $job
    $observed = Test-Blocks $d
    Add-Result 'I5' 'Resultado que referencia otra intencion' ($observed -like "*${file}: intencion registrada sin resultado*" -and
        $observed -like "*intencion inexistente o invalida ($other)*") $observed

    $d = New-CaseDir 'I6'; $id = New-IntentId; $null = Write-Intent $d $id
    Write-Outcome $d 'submit-20261208T120100000Z-i6.json' 'SUBMIT_RUNNING' $id $job ('0' * 64)
    $observed = Test-Blocks $d
    Add-Result 'I6' 'Resultado inconsistente con la intencion (hash)' ($observed -like '*no coincide con la intencion*') $observed

    $d = New-CaseDir 'I7'; $id = New-IntentId
    Write-Json $d "intent-20261208T120000000Z-$id.json" '{"kind":"SUBMIT_INTENT","intentId":'
    $observed = Test-Blocks $d
    Add-Result 'I7' 'Intencion corrupta (JSON truncado)' ($observed -like '*intencion corrupta, incompleta o duplicada*') $observed

    $d = New-CaseDir 'I8'
    Write-Json $d 'submit-20261208T120100000Z-i8.json' ''
    $observed = Test-Blocks $d
    Add-Result 'I8' 'Registro de resultado vacio' ($observed -like '*registro de resultado corrupto o incompleto*') $observed

    $d = New-CaseDir 'I9'; $id = New-IntentId
    Write-Json $d "intent-20261208T120000000Z-$id.json.partial" '{"kind":"SUBMIT_INTENT"'
    $observed = Test-Blocks $d
    Add-Result 'I9' 'Intencion con escritura no finalizada (.partial)' ($observed -like '*intencion con escritura no finalizada*') $observed

    $d = New-CaseDir 'I10'; $id = New-IntentId; $null = Write-Intent $d $id
    Write-Outcome $d 'submit-20261208T120100000Z-i10a.json' 'SUBMIT_RUNNING' $id $job
    Write-Outcome $d 'submit-20261208T120200000Z-i10b.json' 'ABORTED_BEFORE_SUBMIT' $id
    $observed = Test-Blocks $d
    Add-Result 'I10' 'Dos resultados para la misma intencion' ($observed -like '*mas de un resultado para la misma intencion*') $observed

    $d = New-CaseDir 'I11'; $f1 = Write-Intent $d (New-IntentId); $f2 = Write-Intent $d (New-IntentId)
    $pending = @(Get-UnresolvedSubmits $d)
    $observed = "pendientes $($pending.Count)"
    Add-Result 'I11' 'Varias intenciones pendientes: todas informadas' ($pending.Count -eq 2 -and
        @($pending.recordFile) -contains $f1 -and @($pending.recordFile) -contains $f2) $observed

    $d = New-CaseDir 'I12'; $id = New-IntentId; $file = Write-Intent $d $id
    Write-Json $d "resolution-$file" '{"decision":"Sin job","resolvedBy":"Gabi","utc":"2026-12-08T12:00:00Z"}'
    $o1 = Test-Blocks $d
    Write-Json $d "resolution-$file" '{"decision":"Sin job","resolvedBy":"Gabi","verified":"jobs/overview","utc":"no-es-fecha"}'
    $o2 = Test-Blocks $d
    Write-Json $d "resolution-$file" $validResolution
    $o3 = Test-Blocks $d
    $audit = Get-SubmitAudit $d
    $observed = "sin verified: $($o1.Substring(0,8)) | utc invalida: $($o2.Substring(0,8)) | valida: $o3 ($($audit.Intents[$id].status))"
    Add-Result 'I12' 'Resolucion de intencion: invalidas bloquean, valida desbloquea' ($o1 -like 'BLOQUEO:*' -and $o2 -like 'BLOQUEO:*' -and
        $o3 -eq 'SIN BLOQUEO' -and $audit.Intents[$id].status -eq 'RESUELTA_MANUALMENTE') $observed

    $d = New-CaseDir 'I13'; $id = New-IntentId
    Write-Json $d "intent-20261208T120000000Z-$(New-IntentId).json" ('{{"kind":"SUBMIT_INTENT","intentId":"{0}"}}' -f $id)
    $observed = Test-Blocks $d
    Add-Result 'I13' 'Nombre de intencion distinto de su intentId' ($observed -like '*intencion corrupta, incompleta o duplicada*') $observed

    # ===== W: persistencia de la intencion =====
    $d = New-CaseDir 'W'; $id = New-IntentId; $utc = [datetime]::new(2026,12,8,12,0,0,[DateTimeKind]::Utc)
    $doc = [ordered]@{ schema = 2; kind = 'SUBMIT_INTENT'; intentId = $id; project = 'p'; jarSha256 = $sha
        streamArn = $arn; plannedTempArtifact = "/tmp/capstone-submit-$($sha.Substring(0,16))-$id.jar" }
    $path = Write-IntentRecord $d $id $utc $doc
    $read = Read-JsonFile $path
    $partials = @(Get-ChildItem -LiteralPath $d -Filter '*.partial')
    $observed = "$(Split-Path -Leaf $path) | parciales $($partials.Count) | intentId $($read.intentId -eq $id)"
    Add-Result 'W1' 'Intencion persistida, verificada y sin .partial' ((Test-Path -LiteralPath $path) -and $partials.Count -eq 0 -and
        $read.intentId -eq $id -and $read.plannedTempArtifact -eq $doc.plannedTempArtifact) $observed

    $before = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash
    $threw = $false
    try { $null = Write-IntentRecord $d $id $utc $doc } catch { $threw = $true }
    $after = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash
    $observed = "excepcion $threw | original intacto $($before -eq $after) | $(Test-Blocks $d)"
    Add-Result 'W2' 'No sobrescribe una intencion existente; el remanente bloquea' ($threw -and $before -eq $after -and
        $observed -like '*intencion con escritura no finalizada*') $observed

    $blocker = Join-Path $root 'archivo-bloqueante.txt'
    [System.IO.File]::WriteAllText($blocker, 'x', $utf8)
    $threw = $false
    try { $null = Write-IntentRecord (Join-Path $blocker 'sub') (New-IntentId) $utc $doc } catch { $threw = $true }
    Add-Result 'W3' 'Fallo de escritura del registro: lanza excepcion' $threw "excepcion $threw"

    $d = New-CaseDir 'W4'; $threw = $false
    try { $null = Write-IntentRecord $d (New-IntentId) $utc $doc } catch { $threw = $true }
    $count = @(Get-ChildItem -LiteralPath $d).Count
    Add-Result 'W4' 'Documento con intentId distinto: aborta sin escribir' ($threw -and $count -eq 0) "excepcion $threw | archivos $count"

    # ===== X: interrupciones simuladas y copias temporales =====
    $d = New-CaseDir 'X1'; $id = New-IntentId
    $doc.intentId = $id; $doc.plannedTempArtifact = "/tmp/capstone-submit-$($sha.Substring(0,16))-$id.jar"
    $null = Write-IntentRecord $d $id $utc $doc
    # Interrupcion entre la intencion y la copia: no hay resultado ni copia.
    $observed = Test-Blocks $d
    Add-Result 'X1' 'Interrupcion entre intencion y copia del JAR' ($observed -like '*intencion registrada sin resultado*') $observed

    # Interrupcion despues de iniciar flink run: intencion sin resultado y copia presente.
    $report = @(Get-TempCopyReport @($doc.plannedTempArtifact) (Get-SubmitAudit $d))
    $observed = "$(Test-Blocks $d) | copia: $($report[0].Status) | eliminable $(Test-TempRemovable $true $false)"
    Add-Result 'X2' 'Interrupcion tras iniciar el comando remoto: bloqueo y copia conservada' (
        $observed -like 'BLOQUEO:*intencion registrada sin resultado*' -and $report.Count -eq 1 -and
        $report[0].Status -like 'VINCULADA A INTENCION PENDIENTE*' -and -not (Test-TempRemovable $true $false)) $observed

    $d = New-CaseDir 'C1'; $done = New-IntentId; $null = Write-Intent $d $done
    Write-Outcome $d 'submit-20261208T120100000Z-c1.json' 'SUBMIT_RUNNING' $done $job
    $unknown = New-IntentId
    $paths = @("/tmp/capstone-submit-$($sha.Substring(0,16))-$done.jar", "/tmp/capstone-submit-$($sha.Substring(0,16))-$unknown.jar",
        '/tmp/otro-artefacto.jar', '')
    $report = @(Get-TempCopyReport $paths (Get-SubmitAudit $d))
    $observed = ($report | ForEach-Object { $_.Status }) -join ' / '
    Add-Result 'C1' 'Clasificacion de copias: concluida, sin intencion, ajenas ignoradas' ($report.Count -eq 2 -and
        $report[0].Status -like 'INTENCION CONCLUIDA_SUBMIT_RUNNING*' -and $report[1].Status -like 'SIN INTENCION REGISTRADA*') $observed

    # ===== T: regla de conservacion de la copia temporal =====
    Add-Result 'T1' 'Copia sin intento de submit: eliminable' ((Test-TempRemovable $false $false) -eq $true) "$(Test-TempRemovable $false $false)"
    Add-Result 'T2' 'Submit intentado sin confirmacion: conservar' ((Test-TempRemovable $true $false) -eq $false) "$(Test-TempRemovable $true $false)"
    Add-Result 'T3' 'Submit confirmado con JobID: eliminable' ((Test-TempRemovable $true $true) -eq $true) "$(Test-TempRemovable $true $true)"

    # ===== S: controles estaticos de orden en el cuerpo principal del script =====
    $text = [System.IO.File]::ReadAllText($scriptPath)
    $body = $text.IndexOf('# EJECUCION')
    $lockAt = $text.IndexOf('$lock = Enter-SubmitLock', $body)
    $copiesAt = $text.IndexOf("find /tmp -maxdepth 1 -type f -name 'capstone-submit-*.jar'", $body)
    $assertAt = $text.IndexOf('Assert-NoUnresolvedSubmits $script:recordDir', $body)
    $snapshotAt = $text.IndexOf('$snapshot = Get-JobSnapshot', $body)
    $planAt = $text.IndexOf("if (`$Mode -eq 'Plan') {", $snapshotAt)
    $revalAt = $text.IndexOf('El JAR cambio despues de la comprobacion inicial', $body)
    $intentAt = $text.IndexOf('Write-IntentRecord $script:recordDir', $body)
    $cpAt = $text.IndexOf("@('cp', `$jarPath", $body)
    $runAt = $text.IndexOf("'flink','run','-d'", $body)
    Add-Result 'S1' 'Control de intenciones antes de consultar jobs' ($assertAt -gt 0 -and $assertAt -lt $snapshotAt) "posiciones $assertAt < $snapshotAt"
    $finallyAt = $text.LastIndexOf('finally {')
    $guardAt = $text.IndexOf('if (Test-TempRemovable $script:submitAttempted $script:submitConfirmed)', $finallyAt)
    $removeAt = $text.IndexOf('rm -f -- $script:tempPath', $finallyAt)
    Add-Result 'S2' 'Eliminacion de la copia condicionada en finally' ($guardAt -gt 0 -and $guardAt -lt $removeAt) "posiciones $guardAt < $removeAt"
    $order = @($lockAt, $assertAt, $snapshotAt, $planAt, $revalAt, $intentAt, $cpAt, $runAt)
    $sorted = @($order | Sort-Object)
    $ok = (@($order | Where-Object { $_ -le 0 }).Count -eq 0) -and (($order -join ',') -eq ($sorted -join ','))
    Add-Result 'S3' 'Orden: mutex < intenciones < jobs < fin de Plan < revalidacion < intencion < copia < flink run' $ok ($order -join ' < ')
    Add-Result 'S4' 'Copias temporales informadas antes del bloqueo por intenciones' ($copiesAt -gt 0 -and $copiesAt -lt $assertAt) "posiciones $copiesAt < $assertAt"
}
finally {
    # Eliminar exclusivamente el directorio temporal creado por esta prueba.
    if ($root.StartsWith($base) -and (Split-Path -Leaf $root) -like 'capstone-submit-ambiguity-test-*' -and
        (Test-Path -LiteralPath $root)) {
        Remove-Item -LiteralPath $root -Recurse -Force
    }
}

$results | Format-Table Id, Caso, Resultado, Observado -AutoSize -Wrap | Out-String -Width 220
$failed = @($results | Where-Object { $_.Resultado -ne 'PASA' })
Write-Host "Directorio temporal retirado: $(-not (Test-Path -LiteralPath $root))"
Write-Host "Resultado: $($results.Count - $failed.Count)/$($results.Count) PASA"
if ($failed.Count) { exit 1 }
