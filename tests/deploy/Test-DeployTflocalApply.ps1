# Prueba estatica (sin ejecutar el script, sin Docker, sin Terraform ni red) de la
# opcion -ApplyTool tflocal de scripts/Deploy-CapstoneInfrastructure.ps1.
# Usa el parser de PowerShell 5.1 y controla que el camino tflocal conserve los
# controles del apply auditado. Uso:
#   powershell -NoProfile -ExecutionPolicy Bypass -File tests\deploy\Test-DeployTflocalApply.ps1
param([string]$ScriptPath = '')
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$path = if ($ScriptPath) { $ScriptPath } else { Join-Path $repo 'scripts\Deploy-CapstoneInfrastructure.ps1' }
$tokens = $null; $errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($path,[ref]$tokens,[ref]$errors)
$source = [System.IO.File]::ReadAllText($path)
$results = New-Object System.Collections.Generic.List[object]
function Check([string]$Name,[bool]$Ok) { $results.Add([pscustomobject]@{ Caso = $Name; Ok = $Ok }) }

Check 'sin errores de parser (PowerShell 5.1)' ($errors.Count -eq 0)

$param = @($ast.ParamBlock.Parameters | Where-Object { $_.Name.VariablePath.UserPath -eq 'ApplyTool' })
Check 'parametro ApplyTool declarado una vez' ($param.Count -eq 1)
if ($param.Count -eq 1) {
    $set = @($param[0].Attributes | Where-Object { $_.TypeName.Name -eq 'ValidateSet' })
    $values = @($set | ForEach-Object { $_.PositionalArguments | ForEach-Object { $_.Value } })
    Check 'ValidateSet exacto terraform/tflocal' (($values -join ',') -eq 'terraform,tflocal')
    Check 'valor por defecto terraform (comportamiento previo intacto)' ($param[0].DefaultValue.Value -eq 'terraform')
}

$ifs = @($ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.IfStatementAst] -and
    $n.Clauses[0].Item1.Extent.Text -eq "`$ApplyTool -eq 'tflocal'" }, $true))
Check 'una sola rama condicional por ApplyTool' ($ifs.Count -eq 1)
if ($ifs.Count -eq 1) {
    $branch = $ifs[0].Clauses[0].Item2.Extent.Text
    $other = $ifs[0].ElseClause.Extent.Text
    $ordered = @(
        'Remove-Item -LiteralPath $override',
        'tflocal apply -input=false -no-color -lock-timeout=60s $plan',
        'finally { [System.IO.File]::WriteAllBytes($backend,$original) }',
        "(Get-Sha `$backend) -ne `$backendHash",
        "(Get-Sha `$plan) -ne `$planHash",
        'Assert-Native',
        'Copy-Item -LiteralPath $audit -Destination $override',
        "(Get-Sha `$override) -ne `$overrideHash"
    )
    $positions = @($ordered | ForEach-Object { $branch.IndexOf($_) })
    Check 'rama tflocal contiene todos los controles' (-not ($positions -contains -1))
    $sorted = @($positions | Sort-Object)
    Check 'controles en orden: retiro, apply, restauracion, hashes, override auditado' (($positions -join ',') -eq ($sorted -join ','))
    Check 'tflocal aplica el plan guardado (no replanifica)' ($branch -match 'tflocal apply [^\r\n]*\$plan\s*$' -or $branch -match 'tflocal apply [^\r\n]*\$plan\r?\n')
    Check 'DRY_RUN retirado antes del apply' ($branch.IndexOf('Remove-Item Env:DRY_RUN') -ge 0 -and $branch.IndexOf('Remove-Item Env:DRY_RUN') -lt $branch.IndexOf('tflocal apply -input'))
    Check 'rama terraform sin cambios' ($other -match 'terraform apply -input=false -no-color -lock-timeout=60s \$plan')
}

# El plan auditado y los controles previos al apply siguen antes de la rama.
$applyAt = $source.IndexOf("if (`$ApplyTool -eq 'tflocal')")
foreach ($guard in @('Assert-Session','Assert-Lab','Invoke-LocalApi ''preapply''',"(Get-Sha `$plan) -ne `$planHash) { throw 'Artefactos auditados modificados.' }")) {
    $at = $source.LastIndexOf($guard, $applyAt)
    Check "control previo al apply: $guard" ($at -ge 0 -and $at -lt $applyAt)
}
Check 'el plan solo admite create (sin delete ni replace)' ($source.Contains("(`$_.change.actions -join ',') -ne 'create'"))
Check 'idempotencia posterior conservada' ($applyAt -ge 0 -and $source.IndexOf("throw 'Idempotencia: cambios detectados. No aplicar.'", $applyAt) -gt $applyAt)

$commands = @($ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.CommandAst] }, $true) |
    ForEach-Object { $_.Extent.Text })
Check 'sin destroy, -auto-approve, -lock=false ni -refresh-only' (-not @($commands | Where-Object { $_ -match '\bdestroy\b|-auto-approve|-lock=false|-refresh-only' }).Count)
Check 'sin terraform state rm/push ni force-unlock' (-not @($commands | Where-Object { $_ -match 'state\s+(rm|push)|force-unlock' }).Count)
Check 'tflocal invocado solo en el dry run y en el apply del plan' (@($commands | Where-Object { $_ -match '^tflocal\s' }).Count -eq 2)

$results | Format-Table -AutoSize | Out-String -Width 200 | Write-Host
$failed = @($results | Where-Object { -not $_.Ok }).Count
Write-Host "Resultado: $($results.Count - $failed)/$($results.Count) aprobadas"
if ($failed) { exit 1 }
exit 0
