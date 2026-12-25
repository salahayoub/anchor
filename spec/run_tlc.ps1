# Runs the TLC configs in this folder and checks that each one passes or
# fails as it should.
#   .\run_tlc.ps1              everything
#   .\run_tlc.ps1 bug_*        only the configs that match
param(
    [string]$Filter = "*",
    [string]$Jar = "$PSScriptRoot\tla2tools.jar"
)

if (-not (Test-Path $Jar)) {
    Write-Error "$Jar not found, get it from https://github.com/tlaplus/tlaplus/releases"
    exit 1
}
$Jar = (Resolve-Path $Jar).Path

Push-Location $PSScriptRoot
$bad = 0
foreach ($cfg in Get-ChildItem "$Filter.cfg") {
    $tlc = @("-workers", "4", "-cleanup", "-deadlock", "-noGenerateSpecTE",
             "-metadir", "$env:TEMP\tlc_$($cfg.BaseName)", "-config", $cfg.Name)
    if ($cfg.BaseName -like "sim_*") {
        $tlc += "-simulate", "num=500", "-depth", "60"
    }

    $out = java -Xmx3g -XX:+UseParallelGC -cp $Jar tlc2.TLC $tlc MCAnchorElection.tla
    # 12 = invariant violated, 13 = temporal property violated
    if ($cfg.BaseName -like "bug_*") { $ok = $LASTEXITCODE -in 12, 13 }
    else { $ok = $LASTEXITCODE -eq 0 }

    if ($ok) {
        Write-Host "ok    $($cfg.BaseName)"
    } else {
        Write-Host "WRONG $($cfg.BaseName) (exit code $LASTEXITCODE)"
        $out | Write-Host
        $bad++
    }
}
Pop-Location
exit $bad
