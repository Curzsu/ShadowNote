param(
    [ValidateSet('full', 'smoke', 'memory', 'load')][string]$Phase = 'full',
    [string]$JMeterHome = $env:JMETER_HOME,
    [string]$Results = (Join-Path $PSScriptRoot ('results/' + (Get-Date -Format 'yyyyMMdd-HHmmss'))),
    [switch]$Offline
)

$ErrorActionPreference = 'Stop'
if (-not $JMeterHome) { $JMeterHome = Join-Path $PSScriptRoot '.tools/apache-jmeter-5.6.3' }
$runnerArgs = @('--phase', $Phase, '--jmeter-home', $JMeterHome, '--results', $Results)
if ($Offline) { $runnerArgs += '--offline' }
& python -u (Join-Path $PSScriptRoot 'run.py') @runnerArgs
$runExitCode = $LASTEXITCODE
if ($runExitCode -eq 0 -and $Phase -eq 'full') {
    & python (Join-Path $PSScriptRoot 'report.py') $Results
    exit $LASTEXITCODE
}
exit $runExitCode
