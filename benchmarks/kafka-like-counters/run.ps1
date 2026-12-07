param(
    [ValidateSet('smoke','full','burst','extra')][string]$Phase = 'smoke',
    [string]$JMeterHome,
    [string]$Results,
    [string]$Project,
    [ValidateSet(500,1000)][int]$Peak = 500,
    [int]$NoteStart = 710001,
    [switch]$SkipBuild
)
$ErrorActionPreference = 'Stop'
if (-not $env:JAVA_HOME) { $env:JAVA_HOME = 'E:/JDK-21' }
if (-not $JMeterHome) {
    $JMeterHome = Join-Path $PSScriptRoot '../redis-counters/.tools/apache-jmeter-5.6.3'
}
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
if (-not $Results) { $Results = Join-Path $PSScriptRoot "results/$stamp-$Phase" }
if (-not $Project) { $Project = "zhiguang-like-bench-$stamp" }
if ($Project -notmatch '^zhiguang-like-bench-[a-z0-9-]+$') {
    throw 'Choose an isolated Compose project name beginning with zhiguang-like-bench-.'
}
$work = Join-Path $PSScriptRoot '.work'
if (-not $SkipBuild) {
    python -m pip install --disable-pip-version-check --target "$work/deps" -r "$PSScriptRoot/requirements.txt"
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
    python "$PSScriptRoot/prepare.py"
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
    $settings = Join-Path $PSScriptRoot '../../zhiguang_be/docker/maven-settings.xml'
    mvn -B -ntp -s $settings -f "$work/backend/pom.xml" '-Dmaven.test.skip=true' package
    if ($LASTEXITCODE) { exit $LASTEXITCODE }
    Copy-Item "$work/backend/target/zhiguang-1.0-SNAPSHOT.jar" "$work/app.jar"
}
python "$PSScriptRoot/run.py" --phase $Phase --jmeter-home $JMeterHome --results $Results --project $Project --peak $Peak --note-start $NoteStart
exit $LASTEXITCODE
