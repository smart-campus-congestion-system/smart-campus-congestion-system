param([string]$Python="python", [switch]$CheckOnly, [switch]$BuildOnly)
$ErrorActionPreference="Stop"
Set-Location (Split-Path $PSScriptRoot)
$base=$PWD.Path
$cache="$base\.runtime"
New-Item -ItemType Directory -Force $cache | Out-Null
$env:SPARK_LOCAL_IP="127.0.0.1"
$env:CAMPUS_TIMEZONE="Asia/Jerusalem"
$env:JAVA_TOOL_OPTIONS="-XX:ActiveProcessorCount=4"
if ($env:HADOOP_HOME) { $env:Path="$env:HADOOP_HOME\bin;$env:Path" }
function Build-Module($dir,$name) {
    Push-Location $dir
    try {
        $log="$cache\$name.log"
        sbt compile test "export Test / fullClasspath" > $log
        if ($LASTEXITCODE) { throw "Build failed. See $log" }
        $line=Get-Content $log | Where-Object {$_ -match '^[A-Za-z]:\\.*\.jar'} | Select-Object -Last 1
        if (!$line) { throw "Missing classpath in $log" }
        [IO.File]::WriteAllText("$cache\$name.args",'-cp "'+$line.Replace('\','/')+'"')
    } finally { Pop-Location }
}
if ($BuildOnly) {
    Build-Module tools/kafka kafka
    Build-Module spark-streaming/SparkStreaming stream
    Build-Module bloom-prediction ml
    Build-Module integration-dashboard ui
    return
}
$run="campus_"+[Guid]::NewGuid().ToString("N").Substring(0,10)
$dir="$cache\$run"
New-Item -ItemType Directory "$dir\train","$dir\events" | Out-Null
$env:KAFKA_TOPIC=$run
$env:KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:19092"
$env:MONGODB_URI="mongodb://127.0.0.1:27017"
$env:MONGODB_DATABASE=$run
$env:MONGODB_COLLECTION="streaming_metrics"
$env:BIND_ADDRESS="127.0.0.1"
$env:STARTING_OFFSETS="earliest"
$env:BOUNDED="true"
$env:CHECKPOINT_LOCATION="$dir\checkpoint"
$env:SPARK_MASTER="local[2]"
$env:EVENT_DELAY="0"
$env:CAMPUS_DAYS="1"
$opts=@("-Xmx1500m","-Duser.timezone=$env:CAMPUS_TIMEZONE","-Dspark.ui.enabled=false")
foreach($p in "java.lang","java.lang.invoke","java.lang.reflect","java.io","java.net","java.nio","java.util","java.util.concurrent","sun.nio.ch","sun.nio.cs","sun.security.action","sun.util.calendar") {
    $opts+="--add-opens=java.base/$p=ALL-UNNAMED"
}
function Invoke-Module($name,$entry,[string[]]$arguments) {
    & java @opts "@$cache\$name.args" $entry @arguments
    if ($LASTEXITCODE) { throw "$entry failed" }
}
function Start-Module($name,$entry) {
    Start-Process java -WindowStyle Hidden -PassThru -RedirectStandardOutput "$dir\$name.out" -RedirectStandardError "$dir\$name.err" -ArgumentList "-Xmx512m @`"$cache\$name.args`" $entry"
}
function Wait-LocalPort($proc,$port) {
    foreach($i in 1..90) {
        if ($proc.HasExited) { throw "Service exited. See $dir" }
        $tcp=[Net.Sockets.TcpClient]::new()
        try { $tcp.Connect("127.0.0.1",$port); return } catch { Start-Sleep 1 } finally { $tcp.Dispose() }
    }
    throw "Timed out on $port"
}
foreach($port in 19092,19093,8501) {
    if ([Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port -contains $port) { throw "Port $port in use" }
}
foreach($set in "train","events") {
    $env:CAMPUS_DATA="$dir\$set"
    $env:CAMPUS_SEED=if ($set -eq "train") {"47"} else {"42"}
    Copy-Item data-processing/data/campus_locations.csv $env:CAMPUS_DATA
    & $Python data-processing/data_generator.py
    if ($LASTEXITCODE) { throw "Generator failed" }
}
$env:LOCATIONS_CSV="$dir\events\campus_locations.csv"
Invoke-Module ui amir.Checks @("--mongo")
Invoke-Module ml campus.SparkPredictionRunner @("$dir\train\campus_events.csv","$dir\train\campus_locations.csv","$dir\model")
$config="$dir\broker.properties"
@"
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:19093
listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://127.0.0.1:19092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs=$($dir.Replace('\','/'))/kafka
offsets.topic.replication.factor=1
num.partitions=1
log.preallocate=false
"@ | Set-Content -Encoding ascii $config
Invoke-Module kafka kafka.tools.StorageTool @("format","-t","MkU3OEVBNTcwNTJENDM2Qk","-c",$config)
$broker=Start-Module kafka "kafka.Kafka `"$config`""
$ui=$null
try {
    Wait-LocalPort $broker 19092
    & $Python data-processing/kafka_producer.py
    if ($LASTEXITCODE) { throw "Producer failed" }
    $env:MONGODB_DATABASE=$run+"_replay"
    Invoke-Module stream SmartCampusStreaming
    Invoke-Module ml campus.PublishForecasts @("$dir\model")
    $env:MONGODB_DATABASE=$run
    Invoke-Module ui amir.Checks @("--replay=10500")
    $ui=Start-Module ui amir.Dashboard
    Wait-LocalPort $ui 8501
    $url="http://127.0.0.1:8501"
    if ((Invoke-RestMethod "$url/health") -ne "ok") {throw "Health failed"}
    $html=(Invoke-WebRequest -UseBasicParsing "$url/?source=replay").Content
    $css=[IO.File]::ReadAllText("$base\integration-dashboard\src\main\resources\campus.css")
    if (!$html.Contains($css) -or ([regex]::Matches($html,'data-location=')).Count -ne 8 -or
        ([regex]::Matches($html,'Decision Tree')).Count -ne 8 -or !$html.Contains("possible_duplicates")) {throw "Missing dashboard data"}
    $one=(Invoke-WebRequest -UseBasicParsing "$url/?source=replay&facility=L05&pause=1").Content
    if (!$one.Contains("Student Services") -or !$one.Contains("<svg") -or $one.Contains("http-equiv") -or ([regex]::Matches($one,'data-location=')).Count -ne 1) {throw "Filter failed"}
    Write-Host "PASS $url/?source=replay DB $run _replay"
    if (!$CheckOnly) { Read-Host "Press Enter to stop" }
} finally {
    foreach($proc in $ui,$broker) { if ($proc -and !$proc.HasExited) { $proc.Kill() } }
}
