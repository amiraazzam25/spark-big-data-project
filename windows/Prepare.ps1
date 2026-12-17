# Run once after extracting the runtimes and installing requirements.txt.
$ErrorActionPreference = 'Stop'
$runtime = Join-Path $env:LOCALAPPDATA 'QuakeSpark'
$condaEnv = Join-Path $env:USERPROFILE 'anaconda3\envs\spark-big-data'
$compiler = Join-Path $condaEnv 'Library\bin\javac.exe'
$spark = Join-Path $condaEnv 'Lib\site-packages\pyspark\jars'
foreach ($required in @($compiler, $spark, "$runtime\nifi-1.28.1\conf\nifi.properties", "$runtime\kafka_2.13-3.9.1\libs", "$runtime\jdk-11*\bin\java.exe")) {
    if (-not (Test-Path -Path $required)) { throw "Missing $required. See docs/AMR_YASSER.md." }
}
foreach ($name in 'bin','jars','inbox','archive','checkpoints','kafka-logs') {
    New-Item -ItemType Directory -Path (Join-Path $runtime $name) -Force | Out-Null
}
$packages = @{
    'org/apache/commons/commons-pool2/2.6.2/commons-pool2-2.6.2.jar' = '689091759A3A4D8DA3BE38480E3DF3FBCB3C3C9D81811D40CB64C56AE62E68F7'
    'org/apache/kafka/kafka-clients/2.8.1/kafka-clients-2.8.1.jar' = 'AE5A9DC793AF827B2A33F734018AE5BD6F29493085C2903063D3ECB8826CC0C1'
    'org/apache/spark/spark-sql-kafka-0-10_2.12/3.2.4/spark-sql-kafka-0-10_2.12-3.2.4.jar' = 'C06E2E8A362C866511E2460F03AF473900CD9A1E3362C5901FB8FE9291DDF6F5'
    'org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.2.4/spark-token-provider-kafka-0-10_2.12-3.2.4.jar' = 'D76007D8331E73976E93010536FE9AC4CC0522286C347894A791CA85FAD42254'
}
foreach ($key in $packages.Keys) {
    $jar = Join-Path "$runtime\jars" (Split-Path -Leaf $key)
    if (-not (Test-Path -LiteralPath $jar)) {
        Invoke-WebRequest -Uri "https://repo.maven.apache.org/maven2/$key" -OutFile "$jar.part" -UseBasicParsing
        if ((Get-FileHash -LiteralPath "$jar.part" -Algorithm SHA256).Hash -ne $packages[$key]) {
            throw "Download failed verification for $key"
        }
        Move-Item -LiteralPath "$jar.part" -Destination $jar
    }
    if ((Get-FileHash -LiteralPath $jar -Algorithm SHA256).Hash -ne $packages[$key]) {
        throw "Unexpected file hash for $jar"
    }
}
& $compiler --release 11 -encoding UTF-8 -cp "$spark\*" -d "$runtime\bin" "$PSScriptRoot\WindowsFS.java" "$PSScriptRoot\LocalBroker.java"
if ($LASTEXITCODE -ne 0) { throw 'Compiling the Windows helpers failed.' }
Write-Host 'Verified four connector JARs and compiled the Java 11 helpers. Run Live.cmd or Demo.cmd.'
