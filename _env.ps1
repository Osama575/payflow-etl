# Shared environment for PayFlow scripts. Dot-sourced by gen.ps1 / demo.ps1 / test.ps1.
# Resolves paths relative to this file's folder, so the scripts work from anywhere.
Set-Location $PSScriptRoot

$env:JAVA_HOME   = 'C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot'
$env:HADOOP_HOME = 'C:\hadoop'
$env:PATH        = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:PATH"
$env:SPARK_LOCAL_IP = '127.0.0.1'

$script:PF_PY = Join-Path $PSScriptRoot '.venv311\Scripts\python.exe'  # Python 3.11 venv
$env:PYSPARK_PYTHON        = $script:PF_PY
$env:PYSPARK_DRIVER_PYTHON = $script:PF_PY
$env:PYTHONPATH = 'src'

# Regex of benign JVM/Ivy/Windows-shutdown noise to hide for a clean demo. Real
# errors (Python tracebacks, "Error", "Exception:") do NOT match, so they still show.
$script:PF_NOISE = 'ShutdownHookManager|Failed to delete|deleteRecursively|^\s+at (org\.apache|scala|java|jdk)|incubator|Ivy Default|jars for the packages|added as a dependency|resolving dependencies|^:: |confs:|found (io\.delta|org\.antlr)|(io\.delta|org\.antlr)#|from central in \[default\]|resolution report|modules in use|artifact|retrieving|\|\||^\s*-----|Using Spark|Setting default log level|adjust logging level|The process with PID|could not be terminated|^Reason: (The|There)|spark-submit-parent|^\[Stage'

# Run a python command and filter the benign noise, preserving order + real output.
function Invoke-PFClean([string[]]$PyArgs) {
    & $script:PF_PY @PyArgs 2>&1 | Where-Object { "$_" -notmatch $script:PF_NOISE }
}
