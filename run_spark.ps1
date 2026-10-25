$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "C:\hadoop\bin;" + $env:PATH
$env:PYSPARK_PYTHON = "$PSScriptRoot\.venv\Scripts\python.exe"
$env:PYSPARK_DRIVER_PYTHON = "$PSScriptRoot\.venv\Scripts\python.exe"
& "$PSScriptRoot\.venv\Scripts\python.exe" $args
