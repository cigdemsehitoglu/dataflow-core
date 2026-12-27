$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

$Python = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $Python)) {
    throw "Virtual environment not found. Run scripts/setup_windows.ps1 first."
}

& $Python -m dataflow_core validate-multi-config "examples/pharma_multi_source/pipeline.yml"
& $Python -m dataflow_core run-multi "examples/pharma_multi_source/pipeline.yml"
