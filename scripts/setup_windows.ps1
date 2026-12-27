$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

if (-not (Test-Path ".venv")) {
    py -3.11 -m venv .venv
}

$Python = Join-Path $ProjectRoot ".venv\Scripts\python.exe"
& $Python -m pip install --upgrade pip
& $Python -m pip install -e ".[dev,excel,parquet]"
& $Python -m dataflow_core validate-config "examples/pharma_sales/pipeline.yml"
& $Python -m dataflow_core validate-multi-config "examples/pharma_multi_source/pipeline.yml"
Write-Host "Environment setup completed. Run scripts/run_multi_source_demo.ps1 to execute the v0.2.0 example."
