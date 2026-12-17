$ErrorActionPreference = 'Stop'
$projetVisualisation = Split-Path -Parent $PSScriptRoot
Set-Location $projetVisualisation
$dependancesVisualisation = Join-Path $projetVisualisation 'donnees_dependances_visualisation'
if (Test-Path -LiteralPath $dependancesVisualisation) {
    $env:PYTHONPATH = "$dependancesVisualisation;$env:PYTHONPATH"
}
python -m streamlit run visualisation/application.py --server.address 127.0.0.1 --server.port 8502
