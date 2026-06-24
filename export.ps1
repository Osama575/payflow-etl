# Run the full pipeline, then export act-by-act CSVs (healthy / incident /
# detect+recover) to data/exports/. Self-contained: regenerates data and runs
# the pipeline so the Delta lake has both the healthy (v0) and incident (v1)
# versions the exporter reads.
. "$PSScriptRoot\_env.ps1"
Invoke-PFClean @('tools\generate_data.py')      | Out-Null
Invoke-PFClean @('-m', 'payflow.local_run')     | Out-Null
Invoke-PFClean @('tools\export_acts.py')
