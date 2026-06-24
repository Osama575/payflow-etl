# Show the output of each pipeline stage (landing -> security -> quarantine ->
# Silver -> Gold -> Delta history). Run after demo.ps1.
. "$PSScriptRoot\_env.ps1"
Invoke-PFClean @('tools\inspect_lake.py')
