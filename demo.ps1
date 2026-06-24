# Run the pipeline end to end (Bronze -> Silver -> Gold + the FX incident).
. "$PSScriptRoot\_env.ps1"
Invoke-PFClean @('-m', 'payflow.local_run')
