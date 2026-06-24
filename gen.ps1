# Regenerate the synthetic landing data - demo
# (event times are relative to "yesterday").
. "$PSScriptRoot\_env.ps1"
& $script:PF_PY tools\generate_data.py
