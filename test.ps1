# Run the test suite (5 tests).
. "$PSScriptRoot\_env.ps1"
$env:PYTEST_DISABLE_PLUGIN_AUTOLOAD = '1'   # skip a broken global pytest plugin (not ours)
& $script:PF_PY -m pytest
