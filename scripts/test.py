"""Run the test suite. Extra arguments pass through to pytest (e.g. -k name)."""
import os
import sys
import _env

_env.bootstrap()
os.environ["PYTEST_DISABLE_PLUGIN_AUTOLOAD"] = "1"  # skip a broken global plugin
raise SystemExit(_env.run(_env.py("-m", "pytest", *sys.argv[1:]), clean=False))
