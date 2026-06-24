"""Print the output of each pipeline stage. Run after demo.py.

Named inspect_stages (not inspect) so it never shadows the stdlib `inspect`
module that Spark imports.
"""
import _env

_env.bootstrap()
raise SystemExit(_env.run(_env.py("tools/inspect_lake.py")))
