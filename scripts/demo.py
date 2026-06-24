"""Run the pipeline end to end (Bronze -> Silver -> Gold + the FX incident)."""
import _env

_env.bootstrap()
raise SystemExit(_env.run(_env.py("-m", "payflow.local_run")))
