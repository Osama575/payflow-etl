"""Run the full pipeline, then write act-by-act CSVs to data/exports/.

Self-contained: regenerates the data and runs the pipeline so the Delta lake has
both the healthy (v0) and incident (v1) versions the exporter reads.
"""
import _env

_env.bootstrap()
_env.run(_env.py("tools/generate_data.py"), clean=False)
_env.run(_env.py("-m", "payflow.local_run"))
raise SystemExit(_env.run(_env.py("tools/export_acts.py")))
