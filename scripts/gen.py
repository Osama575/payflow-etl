"""Regenerate the synthetic landing data. Run this the day you demo."""
import _env

_env.bootstrap()
raise SystemExit(_env.run(_env.py("tools/generate_data.py"), clean=False))
