"""
Shared setup for the helper scripts in this folder.

Finds the repo root, re-runs under the project's Python 3.11 venv when it exists,
sets the Spark environment (JAVA_HOME / HADOOP_HOME on Windows, plus the Python
worker vars), and gives the scripts a small runner that hides the noisy JVM/Ivy/
shutdown output so the demo reads cleanly. Real errors are left alone.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
VENV_PY = ROOT / ".venv311" / "Scripts" / "python.exe"

# Benign JVM / Ivy / Windows-shutdown lines to hide. Python tracebacks and the
# words "Error"/"Exception" don't match, so genuine failures still show.
_NOISE = re.compile(
    r"ShutdownHookManager|Failed to delete|deleteRecursively|"
    r"^\s+at (org\.apache|scala|java|jdk)|incubator|Ivy Default|"
    r"jars for the packages|added as a dependency|resolving dependencies|"
    r"^:: |confs:|found (io\.delta|org\.antlr)|(io\.delta|org\.antlr)#|"
    r"from central in \[default\]|resolution report|modules in use|artifact|"
    r"retrieving|\|\||^\s*-----|Using Spark|Setting default log level|"
    r"adjust logging level|The process with PID|could not be terminated|"
    r"^Reason: (The|There)|spark-submit-parent|^\[Stage"
)


def bootstrap():
    """Re-run under the venv if needed, then set the environment. Call this first."""
    if VENV_PY.exists() and Path(sys.executable).resolve() != VENV_PY.resolve():
        cmd = [str(VENV_PY), os.path.abspath(sys.argv[0]), *sys.argv[1:]]
        sys.exit(subprocess.run(cmd).returncode)
    _setup_env()


def _setup_env():
    # Windows needs a JDK and Hadoop's winutils/hadoop.dll. Respect anything the
    # user already set; otherwise fall back to the usual install locations.
    if os.name == "nt":
        os.environ.setdefault(
            "JAVA_HOME", r"C:\Program Files\Eclipse Adoptium\jdk-17.0.19.10-hotspot")
        os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
        bins = [os.path.join(os.environ["JAVA_HOME"], "bin"),
                os.path.join(os.environ["HADOOP_HOME"], "bin")]
        os.environ["PATH"] = os.pathsep.join(bins + [os.environ.get("PATH", "")])

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    src = str(ROOT / "src")
    existing = os.environ.get("PYTHONPATH", "")
    os.environ["PYTHONPATH"] = os.pathsep.join([src, existing]) if existing else src


def py(*args):
    """A command that runs the current interpreter with the given arguments."""
    return [sys.executable, *args]


def run(cmd, clean=True):
    """Run a command from the repo root. With clean=True, hide the benign noise."""
    if not clean:
        return subprocess.run(cmd, cwd=ROOT).returncode
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, bufsize=1)
    for line in proc.stdout:
        if not _NOISE.search(line):
            sys.stdout.write(line)
            sys.stdout.flush()
    return proc.wait()
