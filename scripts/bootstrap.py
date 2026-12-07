"""Set up the project in one command: .venv, the pinned packages, the test suite and the quickstart.

    python scripts/bootstrap.py                  # create or reuse .venv, install, run the tests and the quickstart
    python scripts/bootstrap.py --no-tests       # the same without the test suite
    python scripts/bootstrap.py --python PATH    # build .venv from this interpreter (3.12 or newer)
    python scripts/bootstrap.py --recreate       # delete .venv and build it again

Steps (each prints one line with what it does and how long it took):

1. Python: the interpreter .venv is built from (the one running this script, or ``--python``) is 3.12 or
   newer and has the ``venv`` and ``ensurepip`` modules;
2. .venv: created if missing; reused if its Python runs, is 3.12 or newer and has pip; anything else stops
   with the reason and the fix (``--recreate`` deletes and rebuilds it, and only ever ``<repository>/.venv``);
3. packages: ``pip install -r requirements.txt`` and ``pip install -e ".[dev]"`` into .venv; skipped when
   requirements.txt, pyproject.toml and the venv's Python are unchanged since the last successful install and
   ``ctm`` imports from this checkout (the record is ``.venv/ctm-bootstrap.json``);
4. tests: ``python -m pytest -q`` with the venv's Python (tests that need Kafka or PostgreSQL skip when those
   are not running); left out with ``--no-tests``;
5. quickstart: ``scripts/quickstart.py`` with the venv's Python.

Standard library only; runs from any working directory and is safe to re-run. It writes only inside the
repository (``.venv``, and what pytest and Python write there anyway); pip downloads the pinned packages and
uses its own cache as usual. No admin rights are needed. On a failure it prints the failing command, the last
lines of its output and the most likely fix.

Exit status: 0 on success, 1 on a failure, 130 when interrupted.
"""

import sys

# Checked before anything else. This file avoids syntax newer than Python 3.6 so that an older
# interpreter reaches this line and prints one plain sentence instead of a traceback.
if sys.version_info < (3, 12):
    sys.exit("bootstrap needs Python 3.12 or newer to run; this is Python %d.%d. Install Python 3.12 or 3.13 "
             "(python.org) and run this script with it (on Windows: py -3.13 scripts/bootstrap.py)."
             % sys.version_info[:2])

import argparse  # noqa: E402
import hashlib  # noqa: E402
import json  # noqa: E402
import os  # noqa: E402
import shlex  # noqa: E402
import shutil  # noqa: E402
import subprocess  # noqa: E402
import time  # noqa: E402
from pathlib import Path  # noqa: E402
from typing import Callable, NamedTuple  # noqa: E402

REPO = Path(__file__).resolve().parents[1]
MIN_PYTHON = (3, 12)
STAMP_NAME = "ctm-bootstrap.json"
TAIL_LINES = 40
STEPS = 5
# prints the version first, so the version is known even when an import fails
BASE_PROBE = "import sys; print('%d.%d.%d' % sys.version_info[:3]); import venv, ensurepip"
VENV_PROBE = "import sys; print('%d.%d.%d' % sys.version_info[:3]); import pip"
CTM_PROBE = "import ctm, pytest; print(ctm.__file__)"

NETWORK_MARKERS = ("NewConnectionError", "Failed to establish a new connection", "Temporary failure in name resolution",
                   "getaddrinfo failed", "Name or service not known", "nodename nor servname",
                   "Network is unreachable", "ProxyError", "Max retries exceeded", "ConnectTimeoutError",
                   "Read timed out", "SSLError", "CERTIFICATE_VERIFY_FAILED", "No route to host")
NO_DIST_MARKERS = ("No matching distribution found", "Could not find a version that satisfies")
BUILD_MARKERS = ("Failed building wheel", "subprocess-exited-with-error", "Microsoft Visual C++",
                 "metadata-generation-failed", "error: command")
DISK_MARKERS = ("No space left on device", "[Errno 28]", "There is not enough space on the disk")
LOCK_MARKERS = ("Permission denied", "Access is denied", "[WinError 5]", "[WinError 32]",
                "being used by another process")
NO_VENV_MARKERS = ("ensurepip is not available", "No module named venv", "No module named 'venv'",
                   "No module named ensurepip", "No module named 'ensurepip'", "python3-venv")


class Result(NamedTuple):
    returncode: int
    lines: list  # combined stdout and stderr, one string per line


Runner = Callable[..., Result]


class StepFailed(Exception):
    """A step that cannot go on: what failed, the command (if any), its output and the most likely fix."""

    def __init__(self, what: str, fix: str, cmd: list | None = None, lines: list | None = None):
        super().__init__(what)
        self.what, self.fix, self.cmd, self.lines = what, fix, cmd, lines or []


def run_process(cmd: list, cwd: Path, stream: bool = False) -> Result:
    """Run ``cmd``; keep its output (stdout and stderr together) and echo it line by line if ``stream``."""
    env = dict(os.environ, PYTHONIOENCODING="utf-8", PIP_DISABLE_PIP_VERSION_CHECK="1")
    try:
        p = subprocess.Popen([str(c) for c in cmd], cwd=str(cwd), env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, text=True, encoding="utf-8",
                             errors="replace", bufsize=1)
    except OSError as e:
        return Result(127, [f"{type(e).__name__}: {e}"])
    lines = []
    with p.stdout:
        for line in p.stdout:
            line = line.rstrip("\r\n")
            lines.append(line)
            if stream:
                print(line, flush=True)
    return Result(p.wait(), lines)


# --- platform -------------------------------------------------------------------------------------------------


def venv_python_path(venv: Path, platform: str | None = None) -> Path:
    """The venv's interpreter: ``Scripts/python.exe`` on Windows, ``bin/python`` elsewhere."""
    platform = sys.platform if platform is None else platform
    return venv / "Scripts" / "python.exe" if platform.startswith("win") else venv / "bin" / "python"


def shell_command(parts: list, platform: str | None = None, env: dict | None = None) -> str:
    """A command to type at the repository root, the venv's Python spelled for the current shell.

    ``parts`` start with ``"VENV_PY"`` for the venv's interpreter; paths use ``/``. Windows PowerShell and cmd
    get backslashes; Git Bash on Windows (``MSYSTEM`` set), macOS and Linux get forward slashes."""
    platform = sys.platform if platform is None else platform
    env = os.environ if env is None else env
    win = platform.startswith("win")
    py = (".venv/Scripts/python" if win else ".venv/bin/python") if parts[0] == "VENV_PY" else parts[0]
    text = " ".join([py] + list(parts[1:]))
    if win and not env.get("MSYSTEM"):
        text = " ".join(w.replace("/", "\\") if ("/" in w and not w.startswith("http")) else w
                        for w in text.split(" "))
    return text


def show_cmd(cmd: list, platform: str | None = None) -> str:
    """A command list as one line, quoted the way the platform's shell reads it."""
    platform = sys.platform if platform is None else platform
    cmd = [str(c) for c in cmd]
    return subprocess.list2cmdline(cmd) if platform.startswith("win") else shlex.join(cmd)


def fmt_secs(s: float) -> str:
    return f"{s:.1f} s" if s < 60 else f"{int(s // 60)} min {int(s % 60):02d} s"


def parse_version(text: str) -> tuple | None:
    """``(3, 13, 5)`` from a line like ``3.13.5``; None if the line is not a version."""
    try:
        v = tuple(int(x) for x in text.strip().split("."))
    except ValueError:
        return None
    return v if len(v) == 3 else None


def vtext(v: tuple) -> str:
    return ".".join(str(x) for x in v)


# --- decisions (pure, unit-tested) ----------------------------------------------------------------------------


class VenvInfo(NamedTuple):
    exists: bool
    is_venv: bool = False          # has pyvenv.cfg
    python_found: bool = False     # the platform's interpreter file is there
    version: tuple | None = None   # None: the interpreter did not run
    has_pip: bool = False
    detail: str = ""               # what the interpreter printed when it failed


def recreate_fix() -> str:
    return "python scripts/bootstrap.py --recreate   (deletes .venv and builds it again)"


def decide_venv(info: VenvInfo, recreate: bool, running_inside: bool) -> tuple[str, str]:
    """``(action, note)`` for .venv: ``create``, ``reuse`` or ``recreate``; raises :class:`StepFailed`."""
    if not info.exists:
        return "create", "not there yet"
    if not info.is_venv:
        raise StepFailed(".venv exists but is not a virtual environment (no pyvenv.cfg), so it is left alone",
                         "move or rename the folder .venv yourself, then run python scripts/bootstrap.py again")
    if recreate:
        if running_inside:
            raise StepFailed("--recreate cannot delete the .venv whose Python is running this script",
                             "run it with a Python from outside .venv, e.g. python scripts/bootstrap.py --recreate")
        return "recreate", "--recreate"
    if not info.python_found:
        raise StepFailed(".venv has no Python for this system: it was probably made on another operating system "
                         "or copied from another machine", recreate_fix())
    if info.version is None:
        raise StepFailed(".venv's Python does not start: it was built by a Python that has since been moved, "
                         "upgraded or uninstalled" + (f" ({info.detail})" if info.detail else ""), recreate_fix())
    if info.version[:2] < MIN_PYTHON:
        raise StepFailed(f".venv was built by Python {vtext(info.version)}; the project needs 3.12 or newer",
                         recreate_fix())
    if not info.has_pip:
        raise StepFailed(".venv has no pip (an earlier creation did not finish, often because python3-venv "
                         "was missing)", "on Debian/Ubuntu first: sudo apt install python3-venv; then "
                         + recreate_fix())
    return "reuse", f"Python {vtext(info.version)}"


def file_sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else ""


def current_stamp(repo: Path, venv_version: tuple) -> dict:
    """What an install depends on: the two dependency files and the venv's Python."""
    return {"requirements.txt": file_sha(repo / "requirements.txt"),
            "pyproject.toml": file_sha(repo / "pyproject.toml"), "python": vtext(venv_version)}


def read_stamp(venv: Path) -> dict | None:
    try:
        return json.loads((venv / STAMP_NAME).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def install_needed(saved: dict | None, now: dict, ctm_file: str | None, repo: Path) -> tuple[bool, str]:
    """``(needed, reason)``: install unless the last install matches ``now`` and ctm imports from ``repo``."""
    if saved is None:
        return True, "first install into this .venv"
    if saved != now:
        changed = sorted(k for k in now if saved.get(k) != now[k])
        return True, "changed since the last install: " + ", ".join(changed)
    if not ctm_file:
        return True, "ctm or pytest does not import"
    try:
        Path(ctm_file).resolve().relative_to((repo / "src").resolve())
    except ValueError:
        return True, "ctm imports from another checkout"
    return False, "up to date"


def diagnose(step: str, lines: list, ctx: dict | None = None) -> str:
    """The most likely fix for a failed step, from its output. ``ctx``: ``xy`` (Python version), ``vpy``."""
    ctx = ctx or {}
    text = "\n".join(lines)
    xy = ctx.get("xy", "3")
    vpy = ctx.get("vpy", "python")
    if step in ("python", "venv") and any(m in text for m in NO_VENV_MARKERS):
        return (f"this Python has no working venv module. On Debian/Ubuntu: sudo apt install python{xy}-venv "
                "(then run this script again with --recreate if a broken .venv was left behind). Elsewhere, "
                "install Python from python.org, or pass another interpreter with --python PATH")
    if step in ("python", "venv", "packages") and any(m in text for m in DISK_MARKERS):
        return "the disk is full: free some space (the packages need about 1.5 GB) and run this script again"
    if step in ("venv", "packages") and any(m in text for m in LOCK_MARKERS):
        return ("a file in .venv is locked or not writable: close programs that use .venv (a running web "
                "service, demo or terminal using its Python) and run this script again; do not use sudo or an "
                "administrator shell")
    if step == "packages":
        if any(m in text for m in NETWORK_MARKERS):
            return ("pip could not reach the package index: check the internet connection (and HTTPS_PROXY if "
                    "you are behind a proxy), then run this script again")
        if any(m in text for m in NO_DIST_MARKERS):
            return (f"a pinned package has no release for Python {xy} on this system (or the package index "
                    "could not be reached). Use Python 3.13: python scripts/bootstrap.py --recreate --python "
                    "PATH-TO-PYTHON-3.13")
        if any(m in text for m in BUILD_MARKERS):
            return (f"a package had to be compiled because no ready-made wheel exists for Python {xy} here. Use "
                    "Python 3.13 (--recreate --python PATH-TO-PYTHON-3.13)")
        return "read pip's message above; after fixing the cause, run this script again"
    if step == "tests":
        if "No module named pytest" in text or "No module named 'pytest'" in text:
            return "pytest is missing from .venv: run python scripts/bootstrap.py --recreate"
        return (f"the setup is complete but some tests failed (pytest's report is above). Tests that need Kafka "
                f"or PostgreSQL skip when those are not running, so this is a real failure: run {vpy} -m pytest "
                "-q -x to see the first one")
    if step == "quickstart":
        return "the quickstart reported an error (above); .venv is set up, the tests are not affected"
    if step == "venv":
        return "read the message above; to start over: python scripts/bootstrap.py --recreate"
    return "read the message above, fix the cause and run this script again"


# --- the run --------------------------------------------------------------------------------------------------


class Bootstrap:
    def __init__(self, repo: Path, args: argparse.Namespace, runner: Runner = run_process,
                 platform: str | None = None, env: dict | None = None, running_prefix: str | None = None):
        self.repo, self.args, self.runner = repo, args, runner
        self.platform = sys.platform if platform is None else platform
        self.env = os.environ if env is None else env
        self.venv = repo / ".venv"
        self.vpy = venv_python_path(self.venv, self.platform)
        self.running_prefix = sys.prefix if running_prefix is None else running_prefix
        self.step_no = 0
        self.xy = "3"

    # output helpers
    def begin(self, what: str) -> float:
        self.step_no += 1
        print(f"[{self.step_no}/{STEPS}] {what} ...", end="", flush=True)
        return time.monotonic()

    def end(self, t0: float, result: str) -> None:
        print(f" {result} ({fmt_secs(time.monotonic() - t0)})", flush=True)

    def call(self, step: str, what: str, cmd: list, stream: bool = False) -> Result:
        r = self.runner(cmd, cwd=self.repo, stream=stream)
        if r.returncode != 0:
            raise StepFailed(what, diagnose(step, r.lines, {"xy": self.xy, "vpy": self.cmd("VENV_PY")}), cmd,
                             r.lines)
        return r

    def cmd(self, *parts: str) -> str:
        return shell_command(list(parts), self.platform, self.env)

    # steps
    def check_base(self) -> str:
        t0 = self.begin("Python to build .venv from")
        exe = self.args.python or sys.executable
        if self.args.python:
            found = shutil.which(exe) or (exe if Path(exe).is_file() else None)
            if not found:
                print(" not found", flush=True)
                raise StepFailed(f"--python {exe}: no such interpreter",
                                 "give the full path of a Python 3.12 or newer, e.g. --python "
                                 + ("C:/Python313/python.exe" if self.platform.startswith("win")
                                    else "/usr/bin/python3.13"))
            exe = found
        r = self.runner([exe, "-c", BASE_PROBE], cwd=self.repo, stream=False)
        v = parse_version(r.lines[0]) if r.lines else None
        if v is None:
            print(" failed", flush=True)
            raise StepFailed(f"{exe} did not run", "pass a working Python 3.12 or newer with --python PATH",
                             [exe, "-c", BASE_PROBE], r.lines)
        self.xy = f"{v[0]}.{v[1]}"
        if v[:2] < MIN_PYTHON:
            print(" too old", flush=True)
            raise StepFailed(f"{exe} is Python {vtext(v)}; the project needs 3.12 or newer",
                             "install Python 3.12 or 3.13 and pass it with --python PATH (Windows: py -3.13 "
                             "scripts/bootstrap.py)")
        if r.returncode != 0:
            print(" incomplete", flush=True)
            raise StepFailed(f"Python {vtext(v)} at {exe} cannot create virtual environments",
                             diagnose("python", ["No module named ensurepip"], {"xy": self.xy}),
                             [exe, "-c", BASE_PROBE], r.lines)
        self.end(t0, f"Python {vtext(v)} at {exe}")
        return exe

    def inspect_venv(self) -> VenvInfo:
        if not self.venv.exists():
            return VenvInfo(False)
        if not (self.venv / "pyvenv.cfg").is_file():
            return VenvInfo(True)
        if not self.vpy.is_file():
            return VenvInfo(True, True)
        r = self.runner([self.vpy, "-c", VENV_PROBE], cwd=self.repo, stream=False)
        v = parse_version(r.lines[0]) if r.lines else None
        if v is None:
            return VenvInfo(True, True, True, None, False, (r.lines or [""])[-1][:200])
        return VenvInfo(True, True, True, v, r.returncode == 0)

    def running_inside(self) -> bool:
        try:
            return Path(self.running_prefix).resolve() == self.venv.resolve()
        except OSError:
            return False

    def prepare_venv(self, base: str) -> tuple:
        t0 = self.begin(".venv")
        info = self.inspect_venv()
        try:
            action, note = decide_venv(info, self.args.recreate, self.running_inside())
        except StepFailed:
            print(" cannot be used", flush=True)
            raise
        if action == "reuse":
            self.end(t0, f"reused, {note}")
            return info.version
        if action == "recreate":
            try:
                shutil.rmtree(self.venv)
            except OSError as e:
                print(" not deleted", flush=True)
                raise StepFailed("could not delete .venv", diagnose("venv", [str(e)]), None, [str(e)])
        try:
            self.call("venv", "creating .venv failed", [base, "-m", "venv", self.venv])
        except StepFailed:
            print(" failed", flush=True)
            raise
        info = self.inspect_venv()
        if info.version is None or not info.has_pip:
            print(" incomplete", flush=True)
            raise StepFailed(".venv was created but its Python or pip does not work",
                             diagnose("venv", ["No module named ensurepip"] if not info.has_pip else [],
                                      {"xy": self.xy}))
        self.end(t0, ("re-created" if action == "recreate" else "created") + f", Python {vtext(info.version)}")
        return info.version

    def install(self, venv_version: tuple) -> None:
        t0 = self.begin("packages (pinned requirements, then ctm in editable mode with the dev extra)")
        now = current_stamp(self.repo, venv_version)
        r = self.runner([self.vpy, "-c", CTM_PROBE], cwd=self.repo, stream=False)
        ctm_file = r.lines[-1].strip() if r.returncode == 0 and r.lines else None
        needed, why = install_needed(read_stamp(self.venv), now, ctm_file, self.repo)
        if not needed:
            self.end(t0, "already installed, requirements unchanged; skipped")
            return
        print(f" installing ({why}; a few minutes the first time) ...", end="", flush=True)
        try:
            self.call("packages", "pip install -r requirements.txt failed",
                      [self.vpy, "-m", "pip", "install", "-r", "requirements.txt"])
            self.call("packages", "pip install -e .[dev] failed", [self.vpy, "-m", "pip", "install", "-e", ".[dev]"])
        except StepFailed:
            print(" failed", flush=True)
            raise
        (self.venv / STAMP_NAME).write_text(json.dumps(now, indent=1) + "\n", encoding="utf-8")
        self.end(t0, "installed")

    def tests(self) -> None:
        if self.args.no_tests:
            t0 = self.begin("tests")
            self.end(t0, "skipped (--no-tests)")
            return
        t0 = self.begin("tests: python -m pytest -q (tests that need Kafka or PostgreSQL skip)")
        print(flush=True)
        self.call("tests", "the test suite failed", [self.vpy, "-m", "pytest", "-q"], stream=True)
        print(f"[{self.step_no}/{STEPS}] tests passed ({fmt_secs(time.monotonic() - t0)})", flush=True)

    def quickstart(self) -> None:
        t0 = self.begin("quickstart: the matching engine on generated patients")
        print(flush=True)
        self.call("quickstart", "the quickstart failed",
                  [self.vpy, "scripts/quickstart.py", "--rows", "5", "--no-next"], stream=True)
        print(f"[{self.step_no}/{STEPS}] quickstart done ({fmt_secs(time.monotonic() - t0)})", flush=True)

    def summary(self, total: float) -> str:
        rows = [
            (self.cmd("VENV_PY", "-m", "pytest", "-q"), "run the tests again"),
            (self.cmd("VENV_PY", "scripts/quickstart.py"), "the sample run again (python scripts/quickstart.py "
                                                           "works too)"),
            # demo_live.py re-runs itself with .venv's Python, so the plain form works in every shell
            ("python scripts/demo_live.py preflight", "live demo checks: Docker, the Kafka, PostgreSQL and Spark "
                                                      "containers, data, memory"),
            ("python scripts/demo_live.py start", "live demo at http://127.0.0.1:8893/ (after preflight passes)"),
        ]
        w = max(len(c) for c, _ in rows)
        return "\n".join([f"Set up in {fmt_secs(total)}. Next:"] + [f"  {c.ljust(w)}  {what}" for c, what in rows]
                         + ["  Docs: README.md (Quick start), docs/README.md, scripts/README.md"])

    def run(self) -> int:
        t_all = time.monotonic()
        print(f"Setting up {self.repo}", flush=True)
        base = self.check_base()
        version = self.prepare_venv(base)
        self.install(version)
        self.tests()
        self.quickstart()
        print("\n" + self.summary(time.monotonic() - t_all), flush=True)
        return 0


def failure_text(e: StepFailed, platform: str | None = None) -> str:
    out = ["", f"FAILED: {e.what}"]
    if e.cmd:
        out.append(f"  command: {show_cmd(e.cmd, platform)}")
    if e.lines:
        out.append(f"  last lines of its output ({min(len(e.lines), TAIL_LINES)} of {len(e.lines)}):")
        out += [f"    | {ln}" for ln in e.lines[-TAIL_LINES:]]
    out.append(f"  likely fix: {e.fix}")
    return "\n".join(out)


def safe_output(stream) -> None:
    """Replace characters the console's encoding cannot show instead of raising."""
    try:
        stream.reconfigure(errors="replace")
    except (AttributeError, ValueError, OSError):
        pass


def parse_args(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--no-tests", action="store_true", help="do not run the test suite")
    ap.add_argument("--python", metavar="PATH", help="interpreter to build .venv from (default: this one)")
    ap.add_argument("--recreate", action="store_true", help="delete .venv and build it again")
    return ap.parse_args(argv)


def main(argv=None, runner: Runner = run_process) -> int:
    safe_output(sys.stdout), safe_output(sys.stderr)
    args = parse_args(argv)
    b = Bootstrap(REPO, args, runner)
    try:
        return b.run()
    except StepFailed as e:
        print(failure_text(e), file=sys.stderr, flush=True)
        return 1
    except KeyboardInterrupt:
        print("\ninterrupted; run python scripts/bootstrap.py again to continue (a finished install is not repeated)",
              file=sys.stderr, flush=True)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
