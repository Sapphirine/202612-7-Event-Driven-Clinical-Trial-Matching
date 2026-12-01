"""A hard memory cap for host-side scripts, so a runaway script dies instead of the machine.

On Windows a process tree is put in a Job Object with a job memory limit (committed memory of all processes
in the job together). Two ways to use it:

* ``run_capped(cmd, max_gb)`` (CLI: ``scripts/run_capped.py --max-gb 8 -- <command ...>``): starts the command
  suspended, puts it in a job, resumes it and waits. When the job reaches the limit, the whole tree is
  terminated and a clear message is printed; the caller survives. Returns exit code, peak memory and wall time.
* ``cap_self(max_gb)``: puts the calling process (and every child it starts later) in a job with that limit.
  An allocation past the limit fails inside the process (Python raises ``MemoryError``), it cannot grow further.

Elsewhere the cap is best effort (see :func:`cap_mode`):

* Linux: ``RLIMIT_AS`` (address space) is set on the started command. It applies per process, not to the whole
  tree, and an allocation past it fails inside that process (``MemoryError`` in Python) instead of a kill.
* macOS and other systems: the kernel does not enforce ``RLIMIT_AS``, so no hard cap is applied; the command
  runs unlimited and one warning line says so. The peak resident memory of the largest child is still reported.

Only the standard library (ctypes, resource).
"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from dataclasses import dataclass

GB = 1024 ** 3
KILLED_EXIT_CODE = 0xC0DE  # exit code of a tree terminated at the cap (49374)

if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    _k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _ntdll = ctypes.WinDLL("ntdll")

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = [(n, ctypes.c_ulonglong) for n in ("ReadOperationCount", "WriteOperationCount",
                                                       "OtherOperationCount", "ReadTransferCount",
                                                       "WriteTransferCount", "OtherTransferCount")]

    class _BASIC_LIMIT(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit", ctypes.c_longlong), ("PerJobUserTimeLimit", ctypes.c_longlong),
                    ("LimitFlags", wintypes.DWORD), ("MinimumWorkingSetSize", ctypes.c_size_t),
                    ("MaximumWorkingSetSize", ctypes.c_size_t), ("ActiveProcessLimit", wintypes.DWORD),
                    ("Affinity", ctypes.c_size_t), ("PriorityClass", wintypes.DWORD),
                    ("SchedulingClass", wintypes.DWORD)]

    class _EXT_LIMIT(ctypes.Structure):
        _fields_ = [("BasicLimitInformation", _BASIC_LIMIT), ("IoInfo", _IO_COUNTERS),
                    ("ProcessMemoryLimit", ctypes.c_size_t), ("JobMemoryLimit", ctypes.c_size_t),
                    ("PeakProcessMemoryUsed", ctypes.c_size_t), ("PeakJobMemoryUsed", ctypes.c_size_t)]

    class _PORT(ctypes.Structure):
        _fields_ = [("CompletionKey", ctypes.c_void_p), ("CompletionPort", wintypes.HANDLE)]

    _JobObjectExtendedLimitInformation = 9
    _JobObjectAssociateCompletionPortInformation = 7
    _LIMIT_JOB_MEMORY = 0x200
    _LIMIT_KILL_ON_JOB_CLOSE = 0x2000
    _MSG_JOB_MEMORY_LIMIT = 10
    _MSG_ACTIVE_PROCESS_ZERO = 4
    _CREATE_SUSPENDED = 0x4
    _INFINITE = 0xFFFFFFFF

    _k32.CreateJobObjectW.restype = wintypes.HANDLE
    _k32.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    _k32.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
    _k32.QueryInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
                                               ctypes.c_void_p]
    _k32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    _k32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    _k32.CreateIoCompletionPort.restype = wintypes.HANDLE
    _k32.CreateIoCompletionPort.argtypes = [wintypes.HANDLE, wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD]
    _k32.GetQueuedCompletionStatus.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD),
                                               ctypes.POINTER(ctypes.c_void_p), ctypes.POINTER(ctypes.c_void_p),
                                               wintypes.DWORD]
    _k32.PostQueuedCompletionStatus.argtypes = [wintypes.HANDLE, wintypes.DWORD, ctypes.c_void_p,
                                                ctypes.c_void_p]
    _k32.CloseHandle.argtypes = [wintypes.HANDLE]
    _k32.GetCurrentProcess.restype = wintypes.HANDLE
    _ntdll.NtResumeProcess.argtypes = [wintypes.HANDLE]

    def _check(ok, what):
        if not ok:
            raise OSError(ctypes.get_last_error(), f"{what} failed: {ctypes.FormatError(ctypes.get_last_error())}")
        return ok

    def _new_job(max_bytes: int, kill_on_close: bool) -> int:
        job = _check(_k32.CreateJobObjectW(None, None), "CreateJobObject")
        info = _EXT_LIMIT()
        info.BasicLimitInformation.LimitFlags = _LIMIT_JOB_MEMORY | (_LIMIT_KILL_ON_JOB_CLOSE if kill_on_close else 0)
        info.JobMemoryLimit = max_bytes
        _check(_k32.SetInformationJobObject(job, _JobObjectExtendedLimitInformation, ctypes.byref(info),
                                            ctypes.sizeof(info)), "SetInformationJobObject")
        return job

    def _peak(job) -> int:
        info = _EXT_LIMIT()
        _check(_k32.QueryInformationJobObject(job, _JobObjectExtendedLimitInformation, ctypes.byref(info),
                                              ctypes.sizeof(info), None), "QueryInformationJobObject")
        return int(info.PeakJobMemoryUsed)


MODE_JOB = "job"              # Windows Job Object: hard cap on the whole tree
MODE_RLIMIT = "rlimit_as"     # Linux RLIMIT_AS: per-process address-space limit, allocations fail past it
MODE_NONE = "none"            # no hard cap (macOS and others): warn and run unlimited


@dataclass
class CappedResult:
    returncode: int
    killed_at_cap: bool
    peak_bytes: int | None  # Windows: peak committed memory of the whole job; POSIX: peak RSS of the largest child
    wall_s: float
    max_bytes: int
    mode: str = MODE_JOB

    def summary(self) -> str:
        peak = f"{self.peak_bytes / GB:.2f} GB" if self.peak_bytes is not None else "not measured"
        what = {MODE_JOB: "peak job memory", MODE_RLIMIT: "peak RSS (largest process)",
                MODE_NONE: "peak RSS (largest process)"}.get(self.mode, "peak memory")
        cap = f"cap {self.max_bytes / GB:.2f} GB" + ("" if self.mode == MODE_JOB else
                                                    " per process" if self.mode == MODE_RLIMIT else " NOT ENFORCED")
        return (f"run_capped: exit {self.returncode}, {what} {peak} of {cap}, "
                f"wall {self.wall_s:.1f} s" + (", KILLED AT THE MEMORY CAP" if self.killed_at_cap else ""))


def _max_bytes(max_gb: float) -> int:
    if not max_gb or max_gb <= 0:
        raise ValueError("max_gb must be > 0")
    return int(max_gb * GB)


def cap_mode(platform: str | None = None) -> str:
    """How the cap is applied on ``platform`` (default ``sys.platform``): one of the ``MODE_*`` values."""
    p = platform if platform is not None else sys.platform
    if p == "win32":
        return MODE_JOB
    if p.startswith("linux"):
        return MODE_RLIMIT
    return MODE_NONE  # darwin and the rest: RLIMIT_AS exists but is not enforced by the kernel


def _rlimit_allows(max_bytes: int) -> bool:
    """True if this process may lower ``RLIMIT_AS`` to ``max_bytes`` (the hard limit is not below it)."""
    try:
        import resource
        _soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    except (ImportError, AttributeError, OSError, ValueError):
        return False
    return hard == resource.RLIM_INFINITY or max_bytes <= hard


def _set_rlimit_as(max_bytes: int) -> bool:
    try:
        import resource
        resource.setrlimit(resource.RLIMIT_AS, (max_bytes, max_bytes))
        return True
    except (ImportError, AttributeError, OSError, ValueError):
        return False


def posix_mode(max_bytes: int, platform: str | None = None) -> str:
    """The mode actually used on a POSIX system: ``rlimit_as`` only where enforced and allowed, else ``none``."""
    m = cap_mode(platform)
    if m == MODE_RLIMIT and not _rlimit_allows(max_bytes):
        return MODE_NONE
    return m


def no_cap_warning(max_gb: float, platform: str | None = None) -> str:
    p = platform if platform is not None else sys.platform
    return (f"run_capped: WARNING: no hard memory cap is enforced on {p} (the {max_gb:g} GB cap applies on "
            f"Windows and Linux only); the command runs unlimited, watch its memory.")


def _children_peak_rss(platform: str | None = None) -> int | None:
    """Peak RSS of the largest waited-for child (``ru_maxrss``: KiB on Linux, bytes on macOS)."""
    try:
        import resource
        r = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    except (ImportError, AttributeError, OSError):
        return None
    p = platform if platform is not None else sys.platform
    return int(r) if p == "darwin" else int(r) * 1024


def _run_posix(cmd: list[str], max_gb: float, max_bytes: int, out, t0: float,
               platform: str | None = None) -> CappedResult:
    mode = posix_mode(max_bytes, platform)
    if mode == MODE_RLIMIT:
        def _pre():  # runs in the child between fork and exec; a failure there must not stop the command
            _set_rlimit_as(max_bytes)
        rc = subprocess.call(cmd, preexec_fn=_pre)
    else:
        print(no_cap_warning(max_gb, platform), file=out, flush=True)
        rc = subprocess.call(cmd)
    return CappedResult(rc, False, _children_peak_rss(platform), time.monotonic() - t0, max_bytes, mode)


def run_capped(cmd: list[str], max_gb: float, *, stream=None) -> CappedResult:
    """Run ``cmd`` with its memory capped at ``max_gb`` GB (whole tree on Windows; best effort elsewhere)."""
    max_bytes = _max_bytes(max_gb)
    out = stream or sys.stderr
    t0 = time.monotonic()
    if cap_mode() != MODE_JOB:
        return _run_posix(cmd, max_gb, max_bytes, out, t0)

    job = _new_job(max_bytes, kill_on_close=True)
    port = _check(_k32.CreateIoCompletionPort(wintypes.HANDLE(-1), None, None, 1), "CreateIoCompletionPort")
    assoc = _PORT(ctypes.c_void_p(1), port)
    _check(_k32.SetInformationJobObject(job, _JobObjectAssociateCompletionPortInformation, ctypes.byref(assoc),
                                        ctypes.sizeof(assoc)), "SetInformationJobObject(port)")
    killed = threading.Event()

    def watch():
        code, key, ov = wintypes.DWORD(), ctypes.c_void_p(), ctypes.c_void_p()
        while _k32.GetQueuedCompletionStatus(port, ctypes.byref(code), ctypes.byref(key), ctypes.byref(ov),
                                             _INFINITE):
            if code.value == _MSG_JOB_MEMORY_LIMIT:
                killed.set()
                _k32.TerminateJobObject(job, KILLED_EXIT_CODE)
                print(f"\nrun_capped: the process tree reached the memory cap of {max_gb:g} GB and was KILLED "
                      f"(exit code {KILLED_EXIT_CODE}). Lower the chunk size / input; do not raise the cap.",
                      file=out, flush=True)
            elif code.value in (_MSG_ACTIVE_PROCESS_ZERO, 0xFFFFFFFF):
                return

    th = threading.Thread(target=watch, daemon=True)
    th.start()
    try:
        p = subprocess.Popen(cmd, creationflags=_CREATE_SUSPENDED)
        try:
            _check(_k32.AssignProcessToJobObject(job, int(p._handle)), "AssignProcessToJobObject")
        except OSError:
            p.kill()
            raise
        if _ntdll.NtResumeProcess(int(p._handle)) != 0:
            p.kill()
            raise OSError("NtResumeProcess failed")
        rc = p.wait()
        peak = _peak(job)
        # the job may report the limit a moment after the process died of it
        if not killed.is_set() and rc == KILLED_EXIT_CODE:
            killed.set()
    finally:
        _k32.PostQueuedCompletionStatus(port, 0xFFFFFFFF, None, None)
        th.join(timeout=5)
        _k32.CloseHandle(job)  # kill-on-close: anything left in the tree dies with the job
        _k32.CloseHandle(port)
    return CappedResult(rc, killed.is_set(), peak, time.monotonic() - t0, max_bytes)


_SELF_JOB = None


def cap_self(max_gb: float) -> bool:
    """Cap the calling process (and children it starts afterwards) at ``max_gb`` GB. Returns True if applied.

    Past the cap, allocations fail inside the process (``MemoryError``) instead of exhausting the machine.
    Nests inside a ``run_capped`` job (Windows 8+); the lower of the two limits applies.
    """
    global _SELF_JOB
    max_bytes = _max_bytes(max_gb)
    mode = cap_mode()
    if mode != MODE_JOB:
        if mode == MODE_RLIMIT and _rlimit_allows(max_bytes) and _set_rlimit_as(max_bytes):
            return True
        print(no_cap_warning(max_gb).replace("run_capped", "cap_self").replace("the command runs", "this process runs"),
              file=sys.stderr, flush=True)
        return False
    job = _new_job(max_bytes, kill_on_close=False)
    _check(_k32.AssignProcessToJobObject(job, _k32.GetCurrentProcess()), "AssignProcessToJobObject(self)")
    _SELF_JOB = job  # keep the handle for the life of the process
    return True


def self_peak_bytes() -> int | None:
    """Peak committed memory of the job made by :func:`cap_self` (None if there is none)."""
    if sys.platform != "win32" or _SELF_JOB is None:
        return None
    return _peak(_SELF_JOB)


def env_cap_gb(default: float = 8.0) -> float:
    """The cap for host scripts: ``CTM_MAX_GB`` if set, else ``default``."""
    try:
        return float(os.environ.get("CTM_MAX_GB", default))
    except ValueError:
        return default
