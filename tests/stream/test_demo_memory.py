"""``scripts/demo_live.py``: the stream profiles (light / full), the checkpoint's state partitions, and the
read-only memory breakdown (``memory``, ``status --memory``, the producer's per-minute samples).

Docker, PostgreSQL and the host are replaced by fakes; the in-container /proc reader runs on a fake /proc tree."""

from __future__ import annotations

import base64
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture()
def dl(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("demo_live_memory_t", REPO / "scripts" / "demo_live.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m, "DEMO_DIR", tmp_path)
    monkeypatch.setattr(m, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(m, "MEASURE", tmp_path / "measurements")
    monkeypatch.setattr(m, "JVM_MEMORY", tmp_path / "jvm_memory.json")
    return m


def args(**kw):
    return type("A", (), kw)()


# ------------------------------------------------------------------ profiles


def test_the_default_profile_is_light_and_full_keeps_the_rate_test_settings(dl):
    assert dl.DEFAULT_PROFILE == "light"
    light, full = dl.resolve_profile(args()), dl.resolve_profile(args(profile="full"))
    assert (light.cores, light.shuffle_partitions, light.driver_memory, light.rocksdb_mb) == (4, 16, "2g", 512)
    assert (full.cores, full.shuffle_partitions, full.driver_memory, full.rocksdb_mb) == (8, 48, "4g", 1024)
    # the memory need belongs to the profile; the light one is not measured yet and stays at the full one's
    assert light.min_available_gib == dl.LIGHT_MIN_AVAILABLE_GIB == 11.0
    assert full.min_available_gib == dl.FULL_MIN_AVAILABLE_GIB == 11.0


def test_single_values_override_the_profile_and_bad_ones_are_refused(dl):
    p = dl.resolve_profile(args(profile="light", shuffle_partitions=48, cores=None, driver_memory=None,
                                rocksdb_mb=None))
    assert p.shuffle_partitions == 48 and p.cores == 4 and "changed: shuffle_partitions" in p.name
    assert dl.resolve_profile(args(profile="full", cores=8)).name == "full"     # same value: no change
    for bad in ({"cores": 0}, {"shuffle_partitions": 0}, {"driver_memory": "2 GB"}, {"rocksdb_mb": 10}):
        with pytest.raises(SystemExit, match="refused"):
            dl.resolve_profile(args(profile="light", **bad))


def test_the_stream_command_carries_the_profile_and_init_state_keeps_its_settings(dl):
    p = dl.PROFILES["light"]
    cmd = dl.compose_spark(["run"] + dl.run_args(p), name=dl.CONTAINER, driver_memory=p.driver_memory,
                           rocksdb_mb=p.rocksdb_mb)
    s = " ".join(cmd)
    assert "SPARK_DRIVER_MEMORY=2g" in s and "CTM_ROCKSDB_MAX_MB=512" in s
    assert "--master local[4]" in s and "--shuffle-partitions 16" in s
    assert "--jvm-memory-file data/processed/demo_live/jvm_memory.json" in s
    assert "--max-offsets 50000" in s and "--trigger 0 seconds" in s and "--judge-rows latest" in s
    init = " ".join(dl.compose_spark(["init-state"] + dl.COMMON, driver_memory="4g"))
    assert "--master local[8]" in init and "--shuffle-partitions 48" in init and "SPARK_DRIVER_MEMORY=4g" in init
    assert "CTM_ROCKSDB_MAX_MB" not in init


@pytest.mark.parametrize("st,profile,ok,text", [
    ({}, "light", True, "new, with 16"),
    ({"init_done": True}, "light", True, "new, with 16"),                 # starting state, stream never ran
    ({"init_done": True, "stream_started_at": "x"}, "full", True, "48 state partitions, as the profile"),
    ({"init_done": True, "stream_started_at": "x"}, "light", False, "--shuffle-partitions 48"),
    ({"init_done": True, "stream_started_at": "x", "checkpoint_partitions": 16}, "light", True, "as the profile"),
    ({"init_done": True, "stream_started_at": "x", "checkpoint_partitions": 16}, "full", False, "reset"),
])
def test_a_checkpoint_with_another_partition_count_needs_reset(dl, st, profile, ok, text):
    got = dl.checkpoint_line(st, dl.PROFILES[profile], stream_up=False)
    assert got[0] is ok and got[1] == "checkpoint" and text in got[2]
    if not ok:
        assert "demo_live.py reset" in got[2] and "demo_live.py stop" in got[2]


def test_a_running_stream_is_not_judged_against_a_new_profile(dl):
    st = {"init_done": True, "stream_started_at": "x", "profile": {"name": "full"}}
    ok, _, d = dl.checkpoint_line(st, dl.PROFILES["light"], stream_up=True)
    assert ok and "profile full" in d


def test_the_recorded_profile_and_legacy_state(dl):
    assert dl.recorded_profile({}) is None
    legacy = dl.recorded_profile({"stream_started_at": "x"})
    assert legacy["name"].startswith("full") and legacy["shuffle_partitions"] == 48
    assert dl.recorded_profile({"profile": {"name": "light"}}) == {"name": "light"}


# ------------------------------------------------------------------ memory breakdown

PROCS = [
    {"pid": 1, "ppid": 0, "rss_kib": 1000, "anon_kib": 200, "file_kib": 800, "shmem_kib": 0,
     "cmd": "/usr/bin/tini -- python3 jobs/08_stream_match.py run --name live"},
    {"pid": 7, "ppid": 1, "rss_kib": 120 * 1024, "anon_kib": 100 * 1024, "file_kib": 0, "shmem_kib": 0,
     "cmd": "python3 jobs/08_stream_match.py run --name live"},
    {"pid": 20, "ppid": 7, "rss_kib": 3000 * 1024, "anon_kib": 2900 * 1024, "file_kib": 0, "shmem_kib": 0,
     "cmd": "/usr/lib/jvm/java-21/bin/java -cp /x -Xmx2g org.apache.spark.deploy.SparkSubmit pyspark-shell"},
    {"pid": 30, "ppid": 20, "rss_kib": 40 * 1024, "anon_kib": 20 * 1024, "file_kib": 0, "shmem_kib": 0,
     "cmd": "python3 -m pyspark.daemon pyspark.worker"},
] + [{"pid": 40 + i, "ppid": 30, "rss_kib": (350 + 10 * i) * 1024, "anon_kib": 300 * 1024, "file_kib": 0,
      "shmem_kib": 0, "cmd": "python3 -m pyspark.daemon pyspark.worker"} for i in range(4)]


def test_processes_are_grouped_into_jvm_workers_daemon_and_driver(dl):
    g = dl.classify_procs(PROCS)
    assert g["jvm_pids"] == [20] and g["jvm_rss_mib"] == 3000 and g["jvm_anon_mib"] == 2900
    assert g["python_workers"] == 4 and g["python_worker_each_mib"] == [380, 370, 360, 350]
    assert g["python_workers_rss_mib"] == 1460 and g["python_workers_anon_mib"] == 1200
    assert g["pyspark_daemon_mib"] == 40 and g["driver_python_mib"] == 120 and g["other_mib"] == 1
    assert g["processes_rss_mib"] == round(sum(p["rss_kib"] for p in PROCS) / 1024)


def _fake_proc(root: Path) -> None:
    for pid, ppid, rss, cmd in ((5, 1, 2048, b"java\0-cp\0x\0org.apache.spark.deploy.SparkSubmit\0"),
                                (6, 5, 1024, b"python3\0-m\0pyspark.daemon\0")):
        d = root / str(pid)
        d.mkdir(parents=True)
        (d / "cmdline").write_bytes(cmd)
        (d / "status").write_text(f"Name:\tx\nPPid:\t{ppid}\nVmRSS:\t {rss} kB\nRssAnon:\t {rss // 2} kB\n"
                                  f"RssFile:\t {rss // 2} kB\nRssShmem:\t 0 kB\n")
    k = root / "9"                                          # no VmRSS (a kernel thread): left out
    k.mkdir()
    (k / "cmdline").write_bytes(b"")
    (k / "status").write_text("Name:\tkthread\nPPid:\t2\n")
    (root / "self").mkdir()                                 # not a pid: left out


def test_the_in_container_reader_works_through_its_base64_wrapper(dl, tmp_path):
    _fake_proc(tmp_path / "proc")
    cmd = dl.proc_dump_cmd("ctm-stream-live")
    assert cmd[:5] == ["docker", "exec", "ctm-stream-live", "python3", "-c"]
    assert base64.b64decode(cmd[5].split("'")[1]).decode() == dl.PROC_DUMP
    r = subprocess.run([sys.executable, "-c", cmd[5], str(tmp_path / "proc")], capture_output=True, text=True,
                       timeout=60)
    got = sorted(json.loads(r.stdout), key=lambda p: p["pid"])
    assert [(p["pid"], p["ppid"], p["rss_kib"], p["anon_kib"]) for p in got] == [(5, 1, 2048, 1024), (6, 5, 1024, 512)]
    assert got[0]["cmd"].startswith("java -cp x org.apache.spark.deploy.SparkSubmit")


def test_meminfo_is_read_in_gib(dl):
    text = "MemTotal:       16081036 kB\nMemFree: 1 kB\nMemAvailable:   14185632 kB\nCached:          4041772 kB\n"
    assert dl.parse_meminfo(text) == {"total_gib": 15.34, "available_gib": 13.53, "cached_gib": 3.85}
    assert dl.parse_meminfo("") == {}


class World:
    """Fake docker / host for :func:`memory_sample`; records every command run."""

    def __init__(self, dl, monkeypatch, stream_up: bool):
        self.cmds: list[list[str]] = []
        self.up = {"ctm-kafka", "ctm-postgres"} | ({dl.CONTAINER} if stream_up else set())
        monkeypatch.setattr(dl, "container_running", lambda name: name in self.up)
        monkeypatch.setattr(dl, "run", self.run)
        monkeypatch.setattr(dl, "host_available_gib", lambda: 9.25)
        monkeypatch.setattr(dl, "windows_vm_process_gib", lambda: 6.5)
        monkeypatch.setattr(dl, "rocksdb_from_progress", lambda: {"rocksdb_batch": 903, "rocksdb_mib": 300,
                                                                   "state_partitions": 16})

    def run(self, cmd, timeout=None, check=False):
        self.cmds.append(list(cmd))
        out = ""
        if cmd[:2] == ["docker", "stats"]:
            sizes = {"ctm-stream-live": "4.5GiB / 15.34GiB", "ctm-kafka": "716MiB / 15.34GiB",
                     "ctm-postgres": "1GiB / 15.34GiB"}
            out = "\n".join(f"{n}\t{sizes[n]}" for n in cmd[5:])
        elif cmd[:2] == ["docker", "exec"] and cmd[3] == "python3":
            out = json.dumps(PROCS)
        elif cmd[:2] == ["docker", "exec"] and cmd[-1] == "/proc/meminfo":
            out = "MemTotal: 16081036 kB\nMemAvailable: 8000000 kB\nCached: 3000000 kB\n"
        return subprocess.CompletedProcess(cmd, 0, out, "")

    def only_read(self) -> bool:
        for c in self.cmds:
            if c[0] != "docker" or c[1] not in ("stats", "exec", "ps", "inspect"):
                return False
            if c[1] == "exec" and not (c[3] == "python3" or c[-1] == "/proc/meminfo"):
                return False
        return True


def test_breakdown_of_a_running_stream(dl, monkeypatch, capsys):
    w = World(dl, monkeypatch, stream_up=True)
    dl.save_state({"profile": {"name": "light", "cores": 4, "shuffle_partitions": 16, "driver_memory": "2g",
                               "rocksdb_mb": 512}})
    dl.JVM_MEMORY.write_text(json.dumps({"wall": __import__("time").time(), "heap_used_mib": 900,
                                         "heap_committed_mib": 1536, "heap_max_mib": 2048, "nonheap_used_mib": 200,
                                         "nonheap_committed_mib": 230}))
    d = dl.memory_sample()
    s = d["stream"]
    assert s["container_mib"] == 4608.0 and s["python_workers"] == 4 and s["jvm_heap"]["heap_committed_mib"] == 1536
    assert d["kafka_mib"] == 716.0 and d["postgres_mib"] == 1024.0
    assert d["vm"]["available_gib"] == 7.63 and d["host"] == {"available_gib": 9.25, "vm_process_gib": 6.5}
    assert w.only_read()
    assert dl.cmd_memory(args(json=False)) == 0
    out = capsys.readouterr().out
    for want in ("profile: light (local[4], 16 partitions", "ctm-stream-live (docker stats)", "JVM (RSS)",
                 "heap used 0.88, committed 1.50, max 2.00", "of it RocksDB", "16 state partitions",
                 "Python workers x4 (RSS)", "each 0.34 to 0.37", "ctm-kafka (docker stats)", "Docker VM",
                 "available 9.25, WSL VM process 6.5"):
        assert want in out, want
    assert dl.cmd_status(args(memory=True, json=True)) == 0
    assert json.loads(capsys.readouterr().out)["stream"]["python_workers"] == 4


def test_breakdown_without_the_stream_says_so_and_reads_nothing_inside_it(dl, monkeypatch, capsys):
    w = World(dl, monkeypatch, stream_up=False)
    d = dl.memory_sample()
    assert d["stream"] == {"running": False, "container_mib": None}
    assert not any(c[:3] == ["docker", "exec", dl.CONTAINER] for c in w.cmds) and w.only_read()
    assert d["kafka_mib"] == 716.0
    out = "\n".join(dl.format_memory(d))
    assert "ctm-stream-live: not running" in out and "profile: none recorded" in out


def test_breakdown_when_docker_is_not_reachable(dl, monkeypatch):
    def boom(name):
        raise OSError("no docker")

    monkeypatch.setattr(dl, "container_running", boom)
    monkeypatch.setattr(dl, "host_available_gib", lambda: 9.0)
    d = dl.memory_sample()
    assert d["error"] == "Docker is not reachable" and "Docker is not reachable" in "\n".join(dl.format_memory(d))


def test_the_sampler_appends_one_line_per_sample_and_never_raises(dl, tmp_path):
    path = tmp_path / "measurements" / "memory_x.jsonl"
    n = {"k": 0}

    def sample():
        n["k"] += 1
        if n["k"] == 2:
            raise RuntimeError("docker hiccup")
        return {"at": n["k"]}

    logs = []
    s = dl.MemorySampler(path, 60, sample=sample, log=logs.append)
    for _ in range(3):
        s.once()
    assert [json.loads(x)["at"] for x in path.read_text().splitlines()] == [1, 3]
    assert logs and "docker hiccup" in logs[0]
    s2 = dl.MemorySampler(tmp_path / "m2.jsonl", 3600, sample=lambda: {"at": 1}, log=logs.append).start()
    s2.stop()
    s2.thread.join(5)
    assert not s2.thread.is_alive() and (tmp_path / "m2.jsonl").read_text().count("\n") == 1


def test_the_stream_writes_the_jvm_memory_note_and_never_fails(tmp_path):
    from ctm.stream.spark_job import jvm_memory, write_jvm_memory

    class U:
        def __init__(self, used, committed, mx):
            self.u, self.c, self.m = used, committed, mx

        def getUsed(self):
            return self.u

        def getCommitted(self):
            return self.c

        def getMax(self):
            return self.m

    mib = 2 ** 20

    class Bean:
        def getHeapMemoryUsage(self):
            return U(900 * mib, 1536 * mib, 2048 * mib)

        def getNonHeapMemoryUsage(self):
            return U(200 * mib, 230 * mib, -1)

    class Pool:
        def __init__(self, name, used):
            self.n, self.u = name, used

        def getName(self):
            return self.n

        def getMemoryUsed(self):
            return self.u

    class JVM:
        class java:
            class lang:
                class management:
                    class ManagementFactory:
                        @staticmethod
                        def getMemoryMXBean():
                            return Bean()

                        @staticmethod
                        def getPlatformMXBeans(cls):
                            return [Pool("direct", 64 * mib), Pool("mapped", 0)]

                class Class:
                    @staticmethod
                    def forName(n):
                        return n

    spark = type("S", (), {"sparkContext": type("C", (), {"_jvm": JVM})()})()
    got = jvm_memory(spark)
    assert got == {"heap_used_mib": 900, "heap_committed_mib": 1536, "heap_max_mib": 2048, "nonheap_used_mib": 200,
                   "nonheap_committed_mib": 230, "buffers_direct_mib": 64, "buffers_mapped_mib": 0}
    out = tmp_path / "sub" / "jvm_memory.json"
    write_jvm_memory(spark, str(out))
    assert json.loads(out.read_text())["heap_committed_mib"] == 1536
    write_jvm_memory(object(), str(out))                    # a broken JVM handle: nothing raised, old note kept
    assert json.loads(out.read_text())["heap_committed_mib"] == 1536
