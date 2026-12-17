#!/usr/bin/env python3
"""Keep kaggle_runner.py running in the background across workflow steps.

  start      launch the recorder
  wait N     wait until chunk N ends, rotate the open recordings, collect them
  wait end   wait until the shift ends
  stop       stop the recorder and collect everything left

Finished videos are moved to BASE/batch. The workflow uploads that folder and
empties it only after a successful upload, so a failed upload is retried with
the next batch.
"""
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = Path("/tmp/tiktok")
VIDEOS, UNFINISHED, BATCH = BASE / "videos", BASE / "unfinished", BASE / "batch"
STATE, LOG, LIST = BASE / "state.json", BASE / "runner.log", BASE / "recorded.tsv"
VN = timezone(timedelta(hours=7))


def load():
    return json.loads(STATE.read_text())


def save(state):
    STATE.write_text(json.dumps(state))


def alive(pid):
    try:
        stat = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return False
    return stat.rsplit(")", 1)[1].split()[0] != "Z"


def launch(state):
    free_gb = shutil.disk_usage(BASE).free / 1024 ** 3
    cap = free_gb - 12 if free_gb > 20 else free_gb / 2
    hours = max(0.01, (state["end"] - time.time()) / 3600)
    cmd = [
        sys.executable, "-u", "kaggle/kaggle_runner.py",
        "--usernames", "/tmp/shard.txt", "--cookies", "src/cookies.json",
        "--temp-dir", UNFINISHED, "--output-dir", VIDEOS, "--quota-root", VIDEOS,
        "--max-output-gb", f"{cap:.1f}", "--keep-on-full",
        "--max-runtime-hours", f"{hours:.4f}",
        "--scan-workers", os.environ.get("WORKERS", "6"),
        "--adaptive-scan", "--history", "src/live_history.tsv",
        "--history-out", BASE / "live_history.tsv",
        "--segment-minutes", "65", "--max-concurrent-recordings", "20",
    ]
    with open(LOG, "ab") as out:
        p = subprocess.Popen([str(c) for c in cmd], stdout=out, stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL, start_new_session=True)
    state.update(pid=p.pid, launched=time.time())
    save(state)
    print(f"recorder started: pid {p.pid}, {hours:.2f}h left, free disk {free_gb:.0f}GB", flush=True)


def show_log(state):
    if not LOG.exists():
        return
    with open(LOG, "rb") as f:
        f.seek(state.get("log_pos", 0))
        data = f.read()
        state["log_pos"] = f.tell()
    sys.stdout.write(data.decode("utf-8", "replace"))
    sys.stdout.flush()
    save(state)


def collect(everything=False):
    sources = [VIDEOS] + ([UNFINISHED] if everything else [])
    for src in sources:
        for f in sorted(p for p in src.rglob("*") if p.is_file()):
            dest = BATCH / src.name / f.relative_to(src)
            dest.parent.mkdir(parents=True, exist_ok=True)
            with open(LIST, "a", encoding="utf-8") as out:
                out.write(f"{f.name}\t{f.stat().st_size}\n")
            print(f"collected {f.name} ({f.stat().st_size / 1048576:.1f} MB)", flush=True)
            shutil.move(str(f), str(dest))
    if everything:
        BATCH.mkdir(parents=True, exist_ok=True)
        for name in ("scan_stats.tsv", "live_history.tsv", "runner.log"):
            if (BASE / name).exists():
                shutil.copy(BASE / name, BATCH / name)


def opened_before(path, t):
    m = re.search(r"_(\d{4}\.\d\d\.\d\d_\d\d-\d\d-\d\d)(_flv)?\.mp4$", path.name)
    return bool(m) and datetime.strptime(m[1], "%Y.%m.%d_%H-%M-%S").replace(tzinfo=VN).timestamp() < t


def rotate(state):
    """Close the open recordings and wait for their conversion to mp4."""
    if not alive(state["pid"]):
        return
    now = int(time.time())
    os.kill(state["pid"], signal.SIGUSR1)
    limit = time.time() + 180
    while time.time() < limit and alive(state["pid"]):
        if not any(opened_before(f, now) for f in UNFINISHED.glob("*.mp4")):
            return
        time.sleep(2)
    print("::warning::some recordings were still open, they go into the next batch", flush=True)


def wait(target):
    state = load()
    chunk = float(os.environ.get("CHUNK_MINUTES") or 60) * 60
    last = target == "end"
    until = state["end"] if last else min(state["end"], state["start"] + int(target) * chunk)
    if until <= time.time():
        return
    while time.time() < until:
        if not alive(state["pid"]) and state["end"] - time.time() > 120:
            show_log(state)
            print("::warning::recorder is not running, restarting it", flush=True)
            time.sleep(max(0, 60 - (time.time() - state["launched"])))
            collect()  # frees the output cap if that is what stopped it
            launch(state)
        time.sleep(min(15, max(0.1, until - time.time())))
        show_log(state)
    if not last and until < state["end"]:
        rotate(state)
        show_log(state)
        collect()


def stop():
    if not STATE.exists():
        return
    state = load()
    # At the planned end the recorder stops by itself; otherwise ask it to.
    if alive(state["pid"]):
        os.kill(state["pid"], signal.SIGTERM)
    limit = time.time() + 150
    while alive(state["pid"]) and time.time() < limit:
        time.sleep(1)
    if alive(state["pid"]):
        print("::warning::recorder did not stop in time, killing it", flush=True)
        os.kill(state["pid"], signal.SIGKILL)
        time.sleep(1)
    show_log(state)
    collect(everything=True)


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "start":
        for d in (VIDEOS, UNFINISHED, BATCH):
            d.mkdir(parents=True, exist_ok=True)
        now = time.time()
        launch({"start": now, "end": now + float(os.environ["HOURS"]) * 3600})
    elif action == "wait":
        wait(sys.argv[2])
    elif action == "stop":
        stop()
    else:
        sys.exit(f"unknown action {action}")
