#!/usr/bin/env python3
"""Optimized TikTok LIVE recorder runner for Kaggle Save Version (12h / 20GB limits).

Key design goals:
1. Never miss live streams:
   - Lightweight multi-threaded scanner (default 3 workers with jitter) checks ~45-50
     accounts every ~45-60s.
   - Only spawns a recording thread when an account is actually LIVE.
   - Long livestreams are split into segments (default 45 min or 1.2 GB) and uploaded
     in the background while recording continues seamlessly on the next segment.
2. Never exceed Kaggle's 20 GB /kaggle/working limit:
   - All live capture & FFmpeg remux happens in /tmp/tiktok_rec.
   - Primary storage: `rclone move` to Google Drive (deletes local file immediately).
   - Fallback storage: moves to `/kaggle/working/videos/<user>/` ONLY while total
     `/kaggle/working` size stays safely below `MAX_OUTPUT_GB` (default 17.5 GB).
3. Clean exit before Kaggle's 12h timeout:
   - Stops accepting new streams at `MAX_RUNTIME_HOURS` (default 11.3h), flushes
     active segments, completes pending uploads, and exits with code 0.
"""

import argparse
import json
import os
import queue
import random
import shutil
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional

VN_TZ = timezone(timedelta(hours=7))

REPO_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from core.tiktok_api import TikTokAPI
from utils.custom_exceptions import IPBlockedByWAF, LiveNotFound, UserLiveError

MIN_VALID_BYTES = 100 * 1024  # 100 KB
BUFFER_BYTES = 512 * 1024     # 512 KB write buffer


def now_vn() -> datetime:
    return datetime.now(VN_TZ)


def ts() -> str:
    return now_vn().strftime("%Y-%m-%d %H:%M:%S")


def log(msg: str) -> None:
    print(f"[{ts()}] {msg}", flush=True)


def parse_cookies_file(path: Optional[str]) -> dict:
    if not path or not os.path.exists(path):
        return {}
    raw = Path(path).read_text(encoding="utf-8").strip()
    if not raw:
        return {}
    if raw.startswith("{") or raw.startswith("["):
        data = json.loads(raw)
        if isinstance(data, dict):
            return {str(k): str(v) for k, v in data.items() if k}
        if isinstance(data, list):
            return {
                str(c["name"]): str(c["value"])
                for c in data
                if isinstance(c, dict) and c.get("name")
            }
    cookies = {}
    if "=" in raw:
        for part in raw.split(";"):
            if "=" in part:
                k, v = part.split("=", 1)
                if k.strip():
                    cookies[k.strip()] = v.strip()
    return cookies


def dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for root, _, files in os.walk(path):
        for fn in files:
            try:
                total += os.path.getsize(os.path.join(root, fn))
            except OSError:
                pass
    return total


def remux_flv_to_mp4(flv_path: Path) -> Path:
    """Remux _flv.mp4 -> .mp4 safely. Keeps _flv.mp4 if ffmpeg fails."""
    mp4_path = Path(str(flv_path).replace("_flv.mp4", ".mp4"))
    if mp4_path == flv_path:
        mp4_path = flv_path.with_suffix(".mp4")

    cmd = [
        "ffmpeg", "-y", "-hide_banner", "-loglevel", "error",
        "-fflags", "+genpts+discardcorrupt",
        "-i", str(flv_path),
        "-c", "copy",
        "-movflags", "+faststart",
        str(mp4_path),
    ]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
        if res.returncode == 0 and mp4_path.exists() and mp4_path.stat().st_size >= MIN_VALID_BYTES:
            try:
                flv_path.unlink()
            except OSError:
                pass
            return mp4_path
        log(f"WARN: ffmpeg remux failed for {flv_path.name}: {res.stderr.strip()[:200]}")
        if mp4_path.exists():
            try:
                mp4_path.unlink()
            except OSError:
                pass
    except Exception as e:
        log(f"WARN: ffmpeg exception for {flv_path.name}: {e}")
    return flv_path


class KaggleRecorderRunner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.cookies = parse_cookies_file(args.cookies)
        self.usernames = self._load_usernames(args.usernames)

        self.temp_dir = Path(args.temp_dir)
        self.temp_dir.mkdir(parents=True, exist_ok=True)

        self.output_dir = Path(args.output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.quota_root = Path(args.quota_root) if args.quota_root else self.output_dir
        self.max_output_bytes = int(args.max_output_gb * (1024 ** 3))

        self.rclone_remote = (args.rclone_remote or "").strip().rstrip("/")
        self.rclone_conf = args.rclone_conf
        self.rclone_enabled = self._check_rclone_ready()

        self.stop_event = threading.Event()
        self.storage_full = threading.Event()
        self.active_lock = threading.Lock()
        self.active_recorders: Dict[str, threading.Thread] = {}
        self.upload_queue: "queue.Queue[Optional[tuple]]" = queue.Queue()
        self.thread_local = threading.local()

        self.stats_lock = threading.Lock()
        self.stats = {
            "scan_rounds": 0,
            "live_detected": 0,
            "segments_recorded": 0,
            "uploaded_rclone": 0,
            "saved_local": 0,
            "dropped_full": 0,
            "discarded_small": 0,
            "waf_hits": 0,
            "bytes_uploaded": 0,
            "bytes_saved_local": 0,
        }

        self.start_time = time.time()
        self.deadline = self.start_time + args.max_runtime_hours * 3600

    def _load_usernames(self, path: str) -> List[str]:
        p = Path(path)
        if not p.exists():
            raise FileNotFoundError(f"Usernames file not found: {path}")
        seen = set()
        result = []
        for line in p.read_text(encoding="utf-8").splitlines():
            u = line.strip().lstrip("@")
            if u and not u.startswith("#") and u not in seen:
                seen.add(u)
                result.append(u)
        return result

    def _check_rclone_ready(self) -> bool:
        if not self.rclone_remote:
            log("Storage mode: Kaggle Output fallback only (no --rclone-remote set).")
            return False
        if not shutil.which("rclone"):
            log("WARN: rclone binary not found -> falling back to Kaggle Output.")
            return False
        if self.rclone_conf and not os.path.exists(self.rclone_conf):
            log(f"WARN: rclone config not found at {self.rclone_conf} -> falling back to Kaggle Output.")
            return False
        log(f"Storage mode: rclone -> {self.rclone_remote} (fallback: {self.output_dir} < {self.args.max_output_gb:.1f} GB)")
        return True

    def _get_scanner_api(self) -> TikTokAPI:
        api = getattr(self.thread_local, "api", None)
        if api is None:
            api = TikTokAPI(proxy=self.args.proxy, cookies=self.cookies)
            self.thread_local.api = api
        return api

    def _verify_login_nonblocking(self) -> None:
        if not self.cookies:
            log("WARN: Running without cookies (some lives/regions may require login).")
            return
        try:
            api = TikTokAPI(proxy=self.args.proxy, cookies=self.cookies)
            r = api.http_client.get(
                "https://www.tiktok.com/passport/web/account/info/?aid=1459"
            )
            data = r.json()
            uid = str(data.get("data", {}).get("user_id_str", ""))
            if data.get("message") == "success" and uid:
                masked = f"{uid[:4]}...{uid[-3:]}" if len(uid) > 8 else "***"
                log(f"TikTok login OK (uid {masked}, {len(self.cookies)} cookies).")
            else:
                log(f"WARN: TikTok cookies not authenticated (message={data.get('message')!r}). Continuing anyway.")
        except Exception as e:
            log(f"WARN: Login check inconclusive ({type(e).__name__}: {e}). Continuing anyway.")

    def _inc_stat(self, key: str, amount: int = 1) -> None:
        with self.stats_lock:
            self.stats[key] += amount

    def _upload_worker(self) -> None:
        while True:
            item = self.upload_queue.get()
            if item is None:
                self.upload_queue.task_done()
                break
            user, date_folder, raw_path = item
            try:
                self._process_finished_segment(user, date_folder, raw_path)
            except Exception as e:
                log(f"ERROR: Post-processing {raw_path.name} failed: {e}")
            finally:
                self.upload_queue.task_done()

    def _process_finished_segment(self, user: str, date_folder: str, raw_path: Path) -> None:
        if not raw_path.exists():
            return
        size = raw_path.stat().st_size
        if size < MIN_VALID_BYTES:
            log(f"Discard small file ({size} bytes): {raw_path.name}")
            self._inc_stat("discarded_small")
            try:
                raw_path.unlink()
            except OSError:
                pass
            return

        final_path = remux_flv_to_mp4(raw_path)
        final_size = final_path.stat().st_size
        mb = final_size / (1024 * 1024)

        # 1) Try rclone move to Google Drive (grouped by Vietnam recording date)
        if self.rclone_enabled:
            if self.rclone_remote.endswith(":"):
                dest = f"{self.rclone_remote}{date_folder}"
            else:
                dest = f"{self.rclone_remote}/{date_folder}"
            cmd = [
                "rclone", "move", str(final_path), dest,
                "--retries", "3",
                "--low-level-retries", "5",
                "--transfers", "2",
                "--stats", "0",
            ]
            if self.rclone_conf:
                cmd.extend(["--config", self.rclone_conf])
            try:
                res = subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
                if res.returncode == 0:
                    self._inc_stat("uploaded_rclone")
                    self._inc_stat("bytes_uploaded", final_size)
                    log(f"UPLOADED [Drive] {final_path.name} ({mb:.1f} MB) -> {dest}")
                    return
                log(f"WARN: rclone move failed for {final_path.name}: {res.stderr.strip()[:200]}")
            except Exception as e:
                log(f"WARN: rclone exception for {final_path.name}: {e}")

        # 2) Fallback: move into Kaggle Output only if safely under 20 GB limit
        used_bytes = dir_size_bytes(self.quota_root)
        fits = used_bytes + final_size <= self.max_output_bytes
        if fits or self.args.keep_on_full:
            date_out = self.output_dir / date_folder
            date_out.mkdir(parents=True, exist_ok=True)
            target = date_out / final_path.name
            shutil.move(str(final_path), str(target))
            self._inc_stat("saved_local")
            self._inc_stat("bytes_saved_local", final_size)
            new_gb = (used_bytes + final_size) / (1024 ** 3)
            log(f"SAVED [Local] {final_path.name} ({mb:.1f} MB) -> {date_folder}/ | Output usage: {new_gb:.2f}/{self.args.max_output_gb:.1f} GB")
            if not fits and not self.rclone_enabled:
                log("WARN: Output cap reached, keeping this file and stopping the session.")
                self.storage_full.set()
        else:
            self._inc_stat("dropped_full")
            used_gb = used_bytes / (1024 ** 3)
            log(
                f"WARN: Output cap reached ({used_gb:.2f}/{self.args.max_output_gb:.1f} GB). "
                f"Removing {final_path.name} ({mb:.1f} MB) to protect Kaggle 20 GB limit."
            )
            try:
                final_path.unlink()
            except OSError:
                pass
            if not self.rclone_enabled:
                self.storage_full.set()

    def _record_user_loop(self, user: str, initial_room_id: str) -> None:
        api = TikTokAPI(proxy=None, cookies=self.cookies)
        room_id = initial_room_id
        seg_index = 0
        seg_max_seconds = self.args.segment_minutes * 60
        seg_max_bytes = int(self.args.segment_max_mb * 1024 * 1024)

        try:
            while not self.stop_event.is_set() and not self.storage_full.is_set():
                try:
                    if not api.is_room_alive(room_id):
                        log(f"@{user}: stream ended (room {room_id}).")
                        break
                    live_url = api.get_live_url(room_id)
                    if not live_url:
                        log(f"@{user}: no live stream URL returned.")
                        break
                except (UserLiveError, LiveNotFound) as e:
                    log(f"@{user}: stopped ({e}).")
                    break
                except Exception as e:
                    log(f"@{user}: error fetching live URL ({e}).")
                    break

                seg_index += 1
                vn_now = now_vn()
                date_folder = vn_now.strftime("%Y-%m-%d")
                stamp = vn_now.strftime("%Y.%m.%d_%H-%M-%S")
                seg_file = self.temp_dir / f"TK_{user}_{stamp}_flv.mp4"
                log(f"RECORDING @{user} (seg {seg_index}, room {room_id}) -> {seg_file.name}")

                written = 0
                buf = bytearray()
                seg_start = time.time()
                stream_ended = False

                try:
                    with open(seg_file, "wb") as out:
                        for chunk in api.download_live_stream(live_url):
                            buf.extend(chunk)
                            if len(buf) >= BUFFER_BYTES:
                                out.write(buf)
                                written += len(buf)
                                buf.clear()

                            if self.stop_event.is_set() or self.storage_full.is_set():
                                break
                            if seg_max_seconds > 0 and (time.time() - seg_start) >= seg_max_seconds:
                                log(f"@{user}: segment time cap ({self.args.segment_minutes}m) reached, rotating.")
                                break
                            if seg_max_bytes > 0 and (written + len(buf)) >= seg_max_bytes:
                                log(f"@{user}: segment size cap ({self.args.segment_max_mb}MB) reached, rotating.")
                                break
                        else:
                            stream_ended = True

                        if buf:
                            out.write(buf)
                            written += len(buf)
                            buf.clear()
                        out.flush()
                except Exception as e:
                    log(f"@{user}: stream interrupted after {written / (1024 * 1024):.1f} MB ({type(e).__name__}: {e})")

                self._inc_stat("segments_recorded")
                self.upload_queue.put((user, date_folder, seg_file))

                if self.stop_event.is_set() or self.storage_full.is_set():
                    break

                if stream_ended:
                    time.sleep(3)
                    try:
                        if not api.is_room_alive(room_id):
                            log(f"@{user}: live finished cleanly.")
                            break
                    except Exception:
                        break
        finally:
            with self.active_lock:
                self.active_recorders.pop(user, None)

    def _probe_single_user(self, user: str) -> Optional[tuple]:
        if self.stop_event.is_set() or self.storage_full.is_set():
            return None
        time.sleep(random.uniform(self.args.jitter_min, self.args.jitter_max))
        if self.stop_event.is_set():
            return None

        api = self._get_scanner_api()
        try:
            room_id = api.get_room_id_from_user(user)
            if room_id and api.is_room_alive(room_id):
                return (user, room_id)
        except IPBlockedByWAF:
            self._inc_stat("waf_hits")
            return ("__WAF__", user)
        except (UserLiveError, LiveNotFound):
            return None
        except Exception as e:
            if self.args.verbose:
                log(f"Probe error @{user}: {type(e).__name__}: {e}")
        return None

    def _start_recorder_if_idle(self, user: str, room_id: str) -> None:
        with self.active_lock:
            existing = self.active_recorders.get(user)
            if existing and existing.is_alive():
                return
            if len(self.active_recorders) >= self.args.max_concurrent_recordings:
                log(f"WARN: Max concurrent recordings ({self.args.max_concurrent_recordings}) reached, deferring @{user}.")
                return
            t = threading.Thread(
                target=self._record_user_loop,
                args=(user, room_id),
                name=f"rec-{user}",
                daemon=False,
            )
            self.active_recorders[user] = t
            t.start()
            self._inc_stat("live_detected")

    def run(self) -> int:
        log(
            f"Starting KaggleRunner | users={len(self.usernames)} | "
            f"max_hours={self.args.max_runtime_hours} | "
            f"scan_workers={self.args.scan_workers} | "
            f"seg={self.args.segment_minutes}m/{self.args.segment_max_mb}MB"
        )
        self._verify_login_nonblocking()

        uploader = threading.Thread(target=self._upload_worker, name="uploader", daemon=False)
        uploader.start()

        waf_backoff = 0

        try:
            while not self.stop_event.is_set():
                remaining = self.deadline - time.time()
                if remaining <= 0:
                    log("Reached max runtime deadline. Initiating graceful shutdown...")
                    self.stop_event.set()
                    break

                if self.storage_full.is_set():
                    log("Local output quota full (and no rclone). Initiating graceful shutdown...")
                    self.stop_event.set()
                    break

                with self.active_lock:
                    active_set = {u for u, t in self.active_recorders.items() if t.is_alive()}

                to_scan = [u for u in self.usernames if u not in active_set]
                random.shuffle(to_scan)

                round_start = time.time()
                waf_this_round = 0
                live_this_round = 0

                if to_scan:
                    with ThreadPoolExecutor(max_workers=self.args.scan_workers) as pool:
                        futures = [pool.submit(self._probe_single_user, u) for u in to_scan]
                        for fut in as_completed(futures):
                            if self.stop_event.is_set():
                                break
                            res = fut.result()
                            if not res:
                                continue
                            if res[0] == "__WAF__":
                                waf_this_round += 1
                            else:
                                user, room_id = res
                                live_this_round += 1
                                log(f"LIVE FOUND: @{user} (room {room_id})")
                                self._start_recorder_if_idle(user, room_id)

                self._inc_stat("scan_rounds")
                elapsed_round = time.time() - round_start
                with self.active_lock:
                    active_now = list(self.active_recorders.keys())

                log(
                    f"Round #{self.stats['scan_rounds']} done in {elapsed_round:.1f}s | "
                    f"scanned={len(to_scan)} | new_live={live_this_round} | "
                    f"recording={len(active_now)} {active_now[:6]} | "
                    f"queue={self.upload_queue.qsize()} | "
                    f"rem={remaining / 3600:.2f}h"
                )

                if waf_this_round > 0:
                    waf_backoff = min(300, max(60, waf_backoff * 2 if waf_backoff else 60))
                    log(f"WARN: Hit WAF {waf_this_round}x this round -> cooling down {waf_backoff}s.")
                    sleep_s = waf_backoff
                else:
                    waf_backoff = 0
                    sleep_s = self.args.scan_interval

                if self.args.max_rounds and self.stats["scan_rounds"] >= self.args.max_rounds:
                    log(f"Reached --max-rounds ({self.args.max_rounds}). Stopping.")
                    self.stop_event.set()
                    break

                self.stop_event.wait(timeout=min(sleep_s, max(0, self.deadline - time.time())))
        finally:
            self.stop_event.set()
            log("Waiting for active recorders to flush current segments...")
            with self.active_lock:
                threads = list(self.active_recorders.values())
            for t in threads:
                t.join(timeout=120)

            log(f"Waiting for upload queue ({self.upload_queue.qsize()} pending)...")
            self.upload_queue.put(None)
            uploader.join(timeout=900)

            self._print_summary()

        return 0

    def _print_summary(self) -> None:
        up_gb = self.stats["bytes_uploaded"] / (1024 ** 3)
        loc_gb = self.stats["bytes_saved_local"] / (1024 ** 3)
        out_gb = dir_size_bytes(self.quota_root) / (1024 ** 3)
        log("=" * 60)
        log("SESSION SUMMARY")
        log(f"  Runtime           : {(time.time() - self.start_time) / 3600:.2f} h")
        log(f"  Scan rounds       : {self.stats['scan_rounds']}")
        log(f"  Lives detected    : {self.stats['live_detected']}")
        log(f"  Segments recorded : {self.stats['segments_recorded']}")
        log(f"  Uploaded (Drive)  : {self.stats['uploaded_rclone']} ({up_gb:.2f} GB)")
        log(f"  Saved (Local)     : {self.stats['saved_local']} ({loc_gb:.2f} GB)")
        log(f"  Discarded (<100KB): {self.stats['discarded_small']}")
        log(f"  Dropped (cap full): {self.stats['dropped_full']}")
        log(f"  WAF hits          : {self.stats['waf_hits']}")
        log(f"  Final output size : {out_gb:.2f} GB / {self.args.max_output_gb:.1f} GB cap")
        log("=" * 60)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="TikTok LIVE recorder optimized for Kaggle Save Version")
    p.add_argument("--usernames", required=True, help="Path to shard username file")
    p.add_argument("--cookies", default=str(SRC_DIR / "cookies.json"), help="Path to TikTok cookies JSON")
    p.add_argument("--temp-dir", default="/tmp/tiktok_rec", help="Temporary capture directory")
    p.add_argument("--output-dir", default="/kaggle/working/videos", help="Fallback local output directory")
    p.add_argument("--quota-root", default="/kaggle/working", help="Root directory checked against --max-output-gb")
    p.add_argument("--max-output-gb", type=float, default=17.5, help="Hard local output cap in GB (Kaggle limit is 20 GB)")
    p.add_argument("--keep-on-full", action="store_true", help="At the output cap, keep the last files and stop instead of deleting them")
    p.add_argument("--rclone-remote", default="", help="rclone destination, e.g. gdrive:TikTok_Kaggle")
    p.add_argument("--rclone-conf", default="", help="Path to rclone.conf")
    p.add_argument("--max-runtime-hours", type=float, default=11.3, help="Graceful stop before Kaggle 12h timeout")
    p.add_argument("--scan-workers", type=int, default=3, help="Concurrent probe threads")
    p.add_argument("--scan-interval", type=int, default=25, help="Seconds to wait between scan rounds")
    p.add_argument("--jitter-min", type=float, default=0.7, help="Min per-request jitter in seconds")
    p.add_argument("--jitter-max", type=float, default=1.4, help="Max per-request jitter in seconds")
    p.add_argument("--segment-minutes", type=int, default=45, help="Rotate recording every N minutes")
    p.add_argument("--segment-max-mb", type=int, default=1200, help="Rotate recording every N MB")
    p.add_argument("--max-concurrent-recordings", type=int, default=12, help="Max simultaneous live recordings")
    p.add_argument("--proxy", default=None, help="Optional HTTP proxy for room_id lookups")
    p.add_argument("--max-rounds", type=int, default=0, help="Stop after N scan rounds (0 = unlimited, for testing)")
    p.add_argument("--verbose", action="store_true", help="Log individual probe exceptions")
    return p


def main() -> int:
    args = build_parser().parse_args()
    runner = KaggleRecorderRunner(args)

    def _handle_sig(signum, _frame):
        log(f"Received signal {signum}, shutting down gracefully...")
        runner.stop_event.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)
    rc = runner.run()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(rc)


if __name__ == "__main__":
    sys.exit(main())
