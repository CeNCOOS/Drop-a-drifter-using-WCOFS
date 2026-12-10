#!/usr/bin/env python3
"""
Compute-side worker for Drop a Drifter.

Run this on the machine that has OceanTracker + run_wcofs_drift.py (keep
drifter_worker.py, nc_to_json.py and run_wcofs_drift.py in the same folder).
It makes OUTBOUND HTTPS calls to the job API only - no inbound ports to open,
no shared filesystem, so it works from behind a firewall/NAT.

    pip install requests
    set DRIFTER_WORKER_TOKEN=<same token the API was started with>
    python drifter_worker.py --api-base https://your-site.org/api

Loop:  claim next queued job  ->  write its spec as request.json  ->
       run run_wcofs_drift.py (heartbeating so the API knows we're alive)  ->
       convert tracks_rectangular_*.nc into the viewer's JSON  ->  upload.

If this process dies mid-job the API notices the missing heartbeats and
re-queues the job; the claim token stops a stale worker from overwriting a
newer worker's result.

Testing the plumbing without OceanTracker / WCOFS downloads:
    python drifter_worker.py --api-base http://127.0.0.1:8000/api --once \
        --replay-nc tracks_rectangular_000.nc
"""
import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import time
import traceback
from pathlib import Path

import requests

import nc_to_json

HERE = Path(__file__).resolve().parent

# Friendly progress text derived from run_wcofs_drift.py / OceanTracker output.
# Only these fixed phrases are ever sent to users - raw log lines (which can
# contain local paths) never leave this machine.
STAGES = [
    ("peeking at", "Checking ocean model data"),
    ("downloading", "Downloading ocean model data"),
    ("already have", "Downloading ocean model data"),
    ('Starting "', "Running trajectory model"),
    ("wrote ", "Finishing up"),
]


def log(msg):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


class JobFailed(Exception):
    """Carries a message that is safe to show the end user."""

    def __init__(self, user_message):
        super().__init__(user_message)
        self.user_message = user_message


class JobLost(Exception):
    """The API says this job isn't ours any more (lease expired / re-queued)."""


class Api:
    def __init__(self, base, token):
        self.base = base.rstrip("/")
        self.s = requests.Session()
        self.s.headers["Authorization"] = f"Bearer {token}"

    def claim(self):
        r = self.s.post(f"{self.base}/worker/claim", timeout=30)
        if r.status_code == 204:
            return None
        r.raise_for_status()
        return r.json()

    def _job(self, jid, action, token, headers=None, **kw):
        return self.s.post(f"{self.base}/worker/jobs/{jid}/{action}",
                           headers={"X-Claim-Token": token, **(headers or {})}, **kw)

    def heartbeat(self, jid, token, message=None):
        r = self._job(jid, "heartbeat", token, json={"message": message} if message else None, timeout=30)
        if r.status_code == 409:
            return False
        r.raise_for_status()
        return True

    def complete(self, jid, token, result):
        r = self._job(jid, "complete", token, data=json.dumps(result),
                      headers={"Content-Type": "application/json"}, timeout=300)
        if r.status_code == 409:
            raise JobLost()
        r.raise_for_status()

    def fail(self, jid, token, error):
        r = self._job(jid, "fail", token, json={"error": error}, timeout=30)
        if r.status_code not in (204, 409):
            r.raise_for_status()


def stage_from_log(log_path):
    try:
        lines = log_path.read_bytes()[-4000:].decode("utf-8", "replace").splitlines()
    except OSError:
        return None
    for line in reversed(lines):
        for needle, text in STAGES:
            if needle in line:
                return text
    return None


def run_oceantracker(args, api, jid, token, workdir):
    """Run run_wcofs_drift.py as a subprocess (so a crash or a hang can't take
    the worker down with it), heartbeating while it runs."""
    run_script = Path(args.run_script)
    cmd = [sys.executable, str(run_script), str(workdir / "request.json"), "--work-dir", str(workdir)]
    env = dict(os.environ, PYTHONUNBUFFERED="1")
    log_path = workdir / "run.log"
    started = time.monotonic()
    last_beat = 0.0
    with open(log_path, "wb") as logf:
        proc = subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT, env=env, cwd=str(run_script.parent))
        try:
            while True:
                try:
                    rc = proc.wait(timeout=min(5.0, args.heartbeat_seconds))
                    break
                except subprocess.TimeoutExpired:
                    pass
                now = time.monotonic()
                if now - started > args.job_timeout_hours * 3600:
                    raise JobFailed("The computation took too long and was stopped.")
                if now - last_beat >= args.heartbeat_seconds:
                    if not api.heartbeat(jid, token, stage_from_log(log_path)):
                        raise JobLost()
                    last_beat = now
        finally:
            if proc.poll() is None:
                proc.kill()
    if rc != 0:
        log(f"run_wcofs_drift.py exited with code {rc}; see {log_path}")
        raise JobFailed("The trajectory computation failed. Please check your inputs or try again later.")
    found = sorted((workdir / "output").glob("tracks_rectangular_*.nc"))
    if not found:
        raise JobFailed("The computation finished but produced no tracks.")
    return found[-1]


def label_tracks(tracks, drifters, tol_deg=1e-3):
    """Attach each track's drifter id by matching its release point.

    Matching by position (rather than trusting output order) matters because
    OceanTracker silently drops release points that fall outside its grid; by
    position we can tell the user *which* ones were dropped."""
    wcofs = [d for d in drifters if d["model"] == "WCOFS"]
    used = set()
    for t in tracks:
        lon0, lat0 = t["lon"][0], t["lat"][0]
        best, best_d = None, None
        for i, d in enumerate(wcofs):
            if i in used:
                continue
            dist = max(abs(d["lon"] - lon0), abs(d["lat"] - lat0))
            if best_d is None or dist < best_d:
                best, best_d = i, dist
        if best is not None and best_d <= tol_deg:
            used.add(best)
            t["label"] = wcofs[best]["id"]
            t["role"] = "ensemble" if wcofs[best].get("ensemble_of") else "primary"
        else:
            t["label"], t["role"] = f"track {t['id']}", "primary"
    return [f"{d['id']} was outside the model's valid area and could not be tracked."
            for i, d in enumerate(wcofs) if i not in used]


def build_result(nc_path, spec):
    result = nc_to_json.tracks_from_nc(nc_path, request_id=spec["request_id"])
    result["warnings"] = label_tracks(result["tracks"], spec["drifters"])
    result["request"] = {"direction": spec["direction"], "anchor_time_utc": spec["anchor_time_utc"],
                         "duration_hours": spec["duration_hours"],
                         "n_drifters": sum(1 for d in spec["drifters"] if not d.get("ensemble_of")),
                         "ensemble": spec["ensemble"]}
    return result


def process(args, api, job):
    jid, token, spec = job["request_id"], job["claim_token"], job["spec"]
    log(f"claimed {jid} ({len(spec['drifters'])} drifters, {spec['direction']}, {spec['duration_hours']} h)")
    workdir = Path(args.work_root) / jid
    workdir.mkdir(parents=True, exist_ok=True)
    (workdir / "request.json").write_text(json.dumps(spec, indent=2))
    t0 = time.monotonic()
    try:
        if args.replay_nc:
            nc_path = Path(args.replay_nc)
            api.heartbeat(jid, token, "Replaying a stored result (test mode)")
        else:
            nc_path = run_oceantracker(args, api, jid, token, workdir)
        api.complete(jid, token, build_result(nc_path, spec))
        log(f"completed {jid} in {time.monotonic() - t0:.0f}s")
    except JobLost:
        log(f"job {jid} is no longer ours (lease expired / re-queued) - abandoning it")
    except JobFailed as e:
        log(f"job {jid} failed: {e.user_message}")
        api.fail(jid, token, e.user_message)
    except requests.RequestException as e:
        log(f"network problem talking to the API for {jid}: {e} - the lease will expire and the job will be re-queued")
    except Exception:
        log(f"unexpected error in job {jid}:\n{traceback.format_exc()}")
        try:
            api.fail(jid, token, "An unexpected error occurred while computing this request.")
        except requests.RequestException:
            pass
    finally:
        if not args.keep_downloads:
            shutil.rmtree(workdir / "wcofs_nc", ignore_errors=True)   # ~350 MB per file


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--api-base", default=os.environ.get("DRIFTER_API_BASE"), help="e.g. https://your-site.org/api")
    ap.add_argument("--token", default=os.environ.get("DRIFTER_WORKER_TOKEN"))
    ap.add_argument("--run-script", default=str(HERE / "run_wcofs_drift.py"))
    ap.add_argument("--work-root", default=str(HERE / "worker_runs"))
    ap.add_argument("--poll-seconds", type=float, default=10)
    ap.add_argument("--heartbeat-seconds", type=float, default=30)
    ap.add_argument("--job-timeout-hours", type=float, default=12)
    ap.add_argument("--once", action="store_true", help="handle at most one job, then exit")
    ap.add_argument("--replay-nc", help="skip OceanTracker; convert this existing tracks file (pipeline testing)")
    ap.add_argument("--keep-downloads", action="store_true", help="don't delete downloaded WCOFS files after each job")
    args = ap.parse_args()
    if not args.api_base or not args.token:
        ap.error("--api-base and a token (--token or DRIFTER_WORKER_TOKEN) are required")

    api = Api(args.api_base, args.token)
    failures = 0
    log(f"worker started, polling {args.api_base}")
    try:
        while True:
            try:
                job = api.claim()
                failures = 0
            except requests.RequestException as e:
                wait = min(300, 5 * 2 ** failures)
                failures += 1
                log(f"can't reach the API ({e}); retrying in {wait}s")
                time.sleep(wait)
                continue
            if job is None:
                if args.once:
                    log("no queued jobs")
                    return
                time.sleep(args.poll_seconds + random.uniform(0, 2))
                continue
            process(args, api, job)
            if args.once:
                return
    except KeyboardInterrupt:
        log("stopping")


if __name__ == "__main__":
    main()
