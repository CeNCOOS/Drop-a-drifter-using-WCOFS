#!/usr/bin/env python3
"""
Drop-a-Drifter job API.

One UUID names one request everywhere: the form generates it, this API stores
the job under it, the compute worker claims it by it, and the viewer fetches
results by it. See DRIFTER_SERVICE_README.md for the full picture.

    pip install -r requirements.txt
    export DRIFTER_WORKER_TOKEN="a-long-random-string"
    uvicorn app:create_app --factory --host 127.0.0.1 --port 8000

    # housekeeping (run from cron / Task Scheduler):
    python app.py purge --days 30

BROWSER-FACING (public)
  POST /api/jobs                  submit a request (the form's JSON)
  GET  /api/jobs/{id}             status: queued | running | done | failed
  GET  /api/jobs/{id}/tracks      results (only once done)

WORKER-FACING (compute machine only; Authorization: Bearer <DRIFTER_WORKER_TOKEN>)
  POST /api/worker/claim                      take the next queued job (204 if none)
  POST /api/worker/jobs/{id}/heartbeat        "still working" (+ optional message)
  POST /api/worker/jobs/{id}/complete         upload tracks JSON
  POST /api/worker/jobs/{id}/fail             report failure
  (the last three also need X-Claim-Token from the claim response)

Security model, in short: the browser's JSON is treated as *user intent only*.
Only direction / anchor time / duration / drifter lat+lon are read from it;
everything the worker acts on (times, model assignment, ensemble members,
ids) is recomputed here. Nothing from the request is ever executed or used
as a path.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import math
import os
import re
import secrets
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Literal, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from starlette.concurrency import run_in_threadpool

UTC = timezone.utc

# ---------------------------------------------------------------------------
# Limits / domain rules. These mirror the webform's rules - but are enforced
# HERE too, because anything the browser checks can be bypassed.
# ---------------------------------------------------------------------------
MAX_PRIMARY_DRIFTERS = 20
MIN_HOURS, MAX_HOURS = 3, 720                 # 3 h .. 30 days
MAX_BACK_DAYS, MAX_FORWARD_DAYS = 730, 2      # 2 years back, 2 days ahead
MAX_REQUEST_BYTES = 64 * 1024
MAX_RESULT_BYTES = 25 * 1024 * 1024
# Placeholder bounding box (lat_min, lat_max, lon_min, lon_max) for the area the
# form's map covers. Tune to the real WCOFS domain you want to accept.
BBOX = (30.0, 44.0, -130.0, -114.0)
# Keep in sync with BAY_MODEL_ZONES in the form: (lon_min, lon_max, lat_min, lat_max)
BAY_ZONES = [
    (-122.475, -122.44, 37.815, 37.865),
    (-122.385, -122.30, 37.77, 37.835),
    (-122.29, -122.06, 37.43, 37.60),
    (-122.49, -122.29, 37.95, 38.10),
    (-122.09, -121.95, 38.00, 38.08),
]
ENSEMBLE_N, ENSEMBLE_RADIUS_KM = 8, 1.0       # for single-drifter requests
UUID4_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")


@dataclass
class Settings:
    data_dir: Path
    worker_token: str = ""
    max_queued: int = 50
    lease_seconds: int = 600            # worker must heartbeat within this
    max_attempts: int = 3               # re-queues after a lost worker
    supported_models: frozenset = frozenset({"WCOFS"})
    cors_origins: tuple = ()
    web_dir: Optional[Path] = None      # serve the form/viewer too (local testing)
    enable_docs: bool = False
    now: Callable[[], float] = time.time  # injectable clock, for tests

    @classmethod
    def from_env(cls) -> "Settings":
        e = os.environ.get
        return cls(
            data_dir=Path(e("DRIFTER_DATA_DIR", "./data")),
            worker_token=e("DRIFTER_WORKER_TOKEN", ""),
            max_queued=int(e("DRIFTER_MAX_QUEUED", "50")),
            lease_seconds=int(e("DRIFTER_LEASE_SECONDS", "600")),
            cors_origins=tuple(o for o in e("DRIFTER_CORS_ORIGINS", "").split(",") if o),
            web_dir=Path(e("DRIFTER_WEB_DIR")) if e("DRIFTER_WEB_DIR") else None,
            enable_docs=e("DRIFTER_ENABLE_DOCS", "") == "1",
        )


# ---------------------------------------------------------------------------
# Request validation + normalisation
# ---------------------------------------------------------------------------
class DrifterIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    lat: float = Field(ge=-90, le=90, allow_inf_nan=False)
    lon: float = Field(ge=-180, le=180, allow_inf_nan=False)
    # The form marks the ensemble members it generated for n=1; we drop those
    # and regenerate our own, so a client can't inflate its own compute cost.
    ensemble_of: Optional[str] = Field(default=None, max_length=64)


class JobRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")   # unknown/computed fields are ignored, never trusted
    schema_version: Literal[1]
    request_id: str
    direction: Literal["forward", "backward"]
    anchor_time_utc: datetime
    duration_hours: int = Field(ge=MIN_HOURS, le=MAX_HOURS)
    drifters: list[DrifterIn] = Field(min_length=1, max_length=40)
    disclaimer_acknowledged: Literal[True]

    @field_validator("request_id")
    @classmethod
    def _uuid4(cls, v: str) -> str:
        v = v.strip().lower()
        if not UUID4_RE.match(v):
            raise ValueError("must be a version-4 UUID")
        return v

    @field_validator("anchor_time_utc")
    @classmethod
    def _aware(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("must include a timezone (e.g. a trailing Z)")
        return v.astimezone(UTC).replace(microsecond=0)


class RequestError(Exception):
    def __init__(self, errors: list[str]):
        self.errors = errors


def friendly_errors(exc: ValidationError) -> list[str]:
    out = []
    for e in exc.errors():
        loc = ".".join(str(p) for p in e["loc"])
        msg = e["msg"]
        if loc.endswith("disclaimer_acknowledged"):
            msg = "you must acknowledge the disclaimer"
        out.append(f"{loc}: {msg}" if loc else msg)
    return out[:20]


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def in_bay(lat: float, lon: float) -> bool:
    return any(a <= lon <= b and c <= lat <= d for a, b, c, d in BAY_ZONES)


def ensemble_points(lat: float, lon: float):
    d_lat = ENSEMBLE_RADIUS_KM / 111.0
    d_lon = ENSEMBLE_RADIUS_KM / (111.320 * math.cos(math.radians(lat)))
    for i in range(ENSEMBLE_N):
        ang = 2 * math.pi * i / ENSEMBLE_N
        yield lat + d_lat * math.sin(ang), lon + d_lon * math.cos(ang)


def normalize(req: JobRequest, settings: Settings, now: datetime) -> tuple[dict, str]:
    """Turn validated user intent into the job spec the worker will run.
    Returns (spec, payload_hash). The hash covers everything except the id,
    so an identical re-submission is recognised as a retry."""
    errors: list[str] = []
    primary = [d for d in req.drifters if not d.ensemble_of]
    if not primary:
        errors.append("drifters: at least one drifter is required")
    if len(primary) > MAX_PRIMARY_DRIFTERS:
        errors.append(f"drifters: at most {MAX_PRIMARY_DRIFTERS} per request (got {len(primary)})")

    anchor = req.anchor_time_utc
    if anchor < now - timedelta(days=MAX_BACK_DAYS):
        errors.append("anchor_time_utc: cannot be more than 2 years in the past")
    if anchor > now + timedelta(days=MAX_FORWARD_DAYS):
        errors.append("anchor_time_utc: cannot be more than 2 days in the future")

    lat_min, lat_max, lon_min, lon_max = BBOX
    drifters = []
    for i, d in enumerate(primary[:MAX_PRIMARY_DRIFTERS]):
        lat, lon = round(d.lat, 5), round(d.lon, 5)
        if not (lat_min <= lat <= lat_max and lon_min <= lon <= lon_max):
            errors.append(f"drifter {i + 1}: ({lat}, {lon}) is outside the supported region")
        model = "SFBOFS" if in_bay(lat, lon) else "WCOFS"
        if model not in settings.supported_models:
            errors.append(f"drifter {i + 1}: starts inside San Francisco Bay, which isn't supported yet")
        drifters.append({"id": f"d{i}", "lat": lat, "lon": lon, "model": model})
    if errors:
        raise RequestError(errors)

    if len(drifters) == 1:  # single drifter -> uncertainty ensemble, generated server-side
        base = drifters[0]
        for k, (lat, lon) in enumerate(ensemble_points(base["lat"], base["lon"])):
            drifters.append({"id": f"d0_e{k}", "lat": round(lat, 5), "lon": round(lon, 5),
                             "model": "SFBOFS" if in_bay(lat, lon) else "WCOFS", "ensemble_of": "d0"})

    dur = timedelta(hours=req.duration_hours)
    start, end = (anchor, anchor + dur) if req.direction == "forward" else (anchor - dur, anchor)
    spec = {
        "schema_version": 1,
        "request_id": req.request_id,
        "direction": req.direction,
        "anchor_time_utc": iso(anchor),
        "duration_hours": req.duration_hours,
        "computed": {"start_time_utc": iso(start), "end_time_utc": iso(end)},
        "ensemble": len(primary) == 1,
        "drifters": drifters,
    }
    digest = hashlib.sha256(json.dumps({**spec, "request_id": None}, sort_keys=True).encode()).hexdigest()
    return spec, digest


# ---------------------------------------------------------------------------
# Job store (SQLite). Single source of truth for job state.
# ---------------------------------------------------------------------------
SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
  id TEXT PRIMARY KEY,
  status TEXT NOT NULL,              -- queued | running | done | failed
  payload_hash TEXT NOT NULL,
  spec TEXT NOT NULL,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL,
  lease_expires_at REAL,
  claim_token TEXT,
  attempts INTEGER NOT NULL DEFAULT 0,
  message TEXT,
  error TEXT
);
CREATE INDEX IF NOT EXISTS jobs_status_created ON jobs(status, created_at);
"""


class JobStore:
    def __init__(self, settings: Settings):
        self.s = settings
        self.results_dir = settings.data_dir / "results"
        self.results_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = settings.data_dir / "jobs.db"
        con = sqlite3.connect(self.db_path, timeout=30)   # executescript() manages its own commit
        try:
            con.executescript(SCHEMA)
        finally:
            con.close()

    @contextmanager
    def _tx(self):
        con = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
        try:
            con.execute("BEGIN IMMEDIATE")
            yield con
            con.execute("COMMIT")
        except BaseException:
            try:
                con.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            con.close()

    def _result_path(self, job_id: str) -> Path:
        return self.results_dir / f"{job_id}.json"   # job_id is a validated UUID, never a user path

    def _reap(self, con, now: float):
        """Re-queue jobs whose worker went silent; fail them after too many tries."""
        con.execute("UPDATE jobs SET status='queued', claim_token=NULL, message='re-queued after worker timeout', updated_at=? "
                    "WHERE status='running' AND lease_expires_at < ? AND attempts < ?", (now, now, self.s.max_attempts))
        con.execute("UPDATE jobs SET status='failed', claim_token=NULL, error='The computation did not finish (worker lost).', updated_at=? "
                    "WHERE status='running' AND lease_expires_at < ? AND attempts >= ?", (now, now, self.s.max_attempts))

    # --- browser-facing -----------------------------------------------------
    def create(self, spec: dict, payload_hash: str) -> tuple[str, str]:
        """-> ('created'|'exists'|'conflict'|'full', status)"""
        now = self.s.now()
        with self._tx() as con:
            self._reap(con, now)
            row = con.execute("SELECT status, payload_hash FROM jobs WHERE id=?", (spec["request_id"],)).fetchone()
            if row:
                return ("exists" if row["payload_hash"] == payload_hash else "conflict"), row["status"]
            queued = con.execute("SELECT COUNT(*) FROM jobs WHERE status='queued'").fetchone()[0]
            if queued >= self.s.max_queued:
                return "full", "none"
            con.execute("INSERT INTO jobs (id,status,payload_hash,spec,created_at,updated_at) VALUES (?,?,?,?,?,?)",
                        (spec["request_id"], "queued", payload_hash, json.dumps(spec), now, now))
            return "created", "queued"

    def get(self, job_id: str) -> Optional[dict]:
        now = self.s.now()
        with self._tx() as con:
            self._reap(con, now)
            row = con.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not row:
                return None
            out = {
                "request_id": row["id"], "status": row["status"],
                "created_at": iso(datetime.fromtimestamp(row["created_at"], UTC)),
                "updated_at": iso(datetime.fromtimestamp(row["updated_at"], UTC)),
                "message": row["message"], "error": row["error"],
            }
            if row["status"] == "queued":
                out["queue_position"] = 1 + con.execute(
                    "SELECT COUNT(*) FROM jobs WHERE status='queued' AND created_at < ?", (row["created_at"],)).fetchone()[0]
            if row["status"] == "done":
                out["tracks_url"] = f"/api/jobs/{row['id']}/tracks"
            return out

    # --- worker-facing ------------------------------------------------------
    def claim(self) -> Optional[dict]:
        now = self.s.now()
        with self._tx() as con:
            self._reap(con, now)
            row = con.execute("SELECT id, spec FROM jobs WHERE status='queued' ORDER BY created_at LIMIT 1").fetchone()
            if not row:
                return None
            token = secrets.token_urlsafe(24)
            con.execute("UPDATE jobs SET status='running', claim_token=?, attempts=attempts+1, lease_expires_at=?, "
                        "message='starting', updated_at=? WHERE id=?", (token, now + self.s.lease_seconds, now, row["id"]))
            return {"request_id": row["id"], "claim_token": token, "spec": json.loads(row["spec"])}

    def _owned(self, con, job_id: str, token: str):
        row = con.execute("SELECT status, claim_token FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row or row["status"] != "running" or not token or not hmac.compare_digest(row["claim_token"] or "", token):
            return False
        return True

    def heartbeat(self, job_id: str, token: str, message: Optional[str]) -> bool:
        now = self.s.now()
        with self._tx() as con:
            if not self._owned(con, job_id, token):
                return False
            con.execute("UPDATE jobs SET lease_expires_at=?, updated_at=?, message=COALESCE(?, message) WHERE id=?",
                        (now + self.s.lease_seconds, now, (message or None) and message[:200], job_id))
            return True

    def complete(self, job_id: str, token: str, result_bytes: bytes) -> bool:
        now = self.s.now()
        with self._tx() as con:
            if not self._owned(con, job_id, token):
                return False
            tmp = self._result_path(job_id).with_suffix(".tmp")
            tmp.write_bytes(result_bytes)
            os.replace(tmp, self._result_path(job_id))
            con.execute("UPDATE jobs SET status='done', claim_token=NULL, lease_expires_at=NULL, message='done', updated_at=? WHERE id=?",
                        (now, job_id))
            return True

    def fail(self, job_id: str, token: str, error: str) -> bool:
        now = self.s.now()
        with self._tx() as con:
            if not self._owned(con, job_id, token):
                return False
            con.execute("UPDATE jobs SET status='failed', claim_token=NULL, lease_expires_at=NULL, error=?, updated_at=? WHERE id=?",
                        (error[:300], now, job_id))
            return True

    def result_path_if_done(self, job_id: str) -> tuple[Optional[str], Optional[Path]]:
        with self._tx() as con:
            row = con.execute("SELECT status FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            return None, None
        p = self._result_path(job_id)
        return row["status"], (p if row["status"] == "done" and p.exists() else None)

    def purge(self, older_than_days: float) -> int:
        """Delete finished jobs (done/failed) and their result files."""
        cutoff = self.s.now() - older_than_days * 86400
        with self._tx() as con:
            rows = con.execute("SELECT id FROM jobs WHERE status IN ('done','failed') AND updated_at < ?", (cutoff,)).fetchall()
            for r in rows:
                self._result_path(r["id"]).unlink(missing_ok=True)
                con.execute("DELETE FROM jobs WHERE id=?", (r["id"],))
        return len(rows)


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------
async def read_limited(request: Request, limit: int) -> bytes:
    cl = request.headers.get("content-length")
    if cl and cl.isdigit() and int(cl) > limit:
        raise HTTPException(413, "request too large")
    chunks, total = [], 0
    async for chunk in request.stream():
        total += len(chunk)
        if total > limit:
            raise HTTPException(413, "request too large")
        chunks.append(chunk)
    return b"".join(chunks)


def parse_job_id(raw: str) -> str:
    raw = raw.lower()
    if not UUID4_RE.match(raw):
        raise HTTPException(404, "not found")     # same answer as "unknown id": nothing to probe
    return raw


def create_app(settings: Optional[Settings] = None) -> FastAPI:
    s = settings or Settings.from_env()
    s.data_dir.mkdir(parents=True, exist_ok=True)
    store = JobStore(s)
    docs = {} if s.enable_docs else {"docs_url": None, "redoc_url": None, "openapi_url": None}
    app = FastAPI(title="Drop a Drifter job API", **docs)
    if s.cors_origins:
        app.add_middleware(CORSMiddleware, allow_origins=list(s.cors_origins),
                           allow_methods=["GET", "POST"], allow_headers=["Content-Type"])

    def require_worker(authorization: str = Header(default="")):
        if not s.worker_token:
            raise HTTPException(503, "worker endpoints are disabled (DRIFTER_WORKER_TOKEN not set)")
        if not hmac.compare_digest(authorization.encode(), f"Bearer {s.worker_token}".encode()):
            raise HTTPException(401, "unauthorized")

    @app.get("/api/health")
    def health():
        return {"ok": True}

    # ----- browser-facing ---------------------------------------------------
    @app.post("/api/jobs")
    async def submit_job(request: Request):
        body = await read_limited(request, MAX_REQUEST_BYTES)
        try:
            req = JobRequest.model_validate_json(body)
        except ValidationError as e:
            return JSONResponse({"errors": friendly_errors(e)}, status_code=422)
        try:
            spec, digest = normalize(req, s, datetime.fromtimestamp(s.now(), UTC))
        except RequestError as e:
            return JSONResponse({"errors": e.errors}, status_code=422)

        outcome, status = await run_in_threadpool(store.create, spec, digest)
        if outcome == "conflict":
            return JSONResponse({"errors": ["request_id was already used for a different request"]}, status_code=409)
        if outcome == "full":
            return JSONResponse({"errors": ["The queue is full - please try again in a few minutes."]},
                                status_code=503, headers={"Retry-After": "300"})
        body = {"request_id": spec["request_id"], "status": status, "status_url": f"/api/jobs/{spec['request_id']}"}
        return JSONResponse(body, status_code=202 if outcome == "created" else 200)

    @app.get("/api/jobs/{job_id}")
    def job_status(job_id: str):
        info = store.get(parse_job_id(job_id))
        if info is None:
            raise HTTPException(404, "not found")
        return JSONResponse(info, headers={"Cache-Control": "no-store"})

    @app.get("/api/jobs/{job_id}/tracks")
    def job_tracks(job_id: str):
        status, path = store.result_path_if_done(parse_job_id(job_id))
        if status is None:
            raise HTTPException(404, "not found")
        if path is None:
            return JSONResponse({"status": status, "errors": ["results are not available (yet)"]}, status_code=409)
        return FileResponse(path, media_type="application/json", headers={"Cache-Control": "private, max-age=300"})

    # ----- worker-facing ----------------------------------------------------
    @app.post("/api/worker/claim", dependencies=[Depends(require_worker)])
    def worker_claim():
        job = store.claim()
        return JSONResponse(job) if job else Response(status_code=204)

    @app.post("/api/worker/jobs/{job_id}/heartbeat", dependencies=[Depends(require_worker)])
    async def worker_heartbeat(job_id: str, request: Request, x_claim_token: str = Header(default="")):
        raw = await read_limited(request, 4096)
        msg = None
        if raw:
            try:
                msg = json.loads(raw).get("message")
            except (ValueError, AttributeError):
                raise HTTPException(400, "bad json")
        if not await run_in_threadpool(store.heartbeat, parse_job_id(job_id), x_claim_token, msg if isinstance(msg, str) else None):
            raise HTTPException(409, "job is not (or no longer) claimed by this worker")
        return Response(status_code=204)

    @app.post("/api/worker/jobs/{job_id}/complete", dependencies=[Depends(require_worker)])
    async def worker_complete(job_id: str, request: Request, x_claim_token: str = Header(default="")):
        jid = parse_job_id(job_id)
        raw = await read_limited(request, MAX_RESULT_BYTES)
        try:
            data = json.loads(raw)
            if not isinstance(data, dict) or not isinstance(data.get("tracks"), list):
                raise ValueError
        except ValueError:
            raise HTTPException(400, "result must be a JSON object with a 'tracks' list")
        data["request_id"] = jid
        data["completed_at"] = iso(datetime.fromtimestamp(s.now(), UTC))
        ok = await run_in_threadpool(store.complete, jid, x_claim_token, json.dumps(data).encode())
        if not ok:
            raise HTTPException(409, "job is not (or no longer) claimed by this worker")
        return Response(status_code=204)

    @app.post("/api/worker/jobs/{job_id}/fail", dependencies=[Depends(require_worker)])
    async def worker_fail(job_id: str, request: Request, x_claim_token: str = Header(default="")):
        raw = await read_limited(request, 4096)
        try:
            err = str(json.loads(raw).get("error") or "The computation failed.") if raw else "The computation failed."
        except (ValueError, AttributeError):
            raise HTTPException(400, "bad json")
        if not await run_in_threadpool(store.fail, parse_job_id(job_id), x_claim_token, err):
            raise HTTPException(409, "job is not (or no longer) claimed by this worker")
        return Response(status_code=204)

    # Optional: serve the form/viewer from the same origin (handy for local testing).
    # Mounted last so the /api routes above always win.
    if s.web_dir:
        app.mount("/", StaticFiles(directory=str(s.web_dir), html=True), name="web")
    app.state.store = store
    return app


def main():
    ap = argparse.ArgumentParser(description="Drop-a-Drifter job API")
    sub = ap.add_subparsers(dest="cmd")
    serve = sub.add_parser("serve", help="run the API (default)")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    purge = sub.add_parser("purge", help="delete finished jobs/results older than N days")
    purge.add_argument("--days", type=float, required=True)
    args = ap.parse_args()
    if args.cmd == "purge":
        n = JobStore(Settings.from_env()).purge(args.days)
        print(f"purged {n} job(s)")
    else:
        import uvicorn
        uvicorn.run(create_app(), host=getattr(args, "host", "127.0.0.1"), port=getattr(args, "port", 8000))


if __name__ == "__main__":
    main()
