# Drop a Drifter: request / results service

One **UUID** names one request everywhere. The form creates it, the API stores the job under it, the
compute worker claims it by it, and the results page loads results by it.

```
 Browser (WordPress page)                 Web host                              Compute machine
 ┌───────────────────────┐   POST /api/jobs   ┌────────────────────┐             ┌──────────────────────┐
 │ drop_a_drifter_part1  │ ─────────────────▶ │ drifter_server     │ ◀── claim ─ │ drifter_worker.py     │
 │  (makes the UUID)     │ ◀── 202 {id} ───── │  validates, stores │ ── result ▶ │  runs run_wcofs_drift │
 │                       │   GET /jobs/{id}   │  jobs in SQLite    │  (outbound  │  + OceanTracker       │
 │ trajectory_viewer     │ ◀── status/tracks ─│  keyed by UUID     │   HTTPS     └──────────────────────┘
 └───────────────────────┘                    └────────────────────┘   only)
```

The compute machine **pulls** work over outbound HTTPS. It needs no open ports, no shared disk and no
VPN, and it doesn't matter whether it is the web host or a lab machine. If it is the web host, point the
worker at `http://127.0.0.1:8000/api`; nothing else changes.

## The life of a request

1. **Form**: on Submit, makes a UUIDv4 and sends the form JSON (`schema_version`, `request_id`, direction,
   anchor time, duration, drifters, disclaimer). It shows the id and a results link
   (`trajectory_viewer.html?run=<uuid>`) and saves the id in this browser's "recent requests".
2. **API** `POST /api/jobs`: validates, **recomputes everything it will act on**, stores the job as `queued`.
   Replying `202` (created) or `200` (same id + same content = a retry; no duplicate job).
3. **Worker** `POST /api/worker/claim`: atomically takes the oldest queued job and gets a one-time
   *claim token*. While `run_wcofs_drift.py` runs, it heartbeats every 30 s.
4. **Worker** converts `tracks_rectangular_*.nc` into the viewer's JSON (labelled by drifter id) and
   uploads it with `POST .../complete`.
5. **Viewer / form** poll `GET /api/jobs/{uuid}` (queued → running → done) and then load
   `GET /api/jobs/{uuid}/tracks`. Anyone holding the link can open the results, from any browser.

## HTTP contract

| Call | Who | Notes |
|---|---|---|
| `POST /api/jobs` | browser | body ≤ 64 KB. `202` created, `200` already exists (same content), `409` id reused for different content, `422 {"errors":[…]}` invalid, `503` queue full (+`Retry-After`) |
| `GET /api/jobs/{id}` | browser | `{status: queued\|running\|done\|failed, queue_position?, message?, error?, tracks_url?}`. `404` for unknown **and** malformed ids |
| `GET /api/jobs/{id}/tracks` | browser | `200` JSON when done, `409` otherwise |
| `POST /api/worker/claim` | worker | `200 {request_id, claim_token, spec}` or `204` when idle |
| `POST /api/worker/jobs/{id}/heartbeat` | worker | optional `{"message": "…"}` shown to the user. `409` = you no longer own this job |
| `POST /api/worker/jobs/{id}/complete` | worker | body = tracks JSON (≤ 25 MB) |
| `POST /api/worker/jobs/{id}/fail` | worker | `{"error": "user-safe text"}` |
| `GET /api/health` | monitoring | `{"ok": true}` |

Worker calls need `Authorization: Bearer <DRIFTER_WORKER_TOKEN>`; heartbeat/complete/fail also need
`X-Claim-Token`. The `spec` the worker receives is exactly what `run_wcofs_drift.py` already reads
(`direction`, `anchor_time_utc`, `duration_hours`, `computed.start/end_time_utc`, `drifters[].id/lat/lon/model`).

## Security model

- **The browser's JSON is treated as intent only.** The server reads just direction, anchor time, duration
  and each drifter's lat/lon. Times, model assignment, ids and the single-drifter ensemble are
  **recomputed server-side**. A client can't pick its own model, widen its time window or inflate its
  ensemble. Unknown fields are ignored; nothing from a request is executed or used as a file path.
- Limits are enforced again on the server (≤ 20 drifters, 3 h–30 d, anchor within −2 y/+2 d, bounding box,
  body size, queue length).
- **The UUID is the access credential for results** (a "capability link"; v4 = 122 random bits). Don't list
  jobs, don't log full ids to public places, serve over HTTPS.
- Worker endpoints are token-protected (constant-time compare). They are *disabled*, not open, if no
  token is configured. The claim token stops a stale/zombie worker overwriting a newer worker's job.
- Users only ever see fixed progress phrases and generic errors, never raw logs or local paths.
- A worker that dies is detected by missed heartbeats (lease 10 min): the job is re-queued, up to 3 attempts.

## Run it locally

```
cd drifter_server
pip install -r requirements.txt
python -c "import secrets; print(secrets.token_urlsafe(32))"      # make a token
set DRIFTER_WORKER_TOKEN=<that token>                             (Linux/macOS: export …)
set DRIFTER_WEB_DIR=<a folder containing ONLY the two .html files>   (optional, local testing only)
uvicorn app:create_app --factory --port 8000
```
Open `http://127.0.0.1:8000/drop_a_drifter_part1.html`, then on the compute side:

```
pip install -r requirements-worker.txt        (use the OceanTracker environment; see the notes inside the file)
set DRIFTER_WORKER_TOKEN=<same token>
python drifter_worker.py --api-base http://127.0.0.1:8000/api --once --replay-nc tracks_rectangular_000.nc   # plumbing test
python drifter_worker.py --api-base http://127.0.0.1:8000/api                                               # real runs
```
`drifter_worker.py`, `nc_to_json.py`, `run_wcofs_drift.py` (and its reader) live in one folder on the compute machine.
Housekeeping (cron / Task Scheduler): `python app.py purge --days 30`.

## Deploying: the split you described

- **Web host**: WordPress + `drifter_server` behind the same domain so the browser sees one origin (no CORS):
  reverse-proxy `/api/` to uvicorn on 127.0.0.1:8000. Paste the two HTML files into Custom HTML blocks. If the API is
  on another origin, set `window.DROP_A_DRIFTER_CONFIG = {apiBase: 'https://…/api', viewerUrl: '…'}` before the
  scripts and `DRIFTER_CORS_ORIGINS` on the API.
- If the host can't run Python, keep the same HTTP contract and run the API on another machine, or port it
  to a small WordPress REST plugin. The form, viewer and worker only depend on the contract above.
- **Compute machine**: run `drifter_worker.py` (as a service / scheduled task). Outbound HTTPS only.

```nginx
limit_req_zone $binary_remote_addr zone=submit:10m rate=6r/m;
limit_req_zone $binary_remote_addr zone=poll:10m   rate=60r/m;
location = /api/jobs  { limit_req zone=submit burst=3 nodelay;  client_max_body_size 64k; proxy_pass http://127.0.0.1:8000; }
location /api/worker/ { allow <compute-machine-ip>; deny all;   client_max_body_size 30m; proxy_pass http://127.0.0.1:8000; }
location /api/        { limit_req zone=poll burst=20 nodelay;   proxy_pass http://127.0.0.1:8000; }
```

## Branding (CeNCOOS)

Both pages carry the CeNCOOS logo, a colour scheme taken from it, and a footer (with the "not for search and rescue"
disclaimer, which the return page didn't show before). Colours were sampled from the logo artwork, then checked against
WCAG AA contrast wherever they are used for text:

| Role | Colour | Notes |
|---|---|---|
| Primary (buttons, active tab, links, markers) | `#0063B5` | the logo's blue |
| Hover / link text | `#005C90` | the blue cencoos.org itself uses for its UI |
| Deep navy (JSON panel, ensemble dots) | `#00335E` | derived |
| Gold, mint, bright orange-red | `#EDB60C`, `#6BCEBF`, `#F73600` | decorative only (stripe, "on land" marker): gold and the bright orange fail text contrast on white |
| Warning / disclaimer text and borders | `#B32800` on `#FDEBE4` | darker orange-red so text is readable |

The track colours (viridis, purple to yellow) are deliberately *not* brand colours: they encode drift age, and viridis is
colourblind-safe. To retune the brand, edit the single `:root { ... }` block at the top of each page's CSS.

The logo is embedded in each page as a 42 KB cropped, transparent, sRGB PNG (`cencoos_logo_header.png`). The source JPG on
cencoos.org is a 662 KB **CMYK** file with wide white margins, which some browsers render with wrong colours. To use your
own hosted copy instead, e.g. from the WordPress media library, set
`window.DROP_A_DRIFTER_CONFIG = {logoUrl: 'https://your-site.org/wp-content/uploads/cencoos-logo.png'}` before the page
scripts. If that URL fails to load, the embedded logo is restored. The colours come from a profile-less CMYK file, so they are
close but approximate; if CeNCOOS has official web hex values, use those. Check CeNCOOS's logo-usage guidelines for
clear-space and size rules.

## Basemap (both pages)

OpenFreeMap vector tiles, no API key, drawn by MapLibre GL inside the Leaflet map using plain script tags
(Leaflet → `maplibre-gl@5.24.0` → `@maplibre/maplibre-gl-leaflet@0.1.4`, from jsDelivr, in that order). MapLibre is
pinned to 5.x because 6.x ships ES modules only (no classic script), which is what the bundler-style snippet in
OpenFreeMap's docs assumes. Default style is *positron* (pale, so coloured tracks stand out); switch with
`window.DROP_A_DRIFTER_CONFIG = {basemapStyle: 'https://tiles.openfreemap.org/styles/liberty'}` (also `bright`, `dark`, `fiord`).

- The credit "OpenFreeMap © OpenMapTiles, data from OpenStreetMap" is required and is passed explicitly.
- OpenFreeMap is free "as-is" with **no uptime guarantee** (see its Terms). If it's down you get a blank basemap
  with all tracks and markers still drawn. The raster fallback only covers MapLibre failing to load or no WebGL.
- If WordPress or a security plugin sets a Content-Security-Policy, allow `cdn.jsdelivr.net`, `tiles.openfreemap.org`,
  and for MapLibre's worker `worker-src blob:`, `child-src blob:` and `img-src data: blob:`.

## What has been tested (and what hasn't)

`pip install -r drifter_server/requirements-dev.txt`, then `python -m pytest drifter_server/test_server.py` (26 tests): validation incl. hostile input, client-computed
fields ignored, idempotent retry vs conflict, queue cap, auth, claim/heartbeat/complete/fail, lost-worker
re-queue, zombie-worker rejection, purge. Also run end to end locally: the real form (headless) → the real API → the
real worker → the real viewer, using your actual `tracks_rectangular_000.nc`; and the worker's real subprocess
path against a stand-in for `run_wcofs_drift.py` (including failure handling). The server's job spec was checked against the real
`run_wcofs_drift.py` functions.

**Not tested here:** a real OceanTracker/WCOFS run launched *by the worker* (needs your machine and data), a real
WordPress page, HTTPS and the reverse proxy.

## Still to decide (the contract above won't change for any of these)

1. **Where the API runs** (WordPress host or elsewhere) and whether the compute machine can reach it.
2. **Retention**: how long to keep results (`purge --days N`) and what users are told.
3. **Abuse controls**: queue cap (50) and proxy rate limits are in place; consider CAPTCHA/Turnstile on the form and a per-person cap.
4. **Compute cost**: runs are serial per worker and each job downloads its own ~350 MB files. Per-job copies are
   needed (OceanTracker reads every file in the folder), but a shared download cache with per-job links would
   avoid re-downloading. Consider limiting duration/drifters for anonymous users.
5. **Scope**: bay drifters (SFBOFS) are rejected for now; there is no server-side land check yet
   (OceanTracker drops points outside its grid and the user is told which).
6. **Notification**: polling only; add an optional email field if people shouldn't have to keep the link open.
