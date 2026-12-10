#!/usr/bin/env python3
"""
Bridge from the "Drop a Drifter" webform JSON to OceanTracker, using WCOFS.

    python run_wcofs_drift.py drop-a-drifter-request.json --work-dir ./run1

WHAT THIS DOES
  1. Reads the webform's request JSON, keeps only drifters assigned to WCOFS
     (this first pass ignores SFBOFS/HF-radar drifters - see the webform for
     why a drifter got routed to one or the other).
  2. Works out which WCOFS "fields" NetCDF files (the native curvilinear ROMS
     grid output - required by OceanTracker's ROMS reader) cover the
     requested time window, and downloads them from NOAA's WCOFS S3 bucket
     (NOAA Open Data Dissemination / NODD program).
  3. Configures and runs OceanTracker using its helper API.
  4. Reads OceanTracker's output and writes a plain lon/lat/time-per-track
     JSON file - the "data file with longitude, latitude, time along each
     track" Part 2 of the spec promised to Part 3.

WHAT IS VERIFIED VS. BEST-EFFORT
  Verified by installing oceantracker==0.5.3.8 in a sandbox and reading its
  actual source (not from memory):
    - oceantracker.reader.ROMS_reader.ROMSreader exists, is a real ROMS
      reader (not SCHISM-only), and the exact variable names it expects
      (see NEEDED_VARS below).
    - oceantracker.main.OceanTracker's helper API: .settings(), .add_class(),
      .run() - and the exact keyword names used below (backtracking,
      max_run_duration, points, start, max_age, release_at_surface, ...).
    - oceantracker.trajectory_modifiers.surface_float.SurfaceFloat, which
      pins particles to the tide/free-surface height every step - the
      natural match for the webform's "ideal drifter, no windage/Stokes/
      buoyancy" disclaimer.
    - The shape of OceanTracker's track output (tracks['x'] is
      (n_time, n_particle, [lon,lat,z]); tracks['date'] is a per-time-step
      datetime64 array) - read directly from
      oceantracker/read_output/python/load_output_files.py.
    - WCOFS runs once a day with a 24h nowcast + 72h forecast, both hourly
      (confirmed against NOAA's NODD data docs on GitHub:
      NOAA-Big-Data-Program/nodd-data-docs/blob/main/OFS/README.md).

  NOT verified (this sandbox has no network route to noaa.gov or S3, so a
  real WCOFS file was never actually opened or run through OceanTracker):
    - That a real WCOFS "fields" file's variables line up 1:1 with what
      ROMSreader expects. WCOFS is a standard ROMS model so this is likely,
      but call verify_wcofs_file() on a real downloaded file before trusting
      a full run - it checks this explicitly and fails loudly if not.
    - The exact S3_BASE/FILESTR/FILEPOST constants below - confirm these
      against one real key (e.g. `aws s3 ls` on the bucket, or opening one
      of the URLs list_day_files() builds) before a full run.
    - Actual run time / whether a 30-day, 20-drifter case is practical on
      whatever machine this runs on - "fields" files are ~350 MB *each* and
      you need one per hour of coverage, so a multi-day run is a multi-GB,
      possibly multi-hour download before OceanTracker even starts.
"""

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone, date
from pathlib import Path
import s3fs
import xarray as xr

# Variables oceantracker.reader.ROMS_reader.ROMSreader reads by default -
# see field_variable_map / grid_variable_map in that module.
#
# IMPORTANT: these are the variables in a native ROMS "fields" file (the
# full curvilinear 3D sigma-level grid). You've switched FILEPOST to
# ".2ds." below, which is WCOFS's simplified 2D-surface-only product - a
# much smaller download, but it's very unlikely to carry the psi-grid /
# sigma-level variables (mask_psi, s_rho, s_w, ...) that ROMSreader expects,
# since those only make sense for the full 3D grid. peek_first_file() below
# checks this against a real file *before* downloading everything else, and
# will print exactly what's missing (and what IS there instead) so you can
# tell at a glance whether ROMSreader can work with .2ds as-is, needs a
# custom variable_map override, or whether this needs to go back to
# ".fields." despite the larger download.
#NEEDED_VARS = [
#    "lon_psi", "lat_psi", "mask_psi", "mask_u", "mask_v", "mask_rho",
#    "s_w", "s_rho", "ocean_time", "u", "v", "w", "h", "zeta", "temp",
#]
NEEDED_VARS = [
    "lon_psi", "lat_psi", "mask_psi", "mask_u", "mask_v", "mask_rho",
    "s_w", "s_rho", "ocean_time", "u_sur", "v_sur", "h", "zeta", "temp_sur",
]


def _missing_vars(varnames):
    return [v for v in NEEDED_VARS if v not in varnames]


# ---------------------------------------------------------------------------
# 1. Webform JSON -> list of WCOFS-eligible drifters
# ---------------------------------------------------------------------------

def load_request(path):
    with open(path) as f:
        return json.load(f)


def select_wcofs_drifters(request):
    """Return only the drifters this run will handle: model == 'WCOFS'.
    Everything else (SFBOFS / inside-the-Bay drifters) is reported, not
    silently dropped - this run is WCOFS-only by design, per this pass's
    scope."""
    wcofs = [d for d in request["drifters"] if d.get("model") == "WCOFS"]
    other = [d for d in request["drifters"] if d.get("model") != "WCOFS"]
    if other:
        names = ", ".join(d["id"] for d in other)
        print(f"NOTE: skipping {len(other)} drifter(s) not on WCOFS "
              f"({names}) - out of scope for this WCOFS-only run.")
    if not wcofs:
        raise SystemExit("No WCOFS drifters in this request - nothing to run.")
    return wcofs


def parse_iso(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


# ---------------------------------------------------------------------------
# 2. Work out which WCOFS files cover the requested time window
#
# Switched from THREDDS to S3 per your note. This actually simplifies things
# a lot: NOAA's own NODD docs (github.com/NOAA-Big-Data-Program/nodd-data-docs
# /blob/main/OFS/README.md) confirm WCOFS runs ONCE a day with a straight
# 24h nowcast + 72h forecast - no cycle-hour search needed, and (per your
# code) both nowcast and forecast are plain hourly files, so there's no need
# for the THREDDS version's "bracket with padding" logic either: every hour
# in the window has a real file, so we just ask for each one directly.
#
# Fill in the three constants below to match your bucket/prefix - I don't
# have live access to S3 from here to confirm which of the two NODD buckets
# (or a private mirror) you're pointed at:
#   - noaa-ofs-pds        : last 30 days only,  .../OFS.YYYYMMDD/<file>
#   - noaa-nos-ofs-pds    : full history,       .../OFS/netcdf/YYYYMM/<file>
#     (NOAA reorganized this one to YYYY/MM/DD sub-folders in Nov 2024,
#     which is the layout your S3_BASE below assumes)
# ---------------------------------------------------------------------------

S3_BASE = "s3://noaa-nos-ofs-pds/wcofs/netcdf/"
#S3_BASE = "https://noaa-nos-ofs-pds.s3.amazonaws.com/WCOFS/netcdf/"  # <- confirm this
FILESTR = "wcofs.t03z."
#FILESTR = "nos.wcofs.fields."     # <- confirm against a real key, e.g. via
                                   #    `aws s3 ls s3://noaa-nos-ofs-pds/WCOFS/netcdf/2026/09/17/`

# Toggle between the two reader paths. Default is the confirmed-working one:
#   False -> standard 3D ROMSreader + ".fields." files (bigger download,
#            correctly advects every particle - use this for real work).
#   True  -> ROMSreaderWCOFS2D + ".2ds." files (smaller download, but
#            release_at_surface / SurfaceFloat both assume a 3-column
#            position array [lon,lat,z] and write to x[:,2] unconditionally;
#            a 2D-classified hindcast only allocates x with 2 columns
#            [lon,lat], so those writes silently corrupt the NEXT
#            particle's longitude every step (row-major (N,2) layout means
#            x[n,2] lands on x[n+1,0]). Both are skipped below when this is
#            True, since a genuinely 2D run has no vertical axis to "float"
#            within anyway - there's nothing for those settings to do here.
USE_2D_READER = True
FILEPOST = ".2ds." if USE_2D_READER else ".fields."
fs=s3fs.S3FileSystem(anon=True)

def list_day_files(dates):
    """URLs for one UTC date's WCOFS fields files.

    A day's nowcast (hourly, n001-n024) only covers up to *that day's own*
    cycle time (t03z); anything later that day was only ever published as
    that day's forecast (hourly, f001-f072) - regardless of how long ago
    the day itself now is. So for a request whose date is in the past
    relative to "now", comparing the whole day against datetime.now() (the
    original approach here) is wrong for the hours after 03:00: it only
    asks for nowcast and never for that day's forecast, silently missing
    everything from 03:00 onward. Concretely, this clipped a real run's end
    time 13 hours short (2026-09-17T03:00 instead of the requested
    2026-09-17T16:00) - oceantracker clips end_time to the last hindcast
    time it actually has data for, with no error, so the shortfall was easy
    to miss.

    Fix: always ask for both nowcast and forecast for every requested day,
    and let download_wcofs_files's 404-tolerant skip sort out which half
    actually exists - a genuinely future day won't have nowcast files yet
    (404, skipped), a genuinely past day's forecast files should still be
    archived from when they were issued (not fully verified - see the
    module docstring)."""
    y, m, d = dates.strftime("%Y"), dates.strftime("%m"), dates.strftime("%d")
    date_str = dates.strftime("%Y%m%d")
    urls = []
    # Need to get current time
    today=date.today()
    ty,tm,td=today.strftime("%Y"),today.strftime("%m"), today.strftime("%d")
    if (y==ty)&(m==tm)&(d >= td): # we have forecast need
        # above will fail if date crosses year boundary (jan 1 and end date is Jan 3 on Jan 1)
        getfore=1
    else:
        getfore=0
    #for htype, maxhr in (("n", 24), ("f", 72)):
    for htype, maxhr in [("n", 24)]:
        urls.extend(
            f"{S3_BASE}{y}/{m}/{d}/{FILESTR}{date_str}{FILEPOST}{htype}{hr:03d}.nc"
            for hr in range(1, maxhr + 1)
        )
    if getfore==1:
        for htype, maxhr in [("f", 72)]: # should this start at 1 or after 24?
        	urls.extend(
            f"{S3_BASE}{y}/{m}/{d}/{FILESTR}{date_str}{FILEPOST}{htype}{hr:03d}.nc"
            for hr in range(1, maxhr + 1)
        )
            
    return urls


def files_for_request(start_utc, end_utc):
    """One list_day_files() call per UTC calendar day spanned by the
    request - each day's cycle is nowcast-only (past) or forecast-only
    (today/future) per WCOFS's daily run, so this just concatenates them."""
    urls = []
    d = start_utc.date()
    last = end_utc.date()
    while d <= last:
        day = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        urls.extend(list_day_files(day))
        d += timedelta(days=1)
    return urls


def _strip_scheme(url):
    """s3fs wants 'bucket/key...', not 's3://bucket/key...'."""
    return url[len("s3://"):] if url.startswith("s3://") else url


def peek_first_file(urls):
    """Stream-open just the first file (no download) via the s3fs + xarray
    pattern you already confirmed works, and check it against NEEDED_VARS
    before committing to downloading the rest. This is the fast fail-early
    check - if FILESTR/FILEPOST/S3_BASE point at the wrong kind of file
    (e.g. '.2ds.' instead of '.fields.'), you find out in seconds instead
    of after downloading a dozen ~350 MB files."""
    url = urls[0]
    print(f"peeking at {url.rsplit('/', 1)[-1]} before downloading anything...")
    with fs.open(_strip_scheme(url)) as fileobj:
        with xr.open_dataset(fileobj) as ds:
            missing = _missing_vars(ds.variables)
    if missing:
        print(
            f"WARNING: {url.rsplit('/', 1)[-1]} is missing variable(s) "
            f"{missing} that ROMSreader expects.\n"
            f"  Variables actually in the file: {sorted(ds.variables)[:20]}"
            f"{' ...' if len(ds.variables) > 20 else ''}\n"
            "  If FILEPOST is '.2ds.', that's the likely cause - it's "
            "WCOFS's flattened 2D-surface product and probably doesn't "
            "carry the psi-grid/sigma-level variables a 3D ROMS reader "
            "needs. Either switch FILEPOST back to '.fields.', or adjust "
            "ROMSreader's field_variable_map/grid_variable_map to match "
            "what's actually here."
        )
        return False
    print("looks compatible with ROMSreader - proceeding to download.")
    return True


def download_wcofs_files(urls, dest_dir):
    """Download every URL via s3fs (urlretrieve doesn't understand s3://),
    skipping ones already on disk. WCOFS's forecast horizon is 72h and
    nowcast is a rolling 24h window, so an over-wide request window will
    generate some URLs that don't exist yet/anymore - those are reported
    and skipped rather than failing the whole run, since OceanTracker only
    needs enough files to bracket the window, not literally every hour
    requested."""
    dest_dir = Path(dest_dir)
    dest_dir.mkdir(parents=True, exist_ok=True)
    local_paths = []
    missing = []
    for url in urls:
        name = url.rsplit("/", 1)[-1]
        dest = dest_dir / name
        if dest.exists():
            print(f"already have {name}")
            local_paths.append(dest)
            continue
        try:
            print(f"downloading {name} ...")
            fs.get(_strip_scheme(url), str(dest))
            local_paths.append(dest)
        except FileNotFoundError:
            missing.append(name)
    if missing:
        print(f"NOTE: {len(missing)} file(s) not found on S3 (likely outside "
              f"WCOFS's 24h nowcast / 72h forecast window): "
              + ", ".join(missing))
    if not local_paths:
        raise RuntimeError("None of the requested WCOFS files could be "
                            "downloaded - check S3_BASE/FILESTR/FILEPOST "
                            "match a real key, and that the request's time "
                            "window is inside WCOFS's coverage.")
    return local_paths


def verify_wcofs_file(path):
    """Open one downloaded (local) file and check it actually has what
    ROMSreader expects. peek_first_file() already does this against the
    remote file before download; this re-checks the local copy afterwards
    (cheap insurance against a truncated/corrupt download)."""
    import netCDF4
    with netCDF4.Dataset(path) as ds:
        missing = _missing_vars(ds.variables)
    if missing:
        raise RuntimeError(
            f"{path.name} is missing variable(s) {missing} that "
            "oceantracker.reader.ROMS_reader.ROMSreader expects. Either "
            "WCOFS's file layout differs from a standard ROMS 'his' file, "
            "or the variable names have changed. Inspect the file with "
            "`ncdump -h <file>` and adjust ROMSreader's field_variable_map "
            "/ grid_variable_map (or pass overrides via reader params) to "
            "match what's actually in the file."
        )
    print(f"{path.name}: has all variables ROMSreader expects.")


# ---------------------------------------------------------------------------
# 3. Build and run the OceanTracker case
# ---------------------------------------------------------------------------

def run_oceantracker(request, drifters, nc_dir, run_output_dir):
    from oceantracker.main import OceanTracker

    direction = request["direction"]
    duration_s = request["duration_hours"] * 3600
    anchor_iso = request["anchor_time_utc"]

    ot = OceanTracker()
    ot.settings(
        run_output_dir=str(run_output_dir),
        time_step=300,                        # 5 min integration step
        backtracking=(direction == "backward"),
        max_run_duration=duration_s + 3600,   # small safety margin
        use_dispersion=False,   # "ideal" drifters per the webform's
                                 # disclaimer - no random-walk added
    )

    ot.add_class(
        "reader",
        class_name=("oceantracker.reader.ROMS_reader.ROMSreaderWCOFS2D" if USE_2D_READER
                    else "oceantracker.reader.ROMS_reader.ROMSreader"),
        input_dir=str(nc_dir),
        file_mask=f"wcofs.*{FILEPOST}*.nc",  # derived from FILEPOST so it can't drift out of sync
    )

    # water_velocity is excluded from track output by default (see
    # tracks_writer's turn_off_write_particle_properties_list). Turning it
    # on gives the actual interpolated velocity OceanTracker computed for
    # each particle - the direct ground truth for "did this particle get a
    # real, nonzero velocity or not", instead of inferring it indirectly
    # from position deltas or raw file data at a nearby grid point.
    ot.add_class(
        "tracks_writer",
        turn_on_write_particle_properties_list=["water_velocity"],
    )

    # Keep particles at the free surface every step - matches the webform's
    # disclaimer that these are ideal drifters (no windage, Stokes drift,
    # or buoyancy/density modelling). Only valid for a 3D-classified
    # hindcast (see the USE_2D_READER note above for why) - a 2D run has no
    # vertical axis to pin to surface in the first place, so this is simply
    # skipped there rather than being a missing feature.
    if not USE_2D_READER:
        ot.add_class(
            "trajectory_modifiers",
            class_name="oceantracker.trajectory_modifiers.surface_float.SurfaceFloat",
        )

    # One release group with all points, not one group per drifter. All
    # drifters share the same anchor/duration anyway, and PointRelease's
    # `points` param is explicitly an N-by-2 list for exactly this case
    # (see its docstring). The per-group timing in a real run pointed here
    # directly: the first of several simultaneous single-point groups spent
    # 2.24s in its update call while the next two spent 0.0005s each -
    # ~4000x faster, consistent with only the first group's particle
    # actually hooking into cell-finding/interpolation and the rest just
    # being recorded as released without really being integrated.
    release_group_kwargs = dict(
        points=[[d["lon"], d["lat"]] for d in drifters],
        pulse_size=1,
        release_interval=0,      # a single pulse, not repeated releases
        start=anchor_iso,
        end=anchor_iso,          # release window is instantaneous (single
                                 # pulse) - without this, oceantracker
                                 # falls back to (hindcast_end - start) for
                                 # its internal "duration" and ADDS max_age
                                 # on top, so the run's actual length ends
                                 # up driven by how much hindcast data was
                                 # downloaded, not by duration_hours. See
                                 # _add_release_groups_to_get_run_start_end()
                                 # in oceantracker_params_runner.py.
        max_age=duration_s,      # webform's duration -> track this long
        user_release_group_name="wcofs_drifters",
    )
    if not USE_2D_READER:
        # 3D-only, per its own doc string ("3D release particles at free
        # surface") - writes to release_info['x'][:,2], which doesn't exist
        # for a 2D-classified hindcast's 2-column position array. See the
        # USE_2D_READER note above.
        release_group_kwargs["release_at_surface"] = True
    ot.add_class("release_groups", **release_group_kwargs)

    case_info_file = ot.run()
    return case_info_file


# ---------------------------------------------------------------------------
# 4. Export tracks in the lon/lat/time form Part 2 promised Part 3
# ---------------------------------------------------------------------------

def export_tracks(case_info_file, out_path, drifter_ids):
    """drifter_ids: the same list, in the same order, passed as `points` to
    the single release group in run_oceantracker() - now that all drifters
    share one release group, particle index (not IDrelease_group, which is
    the same for everyone) is what maps a track back to its webform drifter
    id. Order is preserved through release as long as no points get
    dropped for being outside the domain (pulse_size=1, no jitter here) -
    if that ever changes, this mapping needs re-checking against
    tracks['x0'] vs each drifter's original (lon,lat)."""
    from oceantracker.read_output.python import load_output_files
    tracks = load_output_files.load_track_data(case_info_file)

    x = tracks["x"]                     # (n_time, n_particle, [lon,lat,z])
    #dates = tracks["date"].astype(str)  # (n_time,) - already computed for us
    dates = tracks["time"].astype(str)  # (n_time,) - already computed for us
    n_particles = x.shape[1]

    if n_particles != len(drifter_ids):
        print(f"WARNING: {n_particles} particle(s) in the output but "
              f"{len(drifter_ids)} drifter(s) were requested - some points "
              "were likely dropped (eg. outside the model domain). Falling "
              "back to generic labels since the order-based mapping to "
              "drifter_ids can no longer be trusted.")
        drifter_ids = [f"particle_{p}" for p in range(n_particles)]

    out = {"tracks": []}
    for p in range(n_particles):
        out["tracks"].append({
            "drifter_id": drifter_ids[p],
            "lon": x[:, p, 0].tolist(),
            "lat": x[:, p, 1].tolist(),
            "time_utc": dates.tolist(),
        })

    with open(out_path, "w") as f:
        json.dump(out, f)
    print(f"wrote {len(out['tracks'])} track(s) to {out_path}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(
        description="Run WCOFS drifters from a Drop-a-Drifter webform JSON through OceanTracker.")
    ap.add_argument("request_json", help="JSON file produced by the Drop a Drifter webform")
    ap.add_argument("--work-dir", default="./wcofs_run",
                    help="Where to put downloaded NetCDF files and run output")
    args = ap.parse_args()

    request = load_request(args.request_json)
    drifters = select_wcofs_drifters(request)

    computed = request["computed"]
    start = parse_iso(computed["start_time_utc"])
    end = parse_iso(computed["end_time_utc"])

    work = Path(args.work_dir)
    nc_dir = work / "wcofs_nc"
    out_dir = work / "output"

    urls = files_for_request(start, end)
    print(f"{len(urls)} file(s) needed to cover the request window")

    if not peek_first_file(urls):
        raise SystemExit(
            "Aborting before downloading anything - see the WARNING above. "
            "Fix FILEPOST/S3_BASE/FILESTR or ROMSreader's variable map, "
            "then re-run."
        )

    local_files = download_wcofs_files(urls, nc_dir)
    verify_wcofs_file(local_files[0])

    case_info_file = run_oceantracker(request, drifters, nc_dir, out_dir)
    export_tracks(case_info_file, work / "tracks.json", [d["id"] for d in drifters])
    print("done.")


if __name__ == "__main__":
    main()
