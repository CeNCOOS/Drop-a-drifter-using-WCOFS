#!/usr/bin/env python3
"""
Convert an OceanTracker "tracks_rectangular_*.nc" file into the small JSON
format trajectory_viewer.html expects.

    python nc_to_json.py tracks_rectangular_000.nc --out tracks.json

One JSON file = one webform request's results. See the "multiple users"
section in the accompanying notes for how these get named/served per
request in a real deployment.
"""
import argparse
import json
import os
import numpy as np
import netCDF4


def tracks_from_nc(nc_path, request_id=None):
    """Read an OceanTracker tracks_rectangular_*.nc and return the viewer's
    JSON structure as a dict (so the worker can upload it directly)."""
    with netCDF4.Dataset(nc_path) as ds:
        x = np.array(ds.variables["x"][:])        # (n_time, n_particle, 2) -> [lon,lat]
        age = np.array(ds.variables["age"][:])      # (n_time, n_particle) seconds
        time = np.array(ds.variables["time"][:])    # (n_time,) seconds since epoch
        ids = (np.array(ds.variables["ID"][:]) if "ID" in ds.variables
               else np.arange(x.shape[1]))
        user_group = (np.array(ds.variables["user_release_groupID"][:])
                      if "user_release_groupID" in ds.variables else None)

    n_time, n_particle, _ = x.shape
    tracks = []
    for p in range(n_particle):
        lon = x[:, p, 0]
        lat = x[:, p, 1]
        valid = ~np.isnan(lon)
        if not valid.any():
            continue
        tracks.append({
            "id": int(ids[p]),
            "release_group": int(user_group[p]) if user_group is not None else None,
            "lon": lon[valid].round(5).tolist(),
            "lat": lat[valid].round(5).tolist(),
            "age_hours": (age[valid, p] / 3600.0).round(3).tolist(),
            "time_utc": [
                np.datetime64(int(t), "s").astype(str) + "Z" for t in time[valid]
            ],
        })

    return {
        "request_id": request_id,
        "generated_from": os.path.basename(str(nc_path)),   # file name only, never a server path
        "n_tracks": len(tracks),
        "tracks": tracks,
    }


def convert(nc_path, out_path, request_id=None):
    out = tracks_from_nc(nc_path, request_id)
    with open(out_path, "w") as f:
        json.dump(out, f)
    print(f"wrote {out['n_tracks']} track(s) to {out_path}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("nc_file")
    ap.add_argument("--out", default="tracks.json")
    ap.add_argument("--request-id", default=None, help="optional id to embed, e.g. matching the webform's request")
    args = ap.parse_args()
    convert(args.nc_file, args.out, args.request_id)


if __name__ == "__main__":
    main()
