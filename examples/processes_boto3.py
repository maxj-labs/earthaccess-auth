# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth",
#     "boto3",
#     "xarray",
#     "h5netcdf",
#     "h5py",
# ]
# ///
"""Download many granules from S3 in a process pool with boto3 and reduce each.

Each task downloads one Daymet file and finds the hottest day of the year
in Puerto Rico. The work on the file after the download is what makes
processes useful here. To download only, use threads.

The parent logs in once and sends the login to each worker when the pool
starts. Each worker then has its own credential manager, which fetches
credentials once and fetches again shortly before they expire. Each
worker keeps one boto3 client, and makes a new one only when its manager
has new credentials.

earthaccess-auth's core (no extras) is enough. Run this in us-west-2: the
temporary credentials only work there.
"""

import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

import boto3
import xarray as xr

import earthaccess_auth

bucket = "ornl-cumulus-prod-protected"
keys = [
    f"daymet/Daymet_Daily_V4R1/data/daymet_v4_daily_pr_tmax_{year}.nc"
    for year in range(2015, 2025)
]
dest = Path("daymet")

# Each worker has its own copy of this dict. It holds the worker's client
# and the credentials that the client was made with.
worker: dict[str, Any] = {}


def s3_client() -> Any:
    """Return this process's client, with credentials that are current."""
    # The manager returns the same object until it fetches new credentials.
    creds = earthaccess_auth.default_manager().get_bucket_credentials(bucket)
    if worker.get("creds") is not creds:
        session = boto3.session.Session(
            aws_access_key_id=creds.access_key_id,
            aws_secret_access_key=creds.secret_access_key,
            aws_session_token=creds.session_token,
            region_name="us-west-2",
        )
        worker["client"] = session.client("s3")
        worker["creds"] = creds
    return worker["client"]


def hottest_day(key: str) -> tuple[str, float]:
    """Download one file and return its hottest day and the temperature."""
    path = dest / key.rsplit("/", 1)[-1]
    s3_client().download_file(bucket, key, str(path))
    with xr.open_dataset(path, engine="h5netcdf") as ds:
        daily = ds["tmax"].mean(["y", "x"])
        day = daily.idxmax("time")
        return str(day.to_numpy())[:10], float(daily.max())


# The workers import this module, so the code that starts them must be
# inside this guard.
if __name__ == "__main__":
    # Log in once, in the parent. A worker can't show a login prompt.
    auth = earthaccess_auth.login()
    dest.mkdir(exist_ok=True)

    with ProcessPoolExecutor(
        max_workers=8,
        mp_context=multiprocessing.get_context("spawn"),
        # Runs once in each worker, before its first task.
        initializer=earthaccess_auth.set_default_auth,
        initargs=(auth,),
    ) as pool:
        for day, celsius in pool.map(hottest_day, keys):
            print(day, f"{celsius:.1f} °C")
