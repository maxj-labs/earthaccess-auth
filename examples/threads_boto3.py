# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth",
#     "boto3",
# ]
# ///
"""Download many granules from S3 in a thread pool with boto3.

The threads share one S3CredentialManager. The manager fetches credentials
once, however many threads ask, and fetches again shortly before they
expire. Each thread keeps its own boto3 client, because a boto3 session
is not safe to share between threads. A thread makes a new client only
when the manager has new credentials.

earthaccess-auth's core (no extras) is enough. Run this in us-west-2: the
temporary credentials only work there.
"""

import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import boto3

import earthaccess_auth

# Log in once, in the main thread, before any worker starts.
manager = earthaccess_auth.S3CredentialManager(earthaccess_auth.login())

bucket = "ornl-cumulus-prod-protected"
keys = [
    f"daymet/Daymet_Daily_V4R1/data/daymet_v4_daily_pr_prcp_{year}.nc"
    for year in range(2015, 2025)
]
dest = Path("daymet")
dest.mkdir(exist_ok=True)

local = threading.local()


def s3_client() -> Any:
    """Return this thread's client, with credentials that are current."""
    # The manager returns the same object until it fetches new credentials.
    creds = manager.get_bucket_credentials(bucket)
    if getattr(local, "creds", None) is not creds:
        session = boto3.session.Session(
            aws_access_key_id=creds.access_key_id,
            aws_secret_access_key=creds.secret_access_key,
            aws_session_token=creds.session_token,
            region_name="us-west-2",
        )
        local.client = session.client("s3")
        local.creds = creds
    return local.client


def download(key: str) -> Path:
    """Download one object into `dest` and return the local path."""
    path = dest / key.rsplit("/", 1)[-1]
    s3_client().download_file(bucket, key, str(path))
    return path


with ThreadPoolExecutor(max_workers=8) as pool:
    for path in pool.map(download, keys):
        print(path, f"{path.stat().st_size / 1e6:.1f} MB")
