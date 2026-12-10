# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth",
#     "rasterio",
#     "boto3",
#     "numpy",
#     "requests",
# ]
# ///
"""Compute an NDVI time series from Earthdata GeoTIFFs in a process pool.

The script finds the low-cloud Harmonized Landsat Sentinel-2 (HLS)
granules of one tile for summer 2025 in CMR. Each task opens the red and
near-infrared GeoTIFFs of one granule in LP DAAC's protected bucket, reads
a window, and returns the mean NDVI.

The parent logs in once and sends the login to each worker when the pool
starts. Each worker then has its own credential manager, which fetches
credentials once and fetches again shortly before they expire.

rasterio keeps the AWS session in a `rasterio.Env`, and the credentials
of an `Env` are fixed when it opens. Earthdata credentials expire after
about one hour. So each task opens its own `Env`, with a session that it
builds when it starts. Run this in us-west-2: the temporary credentials
only work there.
"""

import multiprocessing
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import rasterio
import requests
from rasterio.session import AWSSession
from rasterio.windows import Window

import earthaccess_auth

prefix = "s3://lp-prod-protected/HLSS30.020"
window = Window(1024, 1024, 1024, 1024)


def find_granules() -> list[str]:
    """Return the names of the low-cloud granules of one tile."""
    # CMR search needs no login.
    response = requests.get(
        "https://cmr.earthdata.nasa.gov/search/granules.json",
        params={
            "short_name": "HLSS30",
            "version": "2.0",
            "readable_granule_name": "*.T19TBG.*",
            "options[readable_granule_name][pattern]": "true",
            "temporal": "2025-06-01T00:00:00Z,2025-08-31T23:59:59Z",
            "cloud_cover": "0,20",
            "sort_key": "start_date",
            "page_size": 100,
        },
        timeout=60,
    )
    response.raise_for_status()
    return [entry["title"] for entry in response.json()["feed"]["entry"]]


def aws_session() -> AWSSession:
    """Build a session with credentials that are current now."""
    # This reads the cache of this process's manager, so it is cheap.
    creds = earthaccess_auth.default_manager().get_bucket_credentials(prefix)
    return AWSSession(
        aws_access_key_id=creds.access_key_id,
        aws_secret_access_key=creds.secret_access_key,
        aws_session_token=creds.session_token,
        region_name="us-west-2",
    )


def read_band(granule: str, band: str) -> np.ma.MaskedArray:
    """Read the window from one band, with nodata cells masked."""
    with rasterio.open(f"{prefix}/{granule}/{granule}.{band}.tif") as src:
        return src.read(1, window=window, masked=True).astype("float32")


def mean_ndvi(granule: str) -> float:
    """Return the mean NDVI of the window for one granule."""
    # Open the Env in the task, so that its credentials are current.
    with rasterio.Env(aws_session()):
        red = read_band(granule, "B04")
        nir = read_band(granule, "B8A")
    ndvi = (nir - red) / (nir + red)
    return float(ndvi.mean())


# The workers import this module, so the code that starts them must be
# inside this guard.
if __name__ == "__main__":
    # Log in once, in the parent. A worker can't show a login prompt.
    auth = earthaccess_auth.login()
    granules = find_granules()

    with ProcessPoolExecutor(
        max_workers=8,
        mp_context=multiprocessing.get_context("spawn"),
        # Runs once in each worker, before its first task.
        initializer=earthaccess_auth.set_default_auth,
        initargs=(auth,),
    ) as pool:
        for granule, ndvi in zip(granules, pool.map(mean_ndvi, granules), strict=True):
            print(granule, f"{ndvi:.2f}")
