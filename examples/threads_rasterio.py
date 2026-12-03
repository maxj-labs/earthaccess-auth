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
"""Compute an NDVI time series from Earthdata GeoTIFFs in a thread pool.

The script finds the low-cloud Harmonized Landsat Sentinel-2 (HLS)
granules of one tile for summer 2025 in CMR. Each task opens the red and
near-infrared GeoTIFFs of one granule in LP DAAC's protected bucket, reads
a window, and returns the mean NDVI.

rasterio keeps the AWS session in a `rasterio.Env`. An `Env` that a worker
thread opens applies to that thread only. An `Env` that the main thread
opens sets GDAL options for the whole process, so the workers read with
its credentials. But those credentials are fixed when the `Env` opens, and
Earthdata credentials expire after about one hour. So each task opens its
own `Env`, with a session that it builds when it starts.

The threads share one S3CredentialManager. It fetches once for all
threads, and again shortly before the credentials expire. Run this in
us-west-2: the temporary credentials only work there.
"""

from concurrent.futures import ThreadPoolExecutor

import numpy as np
import rasterio
import requests
from rasterio.session import AWSSession
from rasterio.windows import Window

import earthaccess_auth

# Log in once, in the main thread, before any worker starts.
manager = earthaccess_auth.S3CredentialManager(earthaccess_auth.login())

prefix = "s3://lp-prod-protected/HLSS30.020"
window = Window(1024, 1024, 1024, 1024)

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
granules = [entry["title"] for entry in response.json()["feed"]["entry"]]


def aws_session() -> AWSSession:
    """Build a session with credentials that are current now."""
    # This reads the manager's cache, so it is cheap.
    creds = manager.get_bucket_credentials(prefix)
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
    # Open the Env in the task, so that it applies to this thread only and
    # its credentials are current.
    with rasterio.Env(aws_session()):
        red = read_band(granule, "B04")
        nir = read_band(granule, "B8A")
    ndvi = (nir - red) / (nir + red)
    return float(ndvi.mean())


with ThreadPoolExecutor(max_workers=8) as pool:
    for granule, ndvi in zip(granules, pool.map(mean_ndvi, granules), strict=True):
        print(granule, f"{ndvi:.2f}")
