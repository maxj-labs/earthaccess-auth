# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth",
#     "rasterio",
#     "boto3",
# ]
# ///
"""Read Earthdata GeoTIFFs from S3 in a thread pool with rasterio.

rasterio keeps the AWS session in a `rasterio.Env`. An `Env` that a worker
thread opens applies to that thread only. An `Env` that the main thread
opens sets GDAL options for the whole process, so the workers read with
its credentials. But those credentials are fixed when the `Env` opens, and
Earthdata credentials expire after about one hour. So each task opens its
own `Env`, with a session that it builds when it starts.

The threads share one S3CredentialManager. It fetches once for all
threads, and again shortly before the credentials expire.

The files are four bands of one Harmonized Landsat Sentinel-2 (HLS)
granule in LP DAAC's protected bucket. Run this in us-west-2: the
temporary credentials only work there.
"""

from concurrent.futures import ThreadPoolExecutor

import rasterio
from rasterio.session import AWSSession
from rasterio.windows import Window

import earthaccess_auth

# Log in once, in the main thread, before any worker starts.
manager = earthaccess_auth.S3CredentialManager(earthaccess_auth.login())

granule = "HLS.S30.T19TBG.2025170T153711.v2.0"
urls = [
    f"s3://lp-prod-protected/HLSS30.020/{granule}/{granule}.{band}.tif"
    for band in ("B02", "B03", "B04", "B8A")
]


def aws_session(url: str) -> AWSSession:
    """Build a session with credentials that are current now."""
    # This reads the manager's cache, so it is cheap.
    creds = manager.get_bucket_credentials(url)
    return AWSSession(
        aws_access_key_id=creds.access_key_id,
        aws_secret_access_key=creds.secret_access_key,
        aws_session_token=creds.session_token,
        region_name="us-west-2",
    )


def read_center(url: str) -> str:
    """Read a 512 x 512 window from the middle of band 1 and describe it."""
    # Open the Env in the task, so that it applies to this thread only and
    # its credentials are current.
    with rasterio.Env(aws_session(url)), rasterio.open(url) as src:
        window = Window(src.width // 2 - 256, src.height // 2 - 256, 512, 512)
        data = src.read(1, window=window)
        return (
            f"{src.width} x {src.height} {src.dtypes[0]}, window mean {data.mean():.1f}"
        )


with ThreadPoolExecutor(max_workers=4) as pool:
    for url, summary in zip(urls, pool.map(read_center, urls), strict=True):
        print(url.rsplit("/", 1)[-1], "-", summary)
