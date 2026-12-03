# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth",
#     "boto3",
# ]
# ///
"""Read from many granules in a thread pool with boto3.

The threads share one S3CredentialManager and ask it for credentials when
they need them. The manager fetches once, however many threads ask, and
fetches again shortly before the credentials expire. earthaccess-auth's
core (no extras) is enough.
"""

from concurrent.futures import ThreadPoolExecutor

import boto3

import earthaccess_auth

# Log in once, in the main thread, before any worker starts.
manager = earthaccess_auth.S3CredentialManager(earthaccess_auth.login())

bucket = "ornl-cumulus-prod-protected"
keys = [
    f"daymet/Daymet_Daily_V4R1/data/daymet_v4_daily_pr_dayl_{year}.nc"
    for year in range(1950, 1958)
]


def read_header(key: str) -> bytes:
    """Read the first 8 bytes of one granule."""
    # Ask the manager inside the task, not once before the pool starts.
    # This reads the cache, so it is cheap.
    creds = manager.get_bucket_credentials(bucket)
    s3 = boto3.client(
        "s3",
        region_name="us-west-2",
        aws_access_key_id=creds.access_key_id,
        aws_secret_access_key=creds.secret_access_key,
        aws_session_token=creds.session_token,
    )
    response = s3.get_object(Bucket=bucket, Key=key, Range="bytes=0-7")
    header: bytes = response["Body"].read()
    return header


with ThreadPoolExecutor(max_workers=8) as pool:
    for key, header in zip(keys, pool.map(read_header, keys), strict=True):
        print(key, header)
