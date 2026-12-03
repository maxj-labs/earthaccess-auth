# /// script
# requires-python = ">=3.12"
# dependencies = ["earthaccess-auth[obstore]"]
# ///
"""Read from many granules in a thread pool with one shared obstore store.

The threads share the store, and the store holds a credential provider,
not a credentials dict. So no thread carries AWS credentials of its own,
and a job that runs for longer than an hour keeps working.
"""

from concurrent.futures import ThreadPoolExecutor

from obstore.store import S3Store

import earthaccess_auth
from earthaccess_auth.adapters.obstore import EarthdataS3CredentialProvider

# Log in once, in the main thread, before any worker starts.
earthaccess_auth.set_default_auth(earthaccess_auth.login())

bucket = "ornl-cumulus-prod-protected"
store = S3Store(
    bucket,
    credential_provider=EarthdataS3CredentialProvider.for_bucket(bucket),
)

paths = [
    f"daymet/Daymet_Daily_V4R1/data/daymet_v4_daily_pr_dayl_{year}.nc"
    for year in range(1950, 1958)
]


def read_header(path: str) -> bytes:
    """Read the first 8 bytes of one granule."""
    return bytes(store.get_range(path, start=0, end=8))


with ThreadPoolExecutor(max_workers=8) as pool:
    for path, header in zip(paths, pool.map(read_header, paths), strict=True):
        print(path, header)
