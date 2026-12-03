# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth[icechunk]>=0.4",
#     "icechunk>=2.2.2",
#     "zarr>=3",
# ]
# ///
"""Read a virtual Icechunk store from a thread pool.

The store is the TEMPO NO2 L3 V04 virtual store on Source Cooperative
(https://source.coop/pangeo/tempo-virtual-icechunk). The store itself is
public. Its chunks are byte ranges of the original granules in NASA's
`asdc-prod-protected` bucket, which needs Earthdata Login.

No thread gets AWS credentials. The repository holds a credential
function, and Icechunk calls it again when the credentials expire. Run
this in us-west-2: the temporary credentials only work there.
"""

from concurrent.futures import ThreadPoolExecutor

import icechunk
import numpy as np
import zarr

import earthaccess_auth
from earthaccess_auth.adapters.icechunk import earthdata_containers_credentials

# Log in once, in the main thread, before any worker starts.
earthaccess_auth.set_default_auth(earthaccess_auth.login())

# The store on Source Cooperative needs no credentials.
storage = icechunk.s3_storage(
    bucket="us-west-2.opendata.source.coop",
    prefix="pangeo/tempo-virtual-icechunk/tempo/no2/v04",
    region="us-west-2",
    anonymous=True,
)
repo = icechunk.Repository.open(storage)

# The repository's config says which buckets hold its chunks. This gives
# each Earthdata bucket a credential function that refreshes itself.
repo = repo.reopen(
    authorize_virtual_chunk_access=earthdata_containers_credentials(repo)
)

store = repo.readonly_session("main").store
no2 = zarr.open_array(store, path="vertical_column_troposphere", mode="r")

# A box over the north-eastern United States.
lat = np.asarray(zarr.open_array(store, path="latitude", mode="r")[:])
lon = np.asarray(zarr.open_array(store, path="longitude", mode="r")[:])
rows = slice(*np.searchsorted(lat, [38.0, 43.0]))
cols = slice(*np.searchsorted(lon, [-78.0, -70.0]))

steps = range(no2.shape[0] - 24, no2.shape[0])


def mean_no2(step: int) -> float:
    """Read one time step of the box and return the mean of its valid cells."""
    data = np.asarray(no2[step, rows, cols])
    valid = data[data != no2.fill_value]
    return float(valid.mean()) if valid.size else float("nan")


with ThreadPoolExecutor(max_workers=8) as pool:
    for step, mean in zip(steps, pool.map(mean_no2, steps), strict=True):
        print(step, f"{mean:.3e} molecules/cm^2")
