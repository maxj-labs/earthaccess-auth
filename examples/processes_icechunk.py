# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth[icechunk]>=0.4",
#     "icechunk>=2.2.2",
#     "xarray",
#     "dask",
#     "distributed",
# ]
# ///
"""Compute a time series from a virtual Icechunk store on a Dask cluster.

The store is the TEMPO NO2 L3 V04 virtual store on Source Cooperative
(https://source.coop/pangeo/tempo-virtual-icechunk). The store itself is
public. Its chunks are byte ranges of the original granules in ASDC's
protected bucket, which need Earthdata Login.

`chunks={}` makes each variable a dask array. With a `Client`, dask sends
the tasks to worker processes, and the store goes with them. The store
holds a function that gets credentials, not the credentials. Each worker
calls it with its own credential manager, and calls it again when the
credentials expire.

The parent logs in once. A worker plugin sends the login to each worker,
also to a worker that starts later. Run this in us-west-2: the temporary
credentials only work there.
"""

import icechunk
import xarray as xr
from distributed import Client, LocalCluster, Worker, WorkerPlugin

import earthaccess_auth
from earthaccess_auth.adapters.icechunk import earthdata_containers_credentials


class EarthdataLogin(WorkerPlugin):
    """Make one login the default of each worker process."""

    def __init__(self, auth: earthaccess_auth.Auth) -> None:
        self.auth = auth

    def setup(self, worker: Worker) -> None:  # noqa: ARG002
        """Run once in each worker, when it starts or when it joins."""
        earthaccess_auth.set_default_auth(self.auth)


# Dask starts new processes, so the code that starts them must be inside
# this guard.
if __name__ == "__main__":
    # Log in once, in the parent. A worker can't show a login prompt.
    auth = earthaccess_auth.login()

    cluster = LocalCluster(n_workers=4, threads_per_worker=2)
    client = Client(cluster)
    client.register_plugin(EarthdataLogin(auth))

    # The store on Source Cooperative needs no credentials.
    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix="pangeo/tempo-virtual-icechunk/tempo/no2/v04",
        region="us-west-2",
        anonymous=True,
    )
    repo = icechunk.Repository.open(storage)
    # Authorize the store's containers that are in Earthdata buckets.
    repo = repo.reopen(
        authorize_virtual_chunk_access=earthdata_containers_credentials(repo)
    )

    store = repo.readonly_session("main").store
    ds = xr.open_zarr(store, consolidated=False, chunks={})

    # Mean tropospheric NO2 over the north-eastern United States for the
    # last 48 scans. The workers read the chunks at compute().
    no2 = (
        ds["vertical_column_troposphere"]
        .isel(time=slice(-48, None))
        .sel(latitude=slice(38, 43), longitude=slice(-78, -70))
        .mean(["latitude", "longitude"])
        .compute()
    )

    for time, value in zip(no2["time"].values, no2.values, strict=True):
        print(str(time)[:16], f"{value:.2e} molecules/cm^2")

    client.close()
    cluster.close()
