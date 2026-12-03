# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth>=0.4",
#     "icechunk>=2.2.2",
#     "xarray",
#     "dask",
# ]
# ///
"""Compute a time series from a virtual Icechunk store with dask threads.

The store is the TEMPO NO2 L3 V04 virtual store on Source Cooperative
(https://source.coop/pangeo/tempo-virtual-icechunk). The store itself is
public. Its chunks are byte ranges of the original granules at NASA's
ASDC, which need Earthdata Login.

You don't manage threads or credentials here. `chunks={}` makes each
variable a dask array, and dask's default scheduler reads the chunks from
a thread pool. The repository holds the authorization, and all threads
read through it.

This reads the chunks over HTTPS with a bearer token, so it runs
anywhere. The token is a fixed header: open the store again when the
token expires.
"""

import icechunk
import xarray as xr

import earthaccess_auth

token = earthaccess_auth.login().token["access_token"]

# The store on Source Cooperative needs no credentials.
storage = icechunk.s3_storage(
    bucket="us-west-2.opendata.source.coop",
    prefix="pangeo/tempo-virtual-icechunk/tempo/no2/v04",
    region="us-west-2",
    anonymous=True,
)
repo = icechunk.Repository.open(storage)

# The store's references are relative to a container named "asdc", which
# points at S3. Replace it with one that points at ASDC's HTTPS endpoint.
https_prefix = "https://data.asdc.earthdata.nasa.gov/asdc-prod-protected/"
config = repo.config
config.set_virtual_chunk_container(
    icechunk.VirtualChunkContainer(
        https_prefix,
        icechunk.http_store(headers={"Authorization": f"Bearer {token}"}),
        name="asdc",
    )
)
repo = repo.reopen(
    config=config,
    authorize_virtual_chunk_access=icechunk.containers_credentials(
        {https_prefix: icechunk.credentials.HttpAccess}
    ),
)

ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False, chunks={})

# Mean tropospheric NO2 over the north-eastern United States for the last
# 48 scans. Nothing is read until compute().
no2 = (
    ds["vertical_column_troposphere"]
    .isel(time=slice(-48, None))
    .sel(latitude=slice(38, 43), longitude=slice(-78, -70))
    .mean(["latitude", "longitude"])
    .compute()
)

for time, value in zip(no2["time"].values, no2.values, strict=True):
    print(str(time)[:16], f"{value:.2e} molecules/cm^2")
