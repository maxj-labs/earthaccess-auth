# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "earthaccess-auth[obstore]",
#     "obspec-utils",
#     "xarray",
#     "h5netcdf",
#     "h5py",
# ]
# ///
"""Open one NetCDF file per year in a process pool and reduce each to a number.

Daymet has one file per year and variable. Each task fetches a file from
S3, opens it with xarray, and computes the mean annual precipitation of
Puerto Rico. The HDF5 library runs one call at a time in a process, so
threads don't make the decoding faster. Processes do.

The parent logs in once and sends the login to each worker when the pool
starts. Each worker then has its own credential manager. No AWS
credentials go from the parent to the workers, so a long job keeps
working after the first credentials expire. Run this in us-west-2: the
temporary credentials only work there.
"""

import multiprocessing
from concurrent.futures import ProcessPoolExecutor

import xarray as xr
from obspec_utils.readers import EagerStoreReader
from obstore.store import S3Store

import earthaccess_auth
from earthaccess_auth.adapters.obstore import EarthdataS3CredentialProvider

bucket = "ornl-cumulus-prod-protected"
years = range(1995, 2025)

# Each worker imports this module, so each worker makes its own store.
# The provider has no `manager` argument, so it uses the default manager
# of the process that it is in. Nothing is fetched here.
store = S3Store(
    bucket,
    credential_provider=EarthdataS3CredentialProvider.for_bucket(bucket),
)


def annual_precipitation(year: int) -> float:
    """Return the mean annual precipitation of Puerto Rico in mm."""
    path = f"daymet/Daymet_Daily_V4R1/data/daymet_v4_daily_pr_prcp_{year}.nc"
    reader = EagerStoreReader(store, path)
    with xr.open_dataset(reader, engine="h5netcdf") as ds:
        total = ds["prcp"].sum("time", min_count=1)
        return float(total.mean())


# The workers import this module, so the code that starts them must be
# inside this guard.
if __name__ == "__main__":
    # Log in once, in the parent. A worker can't show a login prompt.
    auth = earthaccess_auth.login()

    with ProcessPoolExecutor(
        max_workers=8,
        mp_context=multiprocessing.get_context("spawn"),
        # Runs once in each worker, before its first task.
        initializer=earthaccess_auth.set_default_auth,
        initargs=(auth,),
    ) as pool:
        for year, mm in zip(years, pool.map(annual_precipitation, years), strict=True):
            print(year, f"{mm:.0f} mm")
