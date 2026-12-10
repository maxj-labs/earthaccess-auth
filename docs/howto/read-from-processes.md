# Read data from multiple processes

[Threads](read-from-threads.md) make a job faster when most of its time is
spent waiting for the network. Use processes when each task also does work
that threads can't do at the same time: computation in Python, or decoding
HDF5 and NetCDF files, because the HDF5 library runs one call at a time in
a process. Dask clusters and most other parallel frameworks also run tasks
in separate processes.

Threads can share one
[`S3CredentialManager`][earthaccess_auth.S3CredentialManager]. Processes
can't, because a manager holds locks and can't be pickled. A common first
try is to get temporary S3 credentials in the parent process, and then
send them to the workers. This causes the same problem as with threads:
the credentials expire after about one hour, and then the job fails in
all workers at the same time.

To prevent this, don't send credentials to the workers. Send the login.
Log in one time in the parent process, because a worker can't show an
interactive login prompt. Then give the
[`Auth`][earthaccess_auth.Auth] object to each worker when it starts, and
make it that worker's default with
[`set_default_auth`][earthaccess_auth.set_default_auth]:

```python
auth = earthaccess_auth.login()

with ProcessPoolExecutor(
    mp_context=multiprocessing.get_context("spawn"),
    initializer=earthaccess_auth.set_default_auth,
    initargs=(auth,),
) as pool:
    ...
```

Each worker then has its own
[`default_manager`][earthaccess_auth.default_manager]. Each manager makes
one request to the `s3credentials` endpoint, and makes a new request
5 minutes before its credentials expire. A job with 8 workers makes
8 requests each hour for each endpoint, however many tasks it runs.

The examples start the workers with the `spawn` method. The `fork` method
copies the parent's memory into each worker. The copy includes locks that
other threads hold and open network connections, and libraries that run
their own threads, such as obstore and Icechunk, can hang in a forked
worker. With `spawn`, each worker imports the script, so the code that
starts the pool must be under `if __name__ == "__main__":`.

=== "rasterio"

    You need only the core of `earthaccess-auth`, with no extras.

    This example computes an NDVI time series. It finds the low-cloud
    Harmonized Landsat Sentinel-2 (HLS) granules of one tile in CMR. Each
    task reads a window from the red and near-infrared GeoTIFFs of one
    granule.

    rasterio keeps the AWS session in a `rasterio.Env`, and the
    credentials of an `Env` are fixed when it opens. Open an `Env` in each
    task, with a session from the worker's default manager.

    ```python
    --8<-- "examples/processes_rasterio.py"
    ```

=== "obstore"

    Requires the `obstore` extra and `obspec-utils`:
    `pip install earthaccess-auth[obstore] obspec-utils`.

    This example opens one Daymet NetCDF file for each year and reduces it
    to one number. Each worker makes its own
    [`S3Store`][obstore.store.S3Store] with an
    [`EarthdataS3CredentialProvider`][earthaccess_auth.adapters.obstore.EarthdataS3CredentialProvider].
    The provider has no `manager` argument, so it uses the default manager
    of the process that it is in.

    ```python
    --8<-- "examples/processes_obstore.py"
    ```

    You can also make the store in the parent and send it to the workers
    as a task argument. A store with a provider that has no `manager`
    argument can be pickled. Only the provider goes with it, not the
    credentials.

=== "boto3"

    You need only the core of `earthaccess-auth`, with no extras.

    This example downloads one Daymet file for each year and finds its
    hottest day. A `boto3` client keeps the credentials that it was made
    with. So each worker keeps one client, and makes a new one only when
    its manager has new credentials.

    ```python
    --8<-- "examples/processes_boto3.py"
    ```

    If a single download can run for longer than the remaining life of
    the credentials, make the manager yourself in the initializer, with a
    larger `refresh_margin`, and give it to
    [`set_default_manager`][earthaccess_auth.credentials.set_default_manager].

=== "xarray and dask"

    Requires the `icechunk` extra, `xarray`, `dask`, and `distributed`.

    With a `distributed.Client`, dask reads the chunks in worker
    processes. This example computes a time series from the
    [TEMPO virtual Icechunk store on Source Cooperative](https://source.coop/pangeo/tempo-virtual-icechunk).
    The store is public, but its chunks are byte ranges of granules in
    ASDC's protected bucket, which need Earthdata Login.

    Dask pickles the store and sends it to the workers.
    [`earthdata_containers_credentials`][earthaccess_auth.adapters.icechunk.earthdata_containers_credentials]
    gives the store a function that gets credentials, not the credentials.
    Each worker calls the function with its own default manager, and
    Icechunk calls it again when the credentials expire.

    A pool initializer doesn't exist here. A worker plugin does the same
    job, also for a worker that starts later.

    ```python
    --8<-- "examples/processes_icechunk.py"
    ```

The scripts are in
[`examples/`](https://github.com/earthaccess-dev/earthaccess-auth/tree/main/examples).
Each script declares its own dependencies
([PEP 723](https://peps.python.org/pep-0723/)), so you can run it directly,
for example with `uv run examples/processes_rasterio.py`. The scripts must
run in `us-west-2`, because the temporary credentials work only there.

## Workers that can log in by themselves

If no default is set in a process,
[`default_manager`][earthaccess_auth.default_manager] logs in from
`EARTHDATA_TOKEN`, from `EARTHDATA_USERNAME` and `EARTHDATA_PASSWORD`, or
from `.netrc`. Local worker processes get the parent's environment
variables and home directory. So if one of these is set, you need no
initializer and no plugin.

On a cluster, the `Auth` object goes to the workers over the network. It
holds your token, and your username and password if you logged in with
them. If the connection to the cluster isn't encrypted, set
`EARTHDATA_TOKEN` in the workers' environment instead, and don't send the
`Auth` object.
