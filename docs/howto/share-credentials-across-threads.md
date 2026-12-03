# Share S3 credentials across threads

A common pattern is to get temporary S3 credentials once, and then give
them to the tasks of a
[`ThreadPoolExecutor`][concurrent.futures.ThreadPoolExecutor]. This causes
two problems:

- The credentials expire after about one hour. A job that runs for longer
  starts to fail in all threads at the same time.
- If each thread gets its own credentials instead, the job makes one
  request to the `s3credentials` endpoint for each thread, and each thread
  must have a way to log in.

To prevent both problems, don't give credentials to the threads. Give them
one object that supplies credentials. Log in one time in the main thread
before the pool starts, because an interactive login prompt doesn't work
from a worker thread.

=== "obstore"

    Requires the `obstore` extra: `pip install earthaccess-auth[obstore]`.

    Make one [`S3Store`][obstore.store.S3Store] with an
    [`EarthdataS3CredentialProvider`][earthaccess_auth.adapters.obstore.EarthdataS3CredentialProvider]
    and use it in all threads. The store calls the provider again when the
    credentials are about to expire, so the threads never see credentials.

    ```python
    --8<-- "examples/threads_obstore.py"
    ```

=== "boto3"

    You need only the core of `earthaccess-auth`, with no extras.

    Make one
    [`S3CredentialManager`][earthaccess_auth.S3CredentialManager] and use
    it in all threads. Each task asks the manager for credentials when the
    task starts. The manager is thread-safe. When many threads ask at the
    same time, it makes one request to the endpoint and all threads get
    the same credentials from its cache. It fetches new credentials 5
    minutes before the current ones expire.

    ```python
    --8<-- "examples/threads_boto3.py"
    ```

    A `boto3` client that you make from an access key, secret key, and
    session token keeps those values until you discard it. So make the
    client in the task, not one time before the pool starts. If a single
    task can run for longer than the remaining life of the credentials,
    increase `refresh_margin` when you make the manager.

=== "icechunk"

    Requires the `icechunk` extra: `pip install earthaccess-auth[icechunk]`.

    A virtual Icechunk store can be public while its chunks are byte
    ranges of granules in a protected Earthdata bucket. This example reads
    the
    [TEMPO virtual store on Source Cooperative](https://source.coop/pangeo/tempo-virtual-icechunk).
    [`earthdata_containers_credentials`][earthaccess_auth.adapters.icechunk.earthdata_containers_credentials]
    reads the repository's config and gives each Earthdata bucket a
    credential function. Icechunk calls the function again when the
    credentials expire. All threads use the same array.

    ```python
    --8<-- "examples/threads_icechunk.py"
    ```

=== "rasterio"

    You need only the core of `earthaccess-auth`, with no extras.

    rasterio keeps the AWS session in a `rasterio.Env`. An `Env` that a
    worker thread opens applies to that thread only. An `Env` that the
    main thread opens sets GDAL options for the whole process, so the
    workers read with its credentials. But those credentials are fixed
    when the `Env` opens, so a long job fails after about one hour. Open
    an `Env` in each task instead, with a session from one shared
    [`S3CredentialManager`][earthaccess_auth.S3CredentialManager].

    This example reads four bands of one Harmonized Landsat Sentinel-2
    (HLS) granule from LP DAAC's protected bucket.

    ```python
    --8<-- "examples/threads_rasterio.py"
    ```

The scripts are in
[`examples/`](https://github.com/earthaccess-dev/earthaccess-auth/tree/main/examples).
Each script declares its own dependencies
([PEP 723](https://peps.python.org/pep-0723/)), so you can run it directly,
for example with `uv run examples/threads_obstore.py`. The scripts that
read Earthdata buckets must run in `us-west-2`.

Processes are different from threads. A manager holds locks, so you can't
pickle it and send it to a
[`ProcessPoolExecutor`][concurrent.futures.ProcessPoolExecutor] or a Dask
worker. An `EarthdataS3CredentialProvider` without a `manager` argument
can be pickled. In the other process it uses that process's
[`default_manager`][earthaccess_auth.default_manager], which logs in from
`EARTHDATA_TOKEN`, from `EARTHDATA_USERNAME` and `EARTHDATA_PASSWORD`, or
from `.netrc`.
