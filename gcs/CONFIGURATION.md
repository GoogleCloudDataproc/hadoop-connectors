## Configuration properties

### General configuration

*   `fs.gs.project.id` (not set by default)

    Google Cloud Project ID with access to Google Cloud Storage buckets.
    Required only for list buckets and create bucket operations.

*   `fs.gs.working.dir` (default: `/`)

    The directory relative `gs:` uris resolve in inside the default bucket.

*   `fs.gs.implicit.dir.repair.enable` (default: `true`)

    Whether to create objects for the parent directories of objects with `/` in
    their path e.g. creating `gs://bucket/foo/` upon deleting or renaming
    `gs://bucket/foo/bar`.

*   `fs.gs.copy.with.rewrite.enable` (default: `true`)

    Whether to perform copy operation using Rewrite requests which allows copy
    files between different locations and storage classes. Is effective only if `fs.gs.client.type` is set to `HTTP_API_CLIENT`. For `STORAGE_CLIENT` (gRPC), rewrite is always enabled.

*   `fs.gs.rewrite.max.chunk.size` (default: `512m`)

    Maximum size of object chunk that will be rewritten in a single rewrite
    request. For `HTTP_API_CLIENT`, this is effective only when `fs.gs.copy.with.rewrite.enable` is `true`. For `STORAGE_CLIENT` (gRPC), rewrite is always enabled, so this configuration is always effective.

*   `fs.gs.reported.permissions` (default: `700`)

    Permissions that are reported for a file or directory to have regardless of
    actual Cloud Storage permissions. Can be either in octal or symbolic format
    that accepted by FsPermission class. This permission is important when the
    default file system is set to `gs` instead of `hdfs` in `yarn-site.xml`.

*   `fs.gs.delegation.token.binding` (not set by default)

    Delegation Token binding class.

*   `fs.gs.bucket.delete.enable` (default: `false`)

    If `true`, recursive delete on a path that refers to a Cloud Storage bucket
    itself or delete on that path when it is empty will result in deletion of
    the bucket itself. If `false`, any operation that normally would have
    deleted the bucket will be ignored. Setting to `false` preserves the typical
    behavior of `rm -rf /` which translates to deleting everything inside of
    root, but without clobbering the filesystem authority corresponding to that
    root path in the process.

*   `fs.gs.checksum.type` (default: `NONE`)

    Configuration of object checksum type to return; if a particular file
    doesn't support the requested type, then getFileChecksum() method will
    return `null` for that file. Supported checksum types are `NONE`, `CRC32C`
    and `MD5`

*   `fs.gs.cloud.logging.enable` (default: `false`)

    If `true`, exports Cloud Storage Connector logs to the GCP Logging service. The service account
    used by the connector must have `roles/logging.logWriter` IAM permission in the GCP project
    for this feature to work.

    The logs will be labelled with the log name `gcs-connector`, which will be suffixed with the
    value of `fs.gs.application.name.suffix` if set. For example, if
    `fs.gs.application.name.suffix` is set to `my-app`, the log name will be
    `gcs-connector-my-app`.

*   `fs.gs.status.parallel.enable` (default: `true`)

    If `true`, executes Cloud Storage object requests in `FileSystem`'s
    `listStatus` and `getFileStatus` methods in parallel to reduce latency.

    Note that enabling this performance optimization can increase workload
    execution cost due to the increased number of Cloud Storage `objects.get`
    and `objects.list` requests.

*   `fs.gs.lazy.init.enable` (default: `false`)

    Enables lazy initialization of `GoogleHadoopFileSystem` instances.

*   `fs.gs.block.size` (default: `64m`)

    The reported block size of the file system. This does not change any
    behavior of the connector or the underlying Google Cloud Storage objects.
    However, it will affect the number of splits Hadoop MapReduce uses for a
    given input.

*   `fs.gs.create.items.conflict.check.enable` (default: `true`)

    Enables a check that ensures that conflicting directories do not exist when
    creating files and conflicting files do not exist when creating directories.

*   `fs.gs.create.items.conflict.check.staging.skip.enable` (default: `false`)

    When `true` (and `fs.gs.create.items.conflict.check.enable` is `true`),
    skips item conflict checks during file and directory creation for or under
    committer staging directories (`_temporary`, `.staging`, `.spark-staging-*`,
    `.hive-staging*`) and for `_SUCCESS` marker file creation. Target-object
    `overwrite=false` checks remain enforced; pre-existing file/directory
    collisions along skipped paths (including ancestor segments above the
    staging directory such as the output path and its parent directories) are
    not checked. Only enable when output paths and their parents are known not
    to collide with existing files.

*   `fs.gs.glob.algorithm` (default: `CONCURRENT`)

    Glob search algorithm to use in Hadoop
    [FileSystem.globStatus](https://hadoop.apache.org/docs/r3.3.0/api/org/apache/hadoop/fs/FileSystem.html#globStatus-org.apache.hadoop.fs.Path-)
    method.

    Valid values:

    *   `FLAT` - fetch potential glob matches in a single list request to
        minimize calls to Google Cloud Storage in nested glob cases.

    *   `DEFAULT` - use default Hadoop glob search algorithm implementation.

    *   `CONCURRENT` - enables concurrent execution of flat and default glob
        search algorithms in two parallel threads to improve globbing
        performance. Whichever algorithm will finish first that result will be
        returned, and the other algorithm execution will be interrupted.

*   `fs.gs.max.requests.per.batch` (default: `15`)

    Maximum number of Cloud Storage requests that could be sent in a single
    batch request. This is effective only for `HTTP_API_CLIENT`. `STORAGE_CLIENT` (gRPC)
    executes requests in parallel using `fs.gs.batch.threads` without aggregation.

*   `fs.gs.batch.threads` (default: `15`)

    Maximum number of threads used to execute requests in parallel.

    For `HTTP_API_CLIENT`, each thread batches at most `fs.gs.max.requests.per.batch`
    Cloud Storage requests in a single batch request. For `STORAGE_CLIENT` (gRPC),
    this controls the size of the thread pool used for parallel operations.

    These threads are used to execute the Class A, Class B and Free Cloud Storage
    operations as copy, list, delete, etc. These operations are part of typical
    `hdfs` CLI commands such as `hdfs mv`, `hdfs cp`, etc. Depending on the number of requests the connector evenly distributes the number of requests across batch threads.

*   `fs.gs.list.max.items.per.call` (default: `5000`)

    Maximum number of items to return in response for list Cloud Storage
    requests.

    When listing files from a start offset (`listStatusStartingFrom`), the
    connector lists at least `2` files per call, even if this property is set
    to a smaller value, making more list requests if needed (the listing ends
    earlier only if there are no more objects). Directory objects are not
    counted. A call may return more files than this property's value.

*   `fs.gs.max.wait.for.empty.object.creation` (default: `3s`)

    Maximum amount of time to wait after exception during empty object creation.

*   `fs.gs.marker.file.pattern` (not set by default)

    If set, files that match specified pattern are copied last during folder
    rename operation.

*   `fs.gs.storage.http.headers.<HEADER>=<VALUE>` (not set by default)

    Custom HTTP headers added to Cloud Storage API requests. For `STORAGE_CLIENT` (gRPC), these headers are passed as request metadata where supported.

    Example:

    ```
    fs.gs.storage.http.headers.some-custom-header=custom_value
    fs.gs.storage.http.headers.another-custom-header=another_custom_value
    ```

*   `fs.gs.application.name.suffix` (not set by default)

    Suffix that will be added to HTTP `User-Agent` header set in all Cloud
    Storage requests.
    When `fs.gs.cloud.logging.enable` is set to `true`, this suffix will be appended to the log name `gcs-connector` to
    form the final log name. For example, if set to `my-app`, log name in GCP Logging will be `gcs-connector-my-app`.

*   `fs.gs.proxy.address` (not set by default)

    Proxy address that connector can use to send Cloud Storage requests. The
    proxy must be an HTTP proxy and address should be in the `host:port` form.

*   `fs.gs.proxy.username` (not set by default)

    Proxy username that connector can use to send Cloud Storage requests.

*   `fs.gs.proxy.password` (not set by default)

    Proxy password that connector can use to send Cloud Storage requests.

### Encryption ([CSEK](https://cloud.google.com/storage/docs/encryption/customer-supplied-keys))

**Note:** For `STORAGE_CLIENT` (gRPC), CSEK is supported for Rewrite/Copy/Move operations and non-Bidi Reads, but ignored for `create` (Write) operations and Bidi Reads.

*   `fs.gs.encryption.algorithm` (not set by default)

    The encryption algorithm to use. For CSEK only `AES256` value is supported.

*   `fs.gs.encryption.key` (not set by default)

    An RFC 4648 Base64-encoded string of the source object's AES-256 encryption
    key.

*   `fs.gs.encryption.key.hash` (not set by default)

    An RFC 4648 Base64-encoded string of the SHA256 hash of the source object's
    encryption key.

### Authentication

*   `fs.gs.auth.type` (default: `COMPUTE_ENGINE`)

    What type of authentication mechanism to use for Google Cloud Storage
    access.

    Valid values:

    *   `ACCESS_TOKEN_PROVIDER` - configures `AccessTokenProvider`
        authentication

    *   `APPLICATION_DEFAULT` - configures
        [Application Default Credentials](https://javadoc.io/doc/com.google.auth/google-auth-library-oauth2-http/latest/com/google/auth/oauth2/GoogleCredentials.html)
        authentication

    *   `COMPUTE_ENGINE` - configures Google Compute Engine service account
        authentication

    *   `SERVICE_ACCOUNT_JSON_KEYFILE` - configures JSON keyfile service account
        authentication

    *   `UNAUTHENTICATED` - configures unauthenticated access

    *   `USER_CREDENTIALS` - configure [user credentials](#user-credentials)

*   `fs.gs.auth.service.account.json.keyfile` (not set by default)

    The path to the JSON keyfile for the service account when `fs.gs.auth.type`
    property is set to `SERVICE_ACCOUNT_JSON_KEYFILE`. The file must exist at
    the same path on all nodes

*   `fs.gs.auth.access.token.provider` (not set by default)

    The implementation of the `AccessTokenProvider` interface used for Google
    Cloud Storage Connector when `fs.gs.auth.type` property is set to
    `ACCESS_TOKEN_PROVIDER`.

*   `fs.gs.token.server.url` (not set by default)

    Google Token Server root URL.

#### User credentials

User credentials allows you to access Google resources on behalf of a user, with
the according permissions associated to this user.

To achieve this the connector will use the
[refresh token grant flow](https://oauth.net/2/grant-types/refresh-token/) to
retrieve a new access tokens when necessary.

In order to use this authentication type, you will first need to retrieve a
refresh token using the
[authorization code grant flow](https://oauth.net/2/grant-types/authorization-code)
and pass it to the connector with OAuth client ID and secret:

*   `fs.gs.auth.client.id` (not set by default)

    The OAuth2 client ID.

*   `fs.gs.auth.client.secret` (not set by default)

    The OAuth2 client secret.

*   `fs.gs.auth.refresh.token` (not set by default)

    The refresh token.

### Service account impersonation

Service account impersonation can be configured for a specific username and a
group name, or for all users by default using below properties:

*   `fs.gs.auth.impersonation.service.account.for.user.<USER_NAME>` (not set by
    default)

    The service account impersonation for a specific user.

*   `fs.gs.auth.impersonation.service.account.for.group.<GROUP_NAME>` (not set
    by default)

    The service account impersonation for a specific group.

*   `fs.gs.auth.impersonation.service.account` (not set by default)

    Default service account impersonation for all users.

If any of the above properties are set then the service account specified will
be impersonated by generating a short-lived credentials when accessing Google
Cloud Storage.

Configured authentication method will be used to authenticate the request to
generate this short-lived credentials.

If more than one property is set then the service account associated with the
username will take precedence over the service account associated with the group
name for a matching user and group, which in turn will take precedence over
default service account impersonation.

### IO configuration

*   `fs.gs.inputstream.fast.fail.on.not.found.enable` (default: `true`)

    If `true`, on opening a file connector will proactively send a Cloud Storage
    metadata request to check whether the object exists, even though the
    underlying channel will not open a data stream until `read()` method is
    called so that streams can seek to nonzero file positions without incurring
    an extra stream creation. This is necessary to technically match the
    expected behavior of HCFS, but incurs extra latency overhead on `open()`
    call. If the client code can handle late failures on not-found errors, or
    has independently already ensured that a file exists before calling open(),
    then set this property to false for more efficient reads.

*   `fs.gs.inputstream.support.gzip.encoding.enable` (default: `false`)

    If set to `false` then reading files with GZIP content encoding (HTTP header
    `Content-Encoding: gzip`) will result in failure (`IOException` is thrown).

    This feature is disabled by default because processing of
    [GZIP encoded](https://cloud.google.com/storage/docs/transcoding#decompressive_transcoding)
    files is inefficient and error-prone in Hadoop and Spark.
    Not supported by `STORAGE_CLIENT` (gRPC) when `fs.gs.bidi.enable` is `true` (always throws exception).

*   `fs.gs.outputstream.buffer.size` (default: `8m`)

    Write buffer size used by the file system API to buffer data before writing to Cloud Storage.

*   `fs.gs.outputstream.pipe.type` (default: `IO_STREAM_PIPE`)

    Pipe type used for uploading Cloud Storage objects. Is effective only if `fs.gs.client.type` is set to `HTTP_API_CLIENT`.

    Valid values:

    *   `NIO_CHANNEL_PIPE` - use
        [Java NIO Pipe](https://docs.oracle.com/javase/8/docs/api/java/nio/channels/Pipe.html)
        in output stream that writes to Cloud Storage. When using this pipe type
        client can reliably write in the output stream from multiple threads
        without *"Pipe broken"* exceptions. Note that when using this pipe type
        Cloud Storage upload throughput can decrease by 10%;

    *   `IO_STREAM_PIPE` - use
        [PipedInputStream](https://docs.oracle.com/javase/8/docs/api/java/io/PipedInputStream.html)
        and
        [PipedOutputStream](https://docs.oracle.com/javase/8/docs/api/java/io/PipedOutputStream.html)
        in output stream that writes to Cloud Storage. When using this pipe type
        client cannot reliably write in the output stream from multiple threads
        without triggering *"Pipe broken"* exceptions;

*   `fs.gs.outputstream.pipe.buffer.size` (default: `1m`)

    Pipe buffer size used for uploading Cloud Storage objects. This pipe is an
    intermediate channel which is used to receive the data on one side and allow
    for reading of the data by the Cloud Storage upload thread on the other
    side. Is effective only if `fs.gs.client.type` is set to `HTTP_API_CLIENT`.

*   `fs.gs.outputstream.upload.chunk.size` (default: `24m`)

    The number of bytes in one Google Cloud Storage upload request via the
    [`MediaHttUploader` class](https://cloud.google.com/java/docs/reference/google-api-client/latest/com.google.api.client.googleapis.media.MediaHttpUploader).
    Not supported by `STORAGE_CLIENT` (gRPC) when `fs.gs.bidi.enable` is `true` and for best performance should be a multiple of 8 MiB.

    Having a large value like 64 MiB allows the upload to Cloud Storage to be
    faster due to smaller number of HTTP requests needed for upload. But on the
    other side if there are many files (partitions) being written at the same
    time then each file will hold 64 MiB buffer in memory, i.e. if 250 files are
    written at once then the total memory requirement will be 250 * 64 MiB = 16
    GiB of memory, which may result in OOM.

    To arrive to the optimal value this parameter needs to be tweaked based on
    the upload performance and number of concurrent files being written.

*   `fs.gs.outputstream.upload.cache.size` (default: `0`)

    The upload cache size in bytes used for high-level upload retries. To
    disable this feature set this property to zero or negative value. Retry will
    be performed if total size of written/uploaded data to the object is less
    than or equal to the cache size. Is effective only if `fs.gs.client.type` is set to `HTTP_API_CLIENT`.

*   `fs.gs.outputstream.direct.upload.enable` (default: `false`)

    Enables Cloud Storage direct uploads. Is effective only if `fs.gs.client.type` is set to `HTTP_API_CLIENT`.

*   `fs.gs.outputstream.sync.min.interval` (default: `0`)

    Output stream configuration that controls the minimum interval between
    consecutive syncs. This allows to avoid getting rate-limited by Google Cloud
    Storage. Default is `0` - no wait between syncs. Note that `hflush()` will
    be no-op if called more frequently than minimum sync interval and `hsync()`
    will block until an end of a min sync interval.

*   `fs.gs.operation.compose.delete-source.enable` (default: `false`)

    If `true`, deletes intermediate temporary source objects during compose operations
    in Hadoop stream writes (`GoogleHadoopOutputStream`), bypassing soft-delete retention.
    This is used during multi-component stream writes (e.g. workflows calling `hsync()`)
    to clean up temporary tail objects directly within the compose request instead of queuing
    asynchronous deletion tasks. This applies only to Hadoop stream write compose operations
    and does not affect regular compose operations (such as `FileSystem.concat`), nor does
    it apply to Parallel Composite Uploads (`fs.gs.client.upload.type=PARALLEL_COMPOSITE_UPLOAD`).

#### Vectored Read configuration

Knobs configure the vectoredRead API

* `fs.gs.vectored.read.min.range.seek.size` (default: `4k`)

   If next range (in sorted rangeRequest list) is in within these many bytes, it
   will be combined with exiting rangeRequest while fetching data from
   underneath channel. Result will again be decoupled once data is fetched for
   combined range request.
   Supported by `HTTP_API_CLIENT`. Supported by `STORAGE_CLIENT` (gRPC) only when `fs.gs.bidi.enable` is `false`.

* `fs.gs.vectored.read.merged.range.max.size` (default: `8m`)
   It controls the length of content requested via merged/combined range request.
   If by merging ranges resulted content is greater than this value, ranges will
   not be merged. Do, consider increasing this value if task queue of range
   request is overloaded.
   Supported by `HTTP_API_CLIENT`. Supported by `STORAGE_CLIENT` (gRPC) only when `fs.gs.bidi.enable` is `false`.

* `fs.gs.vectored.read.threads` (default: `16`)
   It controls the parallel processing of range request. These threads will be
   shared across all readVectored invocation. If the task queue of range request
   is overloaded do consider increasing this value.
   Supported by `HTTP_API_CLIENT`, `STORAGE_CLIENT` (gRPC) only when `fs.gs.bidi.enable` is `false`. If `fs.gs.bidi.enable` is `true`, `fs.gs.bidi.thread.count` is used instead.

### HTTP transport configuration

**Note: Retry configuration is only valid for client type=HTTP_API_CLIENT for now.**

*   `fs.gs.http.max.retry` (default: `10`)

    The maximum number of retries for low-level HTTP requests to Google Cloud
    Storage when server errors (code: `5XX`) or I/O errors are encountered.

*   `fs.gs.http.connect-timeout` (default: `5s`)

    Timeout to establish a connection. Use `0` for an infinite timeout.

*   `fs.gs.http.read-timeout` (default: `5s`)

    Timeout to read from an established connection. Use `0` for an infinite
    timeout.

#### API client configuration

*   `fs.gs.storage.root.url` (default: `https://storage.googleapis.com/`)

    Google Cloud Storage root URL. This only overrides the JSON/REST endpoint and
    carries no universe semantics (no credential universe-domain validation, and
    it does not affect the gRPC endpoint). For Trusted Partner Cloud /
    multi-universe (TPC) deployments, prefer `fs.gs.universe.domain`, which routes
    both the JSON/REST and gRPC clients and validates the credentials' universe
    domain. When both are set, this explicit root URL takes precedence over the
    universe-domain-derived endpoint.

*   `fs.gs.storage.service.path` (default: `storage/v1/`)

    Google Cloud Storage service path.

*   `fs.gs.universe.domain` (default: none)

    Universe domain to target, for Trusted Partner Cloud / multi-universe
    deployments (e.g. `my-partner-universe.com`). When set, both the JSON/REST
    and gRPC clients route requests to `storage.<universe-domain>` and validate
    it against the credentials' universe domain. When unset, the
    `GOOGLE_CLOUD_UNIVERSE_DOMAIN` environment variable is used as a fallback;
    if that is also unset, the default Google universe (`googleapis.com`) is
    targeted. An explicitly configured `fs.gs.storage.root.url` takes precedence
    over the universe-domain-derived endpoint. Direct Google Access (DirectPath)
    is automatically disabled for non-default universes.

### Fadvise feature configuration

*   `fs.gs.inputstream.fadvise` (default: `AUTO`)

    Tunes reading objects behavior to optimize HTTP GET requests for various use
    cases. Ignored by `STORAGE_CLIENT` (gRPC) when `fs.gs.bidi.enable` is `true`.

    This property controls fadvise feature that allows to read objects in
    different modes:

    *   `SEQUENTIAL` - in this mode connector sends a single streaming
        (unbounded) Cloud Storage request to read object from a specified
        position sequentially.

    *   `RANDOM` - in this mode connector will send bounded Cloud Storage range
        requests (specified through HTTP Range header) which are more efficient
        in some cases (e.g. reading objects in row-columnar file formats like
        ORC, Parquet, etc).

        Range request size is limited by whatever is greater, `fs.gs.io.buffer`
        or read buffer size passed by a client.

        To avoid sending too small range requests (couple bytes) - could happen
        if `fs.gs.io.buffer` is 0 and client passes very small read buffer,
        minimum range request size is limited to 2 MB by default configurable
        through `fs.gs.inputstream.min.range.request.size` property

    *   `AUTO` - in this mode (adaptive range reads) connector starts to send
        bounded range requests when reading non gzip-encoded objects instead of
        streaming requests as soon as first backward read or forward read for
        more than `fs.gs.inputstream.inplace.seek.limit` bytes was detected.

    *   `AUTO_RANDOM` - It is complementing `AUTO` mode which uses sequential
        mode to start with and adapts to bounded range requests. `AUTO_RANDOM`
        mode uses bounded channel initially and adapts to sequential requests if
        consecutive requests are within `fs.gs.inputstream.min.range.request.size`.
        gzip-encode object will bypass this adoption, it will always be a
        streaming(unbounded) channel. This helps in cases where egress limits is
        getting breached for customer because `AUTO` mode will always lead to
        one unbounded channel for a file. `AUTO_RANDOM` will avoid such unwanted
        unbounded channels.

*   `fs.gs.fadvise.request.track.count` (default: `3`)

    Self adaptive fadvise mode uses distance between the served requests to
    decide the access pattern. This property controls how many such requests
    need to be tracked. It is used when `AUTO_RANDOM` is selected.
    Ignored by `STORAGE_CLIENT` (gRPC) when `fs.gs.bidi.enable` is `true`.

*   `fs.gs.inputstream.inplace.seek.limit` (default: `8m`)

    If forward seeks are within this many bytes of the current position, seeks
    are performed by reading and discarding bytes in-place rather than opening a
    new underlying stream.
    Ignored by `STORAGE_CLIENT` (gRPC) when `fs.gs.bidi.enable` is `true`.

*   `fs.gs.inputstream.min.range.request.size` (default: `2m`)

    Minimum size in bytes of the read range for Cloud Storage request when
    opening a new stream to read an object.

### gRPC configuration

gRPC is an optimized way to connect with gcs backend. It offers
better latency and increased bandwidth. Currently supported only for read/write operations.

* `fs.gs.client.type` (default: `HTTP_API_CLIENT`)

    Valid values:

    * `HTTP_API_CLIENT` uses json api to connect to gcs backend. Uses http
      over cloudpath.

    * `STORAGE_CLIENT` uses Java-storage client to connect to gcs backend. Uses
      gRPC.

*  `fs.gs.grpc.write.enable` (default: `false`)
   Is effective only of if `STORAGE_CLIENT` is selected. Enables write to go over
   grpc.

*  `fs.gs.client.upload.type` (default: `CHUNK_UPLOAD`)
   This is only effective if `STORAGE_CLIENT` is selected.

   Valid values:

   * `CHUNK_UPLOAD` uploads file in chunks, size of chunks are configurable via
     `fs.gs.outputstream.upload.chunk.size`

* `fs.gs.storage.client.cache.enable` (default: `false`) enables gRPC storage client caching so FileSystem objects with similar configs can share the client.


### Bidi configurations
**Note:  Bidi configurations are effective only if `fs.gs.client.type` is set to `STORAGE_CLIENT` (gRPC).**
* `fs.gs.bidi.enable` (default: `false`)
     Enables reads and writes for Rapid Storage.
     Other bidi configurations only apply when this flag is true.
* `fs.gs.bidi.client.timeout` (default: `1s`)
     Maximum time in seconds to wait for the establishment of a Bidi session.
     Effective only when `fs.gs.bidi.enable` is `true`.
* `fs.gs.bidi.finalize.on.close` (default: `false`)
     This property is valid for writing to appendable objects with the bidi channel.
     If set to false, the object will not be finalized when the channel is closed.
     Effective only when `fs.gs.bidi.enable` is `true`.
* `fs.gs.bidi.thread.count` (default: `16`)
     Number of threads used by ThreadPoolExecutor in bidi channel. This executor is used to read
     individual range and populate the buffer.
     Effective only when `fs.gs.bidi.enable` is `true`.

### Performance cache configuration

*   `fs.gs.performance.cache.enable` (default: `false`)

    Enables a performance cache that temporarily stores successfully queried
    Cloud Storage objects in memory. Caching provides a faster access to the
    recently queried objects, but because objects metadata is cached,
    modifications made outside this connector instance may not be immediately
    reflected.

*   `fs.gs.performance.cache.max.entry.age` (default: `5s`)

    Maximum number of time to store a cached metadata in the performance cache
    before it's invalidated.

### Hierarchical Namespace (HNS) Configuration

* `fs.gs.hierarchical.namespace.folders.enable` (default: `true`)

    By default, the connector will use native HNS APIs for `rename` and `delete` operations
    on Hierarchical Namespace (HNS) enabled buckets. This includes using the `renameFolder` API for directory renames
    and deleting native folders during `delete` operations.

* `fs.gs.hierarchical.namespace.folders.optimization.enable` (default: `false`)

    If true, this flag enables a set of optimizations for HNS-enabled buckets to improve performance and correctness.
    These optimizations are only active when `fs.gs.hierarchical.namespace.folders.enable` is also set to `true`.
    The optimizations include using native HNS folder APIs for operations like `mkdir`, `getFileInfo`, and `list`,
    and skipping the "implicit directory repair" step for rename and delete. Enabling this flag may introduce backward
    compatibility issues with older connector versions.

### Analytics Core Configuration

* `fs.gs.analytics.core.directory.operations.enable` (default: `false`)

    Routes directory and metadata operations (`getFileStatus`, `getFileStatusWithHint`,
    `listStatus`, `mkdirs`, `delete`, `rename`, `createNonRecursive` parent lookup,
    `getFileChecksum`, and directory-conflict checks on `create`) through
    `gcs-analytics-core` instead of legacy `gcsio`.

    *   **Performance cache incompatibility:** Cannot be enabled together with
        `fs.gs.performance.cache.enable=true` (`initialize()` throws
        `IllegalArgumentException`).
    *   **Glob algorithm override:** Forces `fs.gs.glob.algorithm` to `DEFAULT`
        (logging a warning) so `globStatus` routes through Analytics Core.
    *   **HNS native folders behavior:** When `fs.gs.hierarchical.namespace.folders.enable`
        is `true` (default), Analytics Core always uses native HNS folder APIs for
        `mkdirs`, `getFileStatus`, `listStatus`, `rename`, and `delete` without creating
        placeholder objects for empty directories, regardless of
        `fs.gs.hierarchical.namespace.folders.optimization.enable=false`. Empty native
        folders created this way are not visible to older legacy connector versions
        running with `fs.gs.hierarchical.namespace.folders.optimization.enable=false`.
    *   **HNS IAM permission (`storage.buckets.get`):** Unlike the legacy `gcsio` path
        (which detects HNS via `getStorageLayout`, requiring `storage.objects.list`),
        `gcs-analytics-core` currently detects HNS via bucket metadata GET, which requires
        `storage.buckets.get`. If the principal lacks `storage.buckets.get` (HTTP 401/403),
        Analytics Core logs a warning and falls back to flat per-object operations (losing
        atomic `renameFolder`, potentially leaving empty native folders behind on rename or
        recursive delete, and no longer rejecting file creation over empty native folders).
    *   **HNS `StorageControlClient` endpoint, proxy, and retry settings:** Like legacy
        `gcsio` (`GoogleCloudStorageImpl.lazyGetStorageControlClient`), `gcs-analytics-core`
        currently wires only credentials, `User-Agent`, and `universeDomain` into
        `StorageControlClient`. Custom endpoints (`fs.gs.storage.root.url`), HTTP proxy
        settings (`fs.gs.proxy.*`), and custom retry configs do not apply to HNS folder
        RPCs until wired into `StorageControlSettings` in `gcs-analytics-core`.
    *   **Requester Pays limitation:** Although `fs.gs.requester.pays.*` is mapped to
        `user-project`, `gcs-analytics-core 1.8.0` does not propagate `user-project` on
        object metadata lookups (`getBlob`), bucket lookups/creation, or Storage Control
        folder RPCs. Do not enable this flag on Requester Pays buckets until an upstream
        `gcs-analytics-core` release with full `user-project` propagation is pinned.
    *   **Additional behavioral caveats:** Downscoped delegation tokens are not supported
        and are rejected when this flag is enabled. `fs.gs.operation.move.enable=false` is
        ignored because Analytics Core always uses the GCS move API (`moveBlob`) for object
        renames. `mkdirs` does not honor
        `fs.gs.create.items.conflict.check.staging.skip.enable` and still checks parent
        prefixes when conflict checks are enabled.
    *   **Mapped keys and Analytics Core defaults:** Enabling this flag maps
        `fs.gs.hierarchical.namespace.folders.enable`, `fs.gs.status.parallel.enable`,
        `fs.gs.create.items.conflict.check.enable`, `fs.gs.implicit.dir.repair.enable`,
        `fs.gs.bucket.delete.enable`, `fs.gs.marker.file.pattern`, `fs.gs.batch.threads`
        (clamped to `1024`), and `fs.gs.max.requests.per.batch`. Analytics Core-only
        directory options (such as
        `analytics-core.hierarchical.namespace.recursive-delete.enable`, default `true`)
        keep their Analytics Core built-in defaults unless explicitly configured.

### Cloud Storage [Requester Pays](https://cloud.google.com/storage/docs/requester-pays) feature configuration:

**Note:  Requester Pays configurations are effective only if `fs.gs.client.type` is set to `HTTP_API_CLIENT`.**

*   `fs.gs.requester.pays.mode` (default: `DISABLED`)

    Valid values:

    *   `AUTO` - Requester Pays feature enabled only for Google Cloud Storage
        buckets that require it;

    *   `CUSTOM` - Requester Pays feature enabled only for Google Cloud Storage
        buckets that are specified in the `fs.gs.requester.pays.buckets`;

    *   `DISABLED` - Requester Pays feature disabled for all Google Cloud
        Storage buckets;

    *   `ENABLED` - Requester Pays feature enabled for all Google Cloud Storage
        buckets.

*   `fs.gs.requester.pays.project.id` (not set by default)

    Google Cloud Project ID that will be used for billing when Google Cloud
    Storage Requester Pays feature is active (in `AUTO`, `CUSTOM` or `ENABLED`
    mode). If not specified and Google Cloud Storage Requester Pays is active
    then value of the `fs.gs.project.id` property will be used.

*   `fs.gs.requester.pays.buckets` (not set by default)

    Comma-separated list of Google Cloud Storage Buckets for which Google Cloud
    Storage Requester Pays feature should be activated if
    `fs.gs.requester.pays.mode` property value is set to `CUSTOM`.
