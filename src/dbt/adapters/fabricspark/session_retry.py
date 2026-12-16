from __future__ import annotations

from dbt_common.exceptions import DbtRuntimeError

_SQL = "org.apache.spark.sql."
_EXEC = _SQL + "execution.QueryExecution."
_ACTIVE = _SQL + "SparkSession.withActive"
_RESOLVE = _SQL + "catalyst.analysis.Analyzer$ResolveRelations$."
_METADATA = "com.microsoft.azure.trident.spark.sql.SparkCatalogHelper.getDatabaseMetadata"
_CATALOG = "com.microsoft.fabric.spark.catalog."
_ABFS = "org.apache.hadoop.fs.azurebfs.services."


class SessionCancelled(DbtRuntimeError):
    pass


def initial_catalog_lookup(exc: Exception) -> bool:
    from py4j.protocol import Py4JError

    origin = _java_origin(exc)
    if origin is None:
        return False
    try:
        lookup = _driver_lookup(origin)
        if not lookup:
            return False
        if _is_catalog_read(lookup) or _is_delta_log_read(lookup):
            return True
        if (
            lookup[0] != _METADATA
            or origin.getClass().getName() != "java.lang.IllegalStateException"
            or origin.getMessage() != "Failed to get database metadata"
        ):
            return False

        cause = origin.getCause()
        if (
            cause is None
            or cause.getClass().getName() != "java.util.concurrent.CompletionException"
        ):
            return False
        timeout = cause.getCause()
        if timeout is None or timeout.getClass().getName() != "java.net.SocketTimeoutException":
            return False

        # Each linked throwable must independently lead into the same driver lookup.
        if _driver_lookup(cause)[-len(lookup) :] != lookup:
            return False
        nested = _driver_lookup(timeout)
        if nested[-len(lookup) :] != lookup:
            return False
        read = nested[: -len(lookup)]
        api = read.index(_CATALOG + "onelake.V1TableApiClientImpl.resolveArtifact")
        artifact = read.index(
            _CATALOG + "onelake.UserContextOnelakePbiObjectsResolver.getArtifact", api + 1
        )
        return _CATALOG + "OnelakeExternalCatalog.databaseExists" in read[artifact + 1 :]
    except (Py4JError, OSError, ValueError):
        return False


def _driver_lookup(throwable) -> list[str]:
    frames = [f"{f.getClassName()}.{f.getMethodName()}" for f in throwable.getStackTrace()]
    try:
        resolve = next(
            i
            for i, f in enumerate(frames)
            if f.startswith(_RESOLVE) and f.endswith("resolveRelation")
        )
        analyzed = frames.index(_EXEC + "analyzed", resolve)
    except (StopIteration, ValueError):
        return []
    if any(
        "CreateDeltaTableCommand." in frame
        or ".UpdateCatalog" in frame
        or "commandExecuted" in frame
        or "eagerlyExecuteCommands" in frame
        for frame in frames
    ):
        return []

    # A nested analyzer also calls assertAnalyzed. Its caller must be the driver's
    # top-level Dataset.ofRows -> SparkSession.sql, not a command or a second SQL call.
    # Spark 4 moved both classes to the classic package.
    tail = frames[analyzed + 1 :]
    if any(_driver_sql(tail, _SQL + package) for package in ("classic.", "")):
        return frames[: resolve + 1]
    return []


def _is_catalog_read(lookup: list[str]) -> bool:
    for i, frame in enumerate(lookup):
        if frame == _CATALOG + "metadata.Helpers$.await" or frame.endswith(
            (".AzureStorageHandler.listPaths", ".UserContextOnelakePbiObjectsResolver.getArtifact")
        ):
            return any(
                f.endswith(
                    (".OnelakeExternalCatalog.getTable", ".OnelakeExternalCatalog.databaseExists")
                )
                for f in lookup[i + 1 :]
            )
    return False


def _is_delta_log_read(lookup: list[str]) -> bool:
    if not lookup[0].startswith(_ABFS + "AbfsRestOperation.") or any(
        marker in frame
        for frame in lookup
        for marker in (
            ".commands.",
            ".OptimisticTransaction",
            ".TransactionalWrite.",
            ".DataFrameWriter",
            ".FileFormatWriter.",
            ".AbfsOutputStream.",
        )
    ):
        return False
    read = next(
        (
            i
            for i, frame in enumerate(lookup)
            if frame in (_ABFS + "AbfsDfsClient.listPath", _ABFS + "AbfsDfsClient.getPathStatus")
        ),
        None,
    )
    if read is None:
        return False
    log_store = lookup.index("io.delta.storage.AzureLogStoreWildfire.listFrom", read + 1)
    snapshot = lookup.index(_SQL + "delta.SnapshotManagement.listFrom", log_store + 1)
    return _SQL + "delta.catalog.DeltaTableV2.initialSnapshot" in lookup[snapshot + 1 :]


def _driver_sql(tail: list[str], package: str) -> bool:
    dataset, session = package + "Dataset$.", package + "SparkSession."
    return (
        len(tail) >= 8
        and tail[0] == _EXEC + "assertAnalyzed"
        and tail[1].startswith(dataset + "$anonfun$ofRows$")
        and tail[2:4] == [_ACTIVE, dataset + "ofRows"]
        and tail[4].startswith(session + "$anonfun$sql$")
        and tail[5:7] == [_ACTIVE, session + "sql"]
        and _has_gateway_sql_tail(tail[6:], session + "sql")
    )


def _java_origin(exc: Exception):
    from py4j.protocol import Py4JJavaError
    from pyspark.errors.exceptions.captured import CapturedException

    if isinstance(exc, Py4JJavaError):
        return exc.java_exception
    if isinstance(exc, DbtRuntimeError) and isinstance(exc.__cause__, CapturedException):
        return exc.__cause__._origin
    if isinstance(exc, CapturedException):
        return exc._origin
    return None


def _has_gateway_sql_tail(frames: list[str], sql: str) -> bool:
    i = 0
    while i < len(frames) and frames[i] == sql:
        i += 1
    while i < len(frames) and frames[i].startswith(
        ("jdk.internal.reflect.", "sun.reflect.", "java.lang.reflect.")
    ):
        i += 1
    return i < len(frames) and frames[i] == "py4j.reflection.MethodInvoker.invoke"
