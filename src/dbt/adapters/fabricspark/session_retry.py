from __future__ import annotations

from dbt_common.exceptions import DbtRuntimeError

_SQL = "org.apache.spark.sql."
_EXEC = _SQL + "execution.QueryExecution."
_ACTIVE = _SQL + "SparkSession.withActive"
_RESOLVE = _SQL + "catalyst.analysis.Analyzer$ResolveRelations$."


def initial_catalog_lookup(exc: Exception) -> bool:
    frames = _outer_frames(exc)
    try:
        resolve = next(
            i
            for i, f in enumerate(frames)
            if f.startswith(_RESOLVE) and f.endswith("resolveRelation")
        )
        analyzed = frames.index(_EXEC + "analyzed", resolve)
    except (StopIteration, ValueError):
        return False

    lookup = frames[:resolve]
    read = next(
        (
            i
            for i, frame in enumerate(lookup)
            if frame.endswith(
                (
                    ".AzureStorageHandler.listPaths",
                    ".UserContextOnelakePbiObjectsResolver.getArtifact",
                )
            )
        ),
        None,
    )
    if read is None or not any(
        frame.endswith(
            (".OnelakeExternalCatalog.getTable", ".OnelakeExternalCatalog.databaseExists")
        )
        for frame in lookup[read + 1 :]
    ):
        return False
    if any(
        "CreateDeltaTableCommand." in frame
        or ".UpdateCatalog" in frame
        or "commandExecuted" in frame
        or "eagerlyExecuteCommands" in frame
        for frame in frames
    ):
        return False

    # A nested analyzer also calls assertAnalyzed. Its caller must be the driver's
    # top-level Dataset.ofRows -> SparkSession.sql, not a command or a second SQL call.
    # Spark 4 moved both classes to the classic package.
    tail = frames[analyzed + 1 :]
    return any(_driver_sql(tail, _SQL + package) for package in ("classic.", ""))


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


def _outer_frames(exc: Exception) -> list[str]:
    from py4j.protocol import Py4JError, Py4JJavaError
    from pyspark.errors.exceptions.captured import CapturedException

    origin = None
    if isinstance(exc, Py4JJavaError):
        origin = exc.java_exception
    elif isinstance(exc, DbtRuntimeError) and isinstance(exc.__cause__, CapturedException):
        origin = exc.__cause__._origin
    elif isinstance(exc, CapturedException):
        origin = exc._origin
    if origin is None:
        return []
    try:
        return [f"{f.getClassName()}.{f.getMethodName()}" for f in origin.getStackTrace()]
    except (Py4JError, OSError):
        return []


def _has_gateway_sql_tail(frames: list[str], sql: str) -> bool:
    i = 0
    while i < len(frames) and frames[i] == sql:
        i += 1
    while i < len(frames) and frames[i].startswith(
        ("jdk.internal.reflect.", "sun.reflect.", "java.lang.reflect.")
    ):
        i += 1
    return i < len(frames) and frames[i] == "py4j.reflection.MethodInvoker.invoke"
