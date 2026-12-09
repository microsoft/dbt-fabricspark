from __future__ import annotations

from dbt_common.exceptions import DbtRuntimeError

_SQL = "org.apache.spark.sql."
_EXEC = _SQL + "execution.QueryExecution."
_DATASET = _SQL + "classic.Dataset$."
_SESSION = _SQL + "classic.SparkSession."
_ACTIVE = _SQL + "SparkSession.withActive"
_RESOLVE = _SQL + "catalyst.analysis.Analyzer$ResolveRelations$.resolveRelation"


def initial_catalog_lookup(exc: Exception) -> bool:
    frames = _outer_frames(exc)
    try:
        resolve = frames.index(_RESOLVE)
        analyzed = frames.index(_EXEC + "analyzed", resolve)
    except ValueError:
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
    tail = frames[analyzed + 1 :]
    if not (
        len(tail) >= 8
        and tail[0] == _EXEC + "assertAnalyzed"
        and tail[1].startswith(_DATASET + "$anonfun$ofRows$")
        and tail[2:4] == [_ACTIVE, _DATASET + "ofRows"]
        and tail[4].startswith(_SESSION + "$anonfun$sql$")
        and tail[5:7] == [_ACTIVE, _SESSION + "sql"]
    ):
        return False
    return _has_gateway_sql_tail(tail[6:])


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
    except (Py4JError, OSError) as diagnostic:
        raise unknown_write_outcome(
            exc, f"Could not inspect the JVM stack: {diagnostic}. "
        ) from exc


def _has_gateway_sql_tail(frames: list[str]) -> bool:
    try:
        i = frames.index(_SESSION + "sql")
    except ValueError:
        return False
    while i < len(frames) and frames[i] == _SESSION + "sql":
        i += 1
    while i < len(frames) and frames[i].startswith(
        ("jdk.internal.reflect.", "sun.reflect.", "java.lang.reflect.")
    ):
        i += 1
    return i < len(frames) and frames[i] == "py4j.reflection.MethodInvoker.invoke"


def post_commit_catalog_timeout(exc: Exception) -> bool:
    if not any(term in str(exc).lower() for term in ("timeout", "timed out")):
        return False
    frames = _outer_frames(exc)
    for i, frame in enumerate(frames):
        if frame.endswith(".CreateDeltaTableCommand.runPostCommitUpdates"):
            return any(
                f.endswith((".UpdateCatalog$.replaceTable", ".UpdateCatalog.updateSchema"))
                for f in frames[:i]
            )
    return False


def unknown_write_outcome(exc: Exception, detail: str = "") -> DbtRuntimeError:
    return DbtRuntimeError(
        f"{detail}Statement was not replayed because it may already have committed. "
        "Inspect the target's Delta history and catalog metadata "
        f"before rerunning. Original error: {exc}"
    )
