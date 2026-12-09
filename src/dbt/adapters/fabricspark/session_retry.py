from __future__ import annotations

from typing import TYPE_CHECKING

from dbt_common.exceptions import DbtRuntimeError

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

_SQL = "org.apache.spark.sql."
_EXEC = _SQL + "execution.QueryExecution."
_DATASET = _SQL + "classic.Dataset$."
_SESSION = _SQL + "classic.SparkSession."
_ACTIVE = _SQL + "SparkSession.withActive"
_RESOLVE = _SQL + "catalyst.analysis.Analyzer$ResolveRelations$.resolveRelation"
_LOGICAL = _SQL + "catalyst.plans.logical."
_READ_PLANS = {
    "Aggregate",
    "DescribeColumn",
    "DescribeRelation",
    "Distinct",
    "Except",
    "Filter",
    "GlobalLimit",
    "Intersect",
    "Project",
    "Sort",
    "Union",
}


def _initial_catalog_lookup(frames: list[str]) -> bool:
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


def _initial_existence_check(plan: str, frames: list[str]) -> bool:
    command = _SQL + f"execution.datasources.v2.{plan}Exec.run"
    try:
        i = frames.index(command)
    except ValueError:
        return False
    expected = [
        ".OnelakeExternalCatalog.tableExists",
        "super$tableExists",
        ".SupportsPathIdentifier.tableExists",
        ".AbstractDeltaCatalog.tableExists",
    ]
    return (
        i >= 6
        and all(f.endswith(suffix) for f, suffix in zip(frames[i - 4 : i], expected))
        and ".AbstractDeltaCatalog." in frames[i - 3]
        and any(f.endswith(".AzureStorageHandler.listPaths") for f in frames[: i - 5])
        and frames[i - 5].endswith(".OnelakeExternalCatalog.getTable")
        and frames[i + 1 : i + 2]
        == [_SQL + "execution.datasources.v2.V2CommandExec.result$lzycompute"]
        and sum(f.endswith("Exec.run") for f in frames) == 1
        and _has_gateway_sql_tail(frames[i + 1 :])
    )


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


def session_catalog_retry(spark: SparkSession, sql: str, exc: Exception) -> bool:
    """Return True for a proven initial table lookup, False for a read, else fail closed."""
    from py4j.protocol import Py4JError
    from pyspark.errors import PySparkException

    try:
        # Parse only: never analyze the plan, look up a table, or submit another statement.
        plan = spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
        name = plan.getClass().getName()
        if name == _LOGICAL + "UnresolvedWith":
            name = plan.child().getClass().getName()
    except (Py4JError, PySparkException, OSError) as diagnostic:
        raise unknown_write_outcome(
            exc, f"Could not identify the statement: {diagnostic}. "
        ) from exc

    if name.startswith(_LOGICAL) and (
        name.removeprefix(_LOGICAL) in _READ_PLANS or name.startswith(_LOGICAL + "Show")
    ):
        return False
    kind = name.removeprefix(_LOGICAL)
    if kind in {"CreateTableAsSelect", "ReplaceTableAsSelect", "CreateTable", "DropTable"}:
        frames = _outer_frames(exc)
        if _initial_catalog_lookup(frames) or (
            kind in {"CreateTable", "DropTable"} and _initial_existence_check(kind, frames)
        ):
            return True

    raise unknown_write_outcome(exc) from exc


def unknown_write_outcome(exc: Exception, detail: str = "") -> DbtRuntimeError:
    return DbtRuntimeError(
        f"{detail}Statement was not replayed because it may already have committed. "
        "Inspect the target's Delta history and catalog metadata "
        f"before rerunning. Original error: {exc}"
    )
