import threading
from types import SimpleNamespace
from unittest import mock

import pytest
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError

from dbt.adapters.fabricspark.connections import FabricSparkConnectionManager
from dbt.adapters.fabricspark.delta_receipt import RECEIPT_OPTION, DeltaReceipt
from dbt.adapters.fabricspark.message_retry import MessageRetryPolicy
from dbt.adapters.fabricspark.session import SessionConnection, SessionConnectionWrapper

CATALOG_SERVER_BUSY = """
com.azure.storage.blob.models.BlobStorageException: Status code 503
<Code>ServerBusy</Code>
at com.microsoft.fabric.spark.catalog.metadata.v202405.TableMetadataManagerV202405.alterTable
"""

CATALOG_SERVER_BUSY_PATTERN = (
    r"re:(?s)(?=.*TableMetadataManagerV202405\.alterTable)"
    r"(?=.*BlobStorageException)(?=.*Status code 503)(?=.*ServerBusy)"
)


def _policy() -> MessageRetryPolicy:
    return MessageRetryPolicy.for_job_retry(
        SimpleNamespace(
            enable_job_retry=True,
            job_retry_on_messages=[CATALOG_SERVER_BUSY_PATTERN],
            job_retry_max_attempts=3,
            job_retry_initial_wait_seconds=30.0,
            job_retry_max_wait_seconds=300.0,
        )
    )


def _manager(cursor, *, policy=None, connect_retries=1, retry_all=False):
    manager = FabricSparkConnectionManager.__new__(FabricSparkConnectionManager)
    manager._job_retry_policy = policy or _policy()
    connection = mock.Mock()
    connection.transaction_open = True
    connection.name = "test"
    connection.credentials = mock.Mock(
        connect_retries=connect_retries,
        retry_all=retry_all,
    )
    connection.handle.cursor.return_value = cursor
    manager.get_thread_connection = mock.Mock(return_value=connection)
    return manager


def test_retries_only_the_failed_query() -> None:
    cursor = mock.Mock()
    cursor.execute.side_effect = [RuntimeError(CATALOG_SERVER_BUSY), None]
    manager = _manager(cursor)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep") as sleep:
        manager.add_query("create or replace table target as select 1", auto_begin=False)

    assert cursor.execute.call_count == 2
    sleep.assert_called_once_with(30.0)


def test_exhausts_configured_attempts() -> None:
    cursor = mock.Mock()
    cursor.execute.side_effect = RuntimeError(CATALOG_SERVER_BUSY)
    manager = _manager(cursor)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep") as sleep:
        with pytest.raises(RuntimeError, match="ServerBusy"):
            manager.add_query("create or replace table target as select 1", auto_begin=False)

    assert cursor.execute.call_count == 3
    assert sleep.call_args_list == [mock.call(30.0), mock.call(60.0)]


@pytest.mark.parametrize(
    "message",
    [
        CATALOG_SERVER_BUSY.replace("TableMetadataManagerV202405.alterTable", ""),
        CATALOG_SERVER_BUSY.replace("BlobStorageException", ""),
        CATALOG_SERVER_BUSY.replace("Status code 503", ""),
        CATALOG_SERVER_BUSY.replace("ServerBusy", ""),
    ],
)
def test_partial_signature_is_not_retried(message) -> None:
    cursor = mock.Mock()
    cursor.execute.side_effect = RuntimeError(message)
    manager = _manager(cursor)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep") as sleep:
        with pytest.raises(RuntimeError):
            manager.add_query("create or replace table target as select 1", auto_begin=False)

    cursor.execute.assert_called_once()
    sleep.assert_not_called()


def test_no_retry_scope_disables_configured_policy() -> None:
    cursor = mock.Mock()
    cursor.execute.side_effect = RuntimeError(CATALOG_SERVER_BUSY)
    manager = _manager(cursor)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep") as sleep:
        with FabricSparkConnectionManager.no_retry():
            with pytest.raises(RuntimeError):
                manager.add_query(
                    "create or replace table target as select 1",
                    auto_begin=False,
                )

    cursor.execute.assert_called_once()
    sleep.assert_not_called()


def test_job_retry_budget_is_not_multiplied_by_retry_all() -> None:
    cursor = mock.Mock()
    cursor.execute.side_effect = RuntimeError(CATALOG_SERVER_BUSY)
    manager = _manager(cursor, connect_retries=0, retry_all=True)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep") as sleep:
        with pytest.raises(RuntimeError, match="ServerBusy"):
            manager.add_query("create or replace table target as select 1", auto_begin=False)

    assert cursor.execute.call_count == 3
    assert sleep.call_args_list == [mock.call(30.0), mock.call(60.0)]


def test_statement_timeout_is_never_retried_by_job_pattern() -> None:
    cursor = mock.Mock()
    cursor.execute.side_effect = DbtDatabaseError(
        "Timeout (43200s) waiting for statement 42 to complete. "
        "Increase `statement_timeout` in profiles.yml."
    )
    policy = MessageRetryPolicy.for_job_retry(
        SimpleNamespace(
            enable_job_retry=True,
            job_retry_on_messages=["Timeout"],
            job_retry_max_attempts=3,
            job_retry_initial_wait_seconds=30.0,
            job_retry_max_wait_seconds=300.0,
        )
    )
    manager = _manager(cursor, policy=policy, connect_retries=0, retry_all=True)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep") as sleep:
        with pytest.raises(DbtRuntimeError, match="statement 42"):
            manager.add_query("select 1", auto_begin=False)

    cursor.execute.assert_called_once()
    sleep.assert_not_called()


def test_generic_retry_honours_connect_retries_as_retry_count() -> None:
    cursor = mock.Mock()
    cursor.execute.side_effect = [
        RuntimeError("Failed to get database metadata: Read timed out"),
        None,
    ]
    manager = _manager(cursor, policy=MessageRetryPolicy.disabled(), connect_retries=1)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep") as sleep:
        manager.add_query("select 1", auto_begin=False)

    assert cursor.execute.call_count == 2
    sleep.assert_called_once_with(5)


CTAS = "/* dbt */ create or replace table target using delta as select 1 as id"
OPTED_IN_CTAS = CTAS.replace("using delta", f"using delta {RECEIPT_OPTION}")
DRIVER_ANALYSIS = [
    "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations$.resolveRelation",
    "org.apache.spark.sql.execution.QueryExecution.analyzed",
    "org.apache.spark.sql.execution.QueryExecution.assertAnalyzed",
    "org.apache.spark.sql.classic.Dataset$.$anonfun$ofRows$5",
    "org.apache.spark.sql.SparkSession.withActive",
    "org.apache.spark.sql.classic.Dataset$.ofRows",
    "org.apache.spark.sql.classic.SparkSession.$anonfun$sql$1",
    "org.apache.spark.sql.SparkSession.withActive",
    "org.apache.spark.sql.classic.SparkSession.sql",
    "java.lang.reflect.Method.invoke",
    "py4j.reflection.MethodInvoker.invoke",
]
PATH_READ = ["example.AzureStorageHandler.listPaths", "example.OnelakeExternalCatalog.getTable"]
ARTIFACT_READ = [
    "example.UserContextOnelakePbiObjectsResolver.getArtifact",
    "example.OnelakeExternalCatalog.databaseExists",
]


def _spark_failure(frames, message="catalog request timed out"):
    from py4j.protocol import Py4JJavaError

    class SparkError(Py4JJavaError):
        def __str__(self):
            return message

    elements = []
    for frame in frames:
        cls, method = frame.rsplit(".", 1)
        element = mock.Mock()
        element.getClassName.return_value = cls
        element.getMethodName.return_value = method
        elements.append(element)
    throwable = mock.Mock(_target_id="test")
    throwable.getStackTrace.return_value = elements
    return SparkError(message, throwable)


def _session_manager(policy=None):
    handle = object.__new__(SessionConnection)
    handle._fail_fast_cancelled = threading.Event()
    handle._analysis_error = ArithmeticError
    spark = handle._spark_session = mock.Mock()
    manager = _manager(None, policy=policy, connect_retries=8, retry_all=True)
    conn = manager.get_thread_connection()
    conn.credentials.method = "session"
    conn.handle = SessionConnectionWrapper(handle)
    return manager, handle, spark


@pytest.fixture
def tagged_sql(monkeypatch):
    receipt = DeltaReceipt("`target`", [], "test-token")
    tagged = OPTED_IN_CTAS.replace("__dbt_fabricspark_delta_receipt__", receipt.token)
    monkeypatch.setattr(DeltaReceipt, "prepare", lambda spark, sql: (tagged, receipt))
    return tagged


def test_unopted_session_replace_retains_configured_post_commit_retry():
    policy = MessageRetryPolicy(("UpdateCatalog$.replaceTable",), 2, 30, 60)
    manager, handle, spark = _session_manager(policy=policy)
    frames = [
        "example.UpdateCatalog$.replaceTable",
        "example.CreateDeltaTableCommand.runPostCommitUpdates",
    ]
    message = "catalog timed out" + "".join(f"\nat {frame}(X:1)" for frame in frames)
    spark.sql.side_effect = [_spark_failure(frames, message), mock.Mock()]
    with mock.patch.object(handle, "wait_for_retry") as wait:
        manager.add_query(CTAS)
    assert spark.sql.call_args_list == [mock.call(CTAS), mock.call(CTAS)]
    wait.assert_called_once_with(30.0)
    spark._jsparkSession.sessionState.assert_not_called()


@pytest.mark.parametrize("safe_attempts", [0, 2])
def test_catalog_write_outcome_is_checked_even_on_last_attempt(safe_attempts, tagged_sql):
    policy = MessageRetryPolicy(("timed out",), 2, 4, 6)
    manager, handle, spark = _session_manager(policy=policy)
    failures = iter(
        [
            _spark_failure(PATH_READ + DRIVER_ANALYSIS),
            _spark_failure(
                ARTIFACT_READ + ["example.Analysis.resolve"] * 450 + DRIVER_ANALYSIS,
                "java.util.concurrent.CompletionException: ConnectionPoolTimeoutException",
            ),
        ][:safe_attempts]
    )
    history = ["unrelated previous writer"]

    def execute(sql):
        assert sql == tagged_sql
        analysis_error = next(failures, None)
        if analysis_error:
            raise analysis_error
        history.append("this write")
        raise _spark_failure(
            ARTIFACT_READ + ["example.CreateDeltaTableCommand.runPostCommitUpdates"]
        )

    spark.sql.side_effect = execute
    with mock.patch.object(handle, "wait_for_retry") as wait:
        with pytest.raises(DbtRuntimeError, match="not replayed.*Delta history"):
            manager.add_query(OPTED_IN_CTAS, retryable_exceptions=(Exception,))

    assert history == ["unrelated previous writer", "this write"]
    assert spark.sql.call_count == safe_attempts + 1
    assert wait.call_count == safe_attempts
    if safe_attempts:
        first, second = (call.args[0] for call in wait.call_args_list)
        assert 2 <= first <= 4 and 3 <= second <= 6


@pytest.mark.parametrize(
    "frames",
    [
        PATH_READ,
        DRIVER_ANALYSIS,
        PATH_READ + DRIVER_ANALYSIS[:-1] + ["example.Command.run"],
        PATH_READ + ["example.UpdateCatalog.updateSchema"] + DRIVER_ANALYSIS,
    ],
)
def test_unproven_opted_in_replace_never_reaches_fallbacks(frames, tagged_sql):
    manager, handle, spark = _session_manager()
    spark.sql.side_effect = _spark_failure(frames)
    with mock.patch.object(handle, "wait_for_retry") as wait:
        with pytest.raises(DbtRuntimeError, match="not replayed"):
            manager.add_query(OPTED_IN_CTAS, retryable_exceptions=(Exception,))
    spark.sql.assert_called_once_with(tagged_sql)
    wait.assert_not_called()


def test_cancellation_during_catalog_backoff_does_not_restart_sql(tagged_sql):
    manager, handle, spark = _session_manager()
    spark.sql.side_effect = _spark_failure(PATH_READ + DRIVER_ANALYSIS)

    def cancel(_):
        handle.mark_fail_fast_cancelled()
        return True

    with mock.patch.object(handle._fail_fast_cancelled, "wait", side_effect=cancel):
        with pytest.raises(DbtRuntimeError, match="cancelled"):
            manager.add_query(OPTED_IN_CTAS)
    spark.sql.assert_called_once_with(tagged_sql)


def test_initial_catalog_failure_can_retry_to_success(tagged_sql):
    manager, handle, spark = _session_manager()
    spark.sql.side_effect = [_spark_failure(ARTIFACT_READ + DRIVER_ANALYSIS), mock.Mock()]
    with mock.patch.object(handle, "wait_for_retry") as wait:
        manager.add_query(OPTED_IN_CTAS)
    assert spark.sql.call_args_list == [mock.call(tagged_sql)] * 2
    wait.assert_called_once()


def test_nested_cause_is_not_evidence_of_the_outer_write_phase(tagged_sql):
    manager, handle, spark = _session_manager()
    exc = _spark_failure([], "catalog unavailable\n" + "\n".join(PATH_READ + DRIVER_ANALYSIS))
    exc.java_exception.getCause.return_value = _spark_failure(
        PATH_READ + DRIVER_ANALYSIS
    ).java_exception
    spark.sql.side_effect = exc
    with mock.patch.object(handle, "wait_for_retry") as wait:
        with pytest.raises(DbtRuntimeError, match="not replayed.*catalog unavailable"):
            manager.add_query(OPTED_IN_CTAS)
    spark.sql.assert_called_once_with(tagged_sql)
    wait.assert_not_called()


def test_catalog_read_retains_generic_retry():
    manager, handle, spark = _session_manager()
    spark.sql.side_effect = [RuntimeError("catalog timeout"), mock.Mock()]
    with mock.patch.object(handle, "wait_for_retry") as wait:
        manager.add_query("describe table target")
    assert spark.sql.call_count == 2
    wait.assert_called_once_with(5)
