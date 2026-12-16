import threading
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from multiprocessing import get_context
from types import SimpleNamespace
from unittest import mock

import pytest
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError

from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.fabricspark.catalog_pressure import (
    CatalogBackpressure,
    NamespaceCache,
    namespace_key,
)
from dbt.adapters.fabricspark.connections import FabricSparkConnectionManager
from dbt.adapters.fabricspark.delta_receipt import (
    RECEIPT_OPTION,
    DeltaReceipt,
    StaleCatalog,
    UnverifiedDeltaWrite,
    _fabric_catalog_fields,
)
from dbt.adapters.fabricspark.message_retry import MessageRetryPolicy
from dbt.adapters.fabricspark.session import SessionConnection, SessionConnectionWrapper
from dbt.adapters.fabricspark.session_retry import SessionCancelled, initial_catalog_lookup
from dbt.graph.thread_pool import DbtThreadPool

from .utils import profile_from_dict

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


@pytest.mark.parametrize(
    ("settings", "attempts"),
    [
        ({}, 2),
        ({"session_statement_retries": False}, 1),
        ({"session_statement_retries": False, "job_retry_on_messages": ["temporary"]}, 1),
    ],
)
@pytest.mark.parametrize("sql", ["select 1", "create schema if not exists test"])
def test_session_statement_retries_on_dbt_worker(settings, attempts, sql):
    output = {
        "type": "fabricspark",
        "method": "session",
        "threads": 1,
        "spark_config": {"name": "test"},
        "connect_retries": 0,
        **settings,
    }
    profile = profile_from_dict({"target": "test", "outputs": {"test": output}}, "test")
    manager = FabricSparkConnectionManager(profile, get_context("spawn"))
    cursor = mock.Mock()
    cursor.execute.side_effect = [RuntimeError("temporary synthetic failure"), None]

    def execute():
        connection = manager.set_connection_name("worker")
        connection.handle = mock.Mock()
        connection.handle.cursor.return_value = cursor
        manager.add_query(sql, auto_begin=False)

    with (
        manager.no_retry(),
        DbtThreadPool(1) as pool,
    ):
        if attempts == 1:
            with pytest.raises(DbtRuntimeError, match="temporary synthetic failure"):
                pool.apply(execute)
        else:
            pool.apply(execute)
    assert cursor.execute.call_args_list == [mock.call(sql, None)] * attempts
    assert cursor.handle.wait_for_retry.call_count == attempts - 1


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


CTAS = "create or replace table target using delta {option} as select 1 as id"
TAGGED = CTAS.format(option="OPTIONS ('userMetadata' 'first')")
POLICY = MessageRetryPolicy(("timed out",), 2, 30, 60)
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
SPARK_35_ANALYSIS = [
    "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations$.$anonfun$resolveRelation$3",
    "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRelations$."
    "org$apache$spark$sql$catalyst$analysis$Analyzer$ResolveRelations$$resolveRelation",
    "org.apache.spark.sql.execution.QueryExecution.analyzed$lzycompute",
    "org.apache.spark.sql.execution.QueryExecution.analyzed",
    "org.apache.spark.sql.execution.QueryExecution.assertAnalyzed",
    "org.apache.spark.sql.Dataset$.$anonfun$ofRows$2",
    "org.apache.spark.sql.SparkSession.withActive",
    "org.apache.spark.sql.Dataset$.ofRows",
    "org.apache.spark.sql.SparkSession.$anonfun$sql$1",
    "org.apache.spark.sql.SparkSession.withActive",
    "org.apache.spark.sql.SparkSession.sql",
    "org.apache.spark.sql.SparkSession.sql",
    "jdk.internal.reflect.NativeMethodAccessorImpl.invoke0",
    "java.lang.reflect.Method.invoke",
    "py4j.reflection.MethodInvoker.invoke",
]
PATH_READ = ["example.AzureStorageHandler.listPaths", "example.OnelakeExternalCatalog.getTable"]
ARTIFACT_READ = [
    "example.UserContextOnelakePbiObjectsResolver.getArtifact",
    "example.OnelakeExternalCatalog.databaseExists",
]
POST_COMMIT = [
    "example.FabricCatalog.getSchema",
    "org.apache.spark.sql.catalyst.catalog.SessionCatalog.requireDbExists",
    "org.apache.spark.sql.catalyst.catalog.SessionCatalog.alterTable",
    "org.apache.spark.sql.delta.hooks.UpdateCatalog$.replaceTable",
    "org.apache.spark.sql.delta.commands.CreateDeltaTableCommand.runPostCommitUpdates",
] + DRIVER_ANALYSIS[3:]
FUTURE_WAIT = [
    "scala.concurrent.Await$.result",
    "com.microsoft.fabric.spark.catalog.metadata.Helpers$.await",
    "com.microsoft.fabric.spark.catalog.metadata.DefaultSchemaMetadataManager.getSchema",
    "com.microsoft.fabric.spark.catalog.OnelakeExternalCatalog.databaseExists",
    "org.apache.spark.sql.catalyst.catalog.SessionCatalog.requireDbExists",
    "org.apache.spark.sql.execution.datasources.v2.V2SessionCatalog.loadTable",
]
ABFS_CLIENT = "org.apache.hadoop.fs.azurebfs.services.AbfsDfsClient."
DELTA_LOG_READ = [
    "org.apache.hadoop.fs.azurebfs.services.AbfsRestOperation.completeExecute",
    ABFS_CLIENT + "listPath",
    "io.delta.storage.AzureLogStoreWildfire.listFrom",
    "org.apache.spark.sql.delta.storage.LogStoreAdaptor.listFrom",
    "org.apache.spark.sql.delta.SnapshotManagement.listFrom",
    "org.apache.spark.sql.delta.catalog.DeltaTableV2.initialSnapshot",
]
ABFS_FAILURES = [
    (
        "listPath",
        'Operation failed: "The operation has timed out.", 500, GET, '
        "https://example.invalid/?directory=Tables/example/_delta_log&timeout=90s, "
        "OperationTimedOut",
    ),
    (
        "getPathStatus",
        'Operation failed: "Service Unavailable", 503, HEAD, '
        "https://example.invalid/Tables/example/_delta_log?action=getStatus&timeout=90s",
    ),
    (
        "getPathStatus",
        "Status code: -1 error code: null error message: "
        "java.net.SocketTimeoutException: Read timed out",
    ),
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


@pytest.mark.parametrize(
    "frames, expected",
    [
        (PATH_READ + DRIVER_ANALYSIS, True),
        (ARTIFACT_READ + ["example.Analysis.resolve"] * 450 + DRIVER_ANALYSIS, True),
        (PATH_READ + SPARK_35_ANALYSIS, True),
        (PATH_READ + DRIVER_ANALYSIS[:5] + SPARK_35_ANALYSIS[7:], False),
        (PATH_READ, False),
        (DRIVER_ANALYSIS, False),
        (PATH_READ + DRIVER_ANALYSIS[:-1] + ["example.Command.run"], False),
        (PATH_READ + ["example.UpdateCatalog.updateSchema"] + DRIVER_ANALYSIS, False),
        (POST_COMMIT, False),
        (FUTURE_WAIT + DRIVER_ANALYSIS, True),
        (FUTURE_WAIT + DRIVER_ANALYSIS[:-1] + ["example.Command.run"], False),
    ],
)
def test_initial_catalog_lookup_requires_the_driver_analysis_stack(frames, expected):
    assert initial_catalog_lookup(_spark_failure(frames)) is expected


@pytest.mark.parametrize("method, message", ABFS_FAILURES)
@pytest.mark.parametrize("analysis", [DRIVER_ANALYSIS, SPARK_35_ANALYSIS])
def test_abfs_delta_log_read_requires_initial_driver_analysis(method, message, analysis):
    frames = [DELTA_LOG_READ[0], ABFS_CLIENT + method] + DELTA_LOG_READ[2:] + analysis
    assert initial_catalog_lookup(_spark_failure(frames, message))


@pytest.mark.parametrize(
    "frames",
    [
        DELTA_LOG_READ,
        DELTA_LOG_READ[1:] + DRIVER_ANALYSIS,
        DELTA_LOG_READ[:1] + [ABFS_CLIENT + "read"] + DELTA_LOG_READ[2:] + DRIVER_ANALYSIS,
        DELTA_LOG_READ[:1] + [ABFS_CLIENT + "createPath"] + DELTA_LOG_READ[2:] + DRIVER_ANALYSIS,
        DELTA_LOG_READ[:2] + DELTA_LOG_READ[3:] + DRIVER_ANALYSIS,
        DELTA_LOG_READ[:4] + DELTA_LOG_READ[5:] + DRIVER_ANALYSIS,
        DELTA_LOG_READ[:-1] + DRIVER_ANALYSIS,
        list(reversed(DELTA_LOG_READ)) + DRIVER_ANALYSIS,
        DELTA_LOG_READ + POST_COMMIT,
        DELTA_LOG_READ + DRIVER_ANALYSIS[:-1] + ["example.NestedCommand.run"] + DRIVER_ANALYSIS,
        DELTA_LOG_READ
        + ["org.apache.spark.sql.execution.QueryExecution.commandExecuted"]
        + DRIVER_ANALYSIS,
        DELTA_LOG_READ
        + ["org.apache.spark.sql.execution.QueryExecution.eagerlyExecuteCommands"]
        + DRIVER_ANALYSIS,
        DELTA_LOG_READ
        + ["org.apache.spark.sql.delta.OptimisticTransaction.commit"]
        + DRIVER_ANALYSIS,
        DELTA_LOG_READ
        + ["org.apache.spark.sql.delta.files.TransactionalWrite.writeFiles"]
        + DRIVER_ANALYSIS,
        DELTA_LOG_READ + ["org.apache.spark.sql.DataFrameWriter.save"] + DRIVER_ANALYSIS,
        DELTA_LOG_READ
        + ["org.apache.spark.sql.execution.datasources.FileFormatWriter.write"]
        + DRIVER_ANALYSIS,
    ],
)
def test_abfs_metadata_without_prewrite_proof_is_not_an_initial_lookup(frames):
    assert not initial_catalog_lookup(_spark_failure(frames, ABFS_FAILURES[0][1]))


def test_nested_cause_is_not_evidence_of_initial_lookup():
    exc = _spark_failure([], "\n".join(PATH_READ + DRIVER_ANALYSIS))
    exc.java_exception.getCause.return_value = _spark_failure(
        PATH_READ + DRIVER_ANALYSIS
    ).java_exception
    assert not initial_catalog_lookup(exc)


TRIDENT_LOOKUP = [
    "com.microsoft.azure.trident.spark.sql.SparkCatalogHelper.getDatabaseMetadata",
    "com.microsoft.azure.trident.spark.sql.SparkCatalogHelper.resolveDefaultNamespace",
] + DRIVER_ANALYSIS
FABRIC_READ = [
    "com.microsoft.fabric.spark.catalog.onelake.UserContextOnelakePbiObjectsResolver.getArtifact",
    "com.microsoft.fabric.spark.catalog.OnelakeExternalCatalog.databaseExists",
]
RESOLVE_ARTIFACT = (
    "com.microsoft.fabric.spark.catalog.onelake.V1TableApiClientImpl.resolveArtifact"
)


@pytest.mark.parametrize(
    "outer, completion, socket, retry",
    [
        (
            TRIDENT_LOOKUP,
            FABRIC_READ + TRIDENT_LOOKUP,
            [RESOLVE_ARTIFACT] + FABRIC_READ + TRIDENT_LOOKUP,
            True,
        ),
        (TRIDENT_LOOKUP, FABRIC_READ + TRIDENT_LOOKUP, [RESOLVE_ARTIFACT] + TRIDENT_LOOKUP, False),
        (
            TRIDENT_LOOKUP,
            FABRIC_READ + POST_COMMIT,
            [RESOLVE_ARTIFACT] + FABRIC_READ + TRIDENT_LOOKUP,
            False,
        ),
        (
            TRIDENT_LOOKUP,
            FABRIC_READ + TRIDENT_LOOKUP,
            [RESOLVE_ARTIFACT] + FABRIC_READ + TRIDENT_LOOKUP[:-1] + ["example.NestedCommand.run"],
            False,
        ),
        (
            TRIDENT_LOOKUP[:2] + POST_COMMIT,
            FABRIC_READ + TRIDENT_LOOKUP,
            [RESOLVE_ARTIFACT] + FABRIC_READ + TRIDENT_LOOKUP,
            False,
        ),
    ],
)
def test_wrapped_metadata_timeout_retries_only_the_same_prewrite_lookup(
    session, outer, completion, socket, retry
):
    wrapper = _spark_failure(outer, "Failed to get database metadata: Read timed out")
    root = wrapper.java_exception
    root.getClass.return_value.getName.return_value = "java.lang.IllegalStateException"
    root.getMessage.return_value = "Failed to get database metadata"
    cause = _spark_failure(completion).java_exception
    cause.getClass.return_value.getName.return_value = "java.util.concurrent.CompletionException"
    timeout = _spark_failure(socket).java_exception
    timeout.getClass.return_value.getName.return_value = "java.net.SocketTimeoutException"
    root.getCause.return_value = cause
    cause.getCause.return_value = timeout
    session.verify.side_effect = UnverifiedDeltaWrite("unverified commit")

    if retry:
        _run(session, [wrapper, mock.Mock()])
        assert session.sql == [TAGGED, TAGGED]
        session.verify.assert_not_called()
    else:
        with pytest.raises(DbtRuntimeError, match="unverified commit.*not run again"):
            _run(session, [wrapper])
        assert session.sql == [TAGGED]


def test_ineligible_receipt_option_is_removed():
    spark = mock.Mock()
    spark._jsparkSession.sessionState.side_effect = RuntimeError("unavailable")
    with mock.patch("dbt.adapters.fabricspark.delta_receipt.logger") as logger:
        assert DeltaReceipt.prepare(spark, CTAS.format(option=RECEIPT_OPTION)) == (
            CTAS.format(option=""),
            None,
        )
    assert "unavailable" in logger.warning.call_args.args[0]


@pytest.mark.parametrize("parse_failure", [None, RuntimeError("unsupported transform")])
def test_unprepared_marked_replacement_is_not_replayed(parse_failure):
    manager, handle = _session_manager()
    spark = handle._spark_session
    spark.sql.side_effect = [_spark_failure(POST_COMMIT), AssertionError("write was replayed")]
    with (
        mock.patch.object(DeltaReceipt, "_parse", return_value=None, side_effect=parse_failure),
        mock.patch.object(handle, "wait_for_retry") as wait,
        pytest.raises(DbtRuntimeError, match="not tagged.*not run again"),
    ):
        manager.add_query(CTAS.format(option=RECEIPT_OPTION), auto_begin=False)
    spark.sql.assert_called_once_with(CTAS.format(option=""))
    wait.assert_not_called()


def test_catalog_revision_is_not_a_wildcard_for_user_properties():
    fields = {
        "xCatalogMetadataVersion": "202405",
        "xCatalogTableType": "MANAGED",
        "xStorageProvider": "delta",
        "eTag": "0xABC123",
        "lastModifiedTime": "2026-01-01T10:00:00Z",
    }

    def props(values):
        return SimpleNamespace(contains=values.__contains__, apply=values.__getitem__)

    bound = props(fields)
    assert _fabric_catalog_fields(bound, props({**fields, "custom.size": "128m"}), {}) == fields
    for changed in (
        {**fields, "eTag": "0xDEF456"},
        {k: v for k, v in fields.items() if k != "eTag"},
    ):
        with pytest.raises(UnverifiedDeltaWrite):
            _fabric_catalog_fields(bound, props(changed), {})
    with pytest.raises(UnverifiedDeltaWrite):
        _fabric_catalog_fields(bound, bound, {"eTag": "user-set"})


def _session_manager():
    handle = object.__new__(SessionConnection)
    handle._fail_fast_cancelled = threading.Event()
    handle._analysis_error = ArithmeticError
    handle._spark_session = mock.Mock()
    manager = _manager(None, policy=POLICY, connect_retries=8)
    conn = manager.get_thread_connection()
    conn.credentials.method = "session"
    conn.handle = SessionConnectionWrapper(handle)
    return manager, handle


def test_invocation_cleanup_retires_only_cancelled_open_session_connections():
    manager, handle = _session_manager()
    cancelled = manager.get_thread_connection()
    cancelled.state = ConnectionState.OPEN
    active_manager, active_handle = _session_manager()
    active = active_manager.get_thread_connection()
    active.credentials = cancelled.credentials
    active.state = ConnectionState.OPEN
    lazy = mock.Mock(credentials=cancelled.credentials, state=ConnectionState.INIT)
    manager.profile = SimpleNamespace(credentials=cancelled.credentials)
    manager._hc_pool = None
    manager._credentials_key = id(cancelled.credentials)
    manager.thread_connections = {0: cancelled, 1: active, 2: lazy}
    handle.mark_fail_fast_cancelled()

    manager.cleanup_all()

    assert cancelled.state == ConnectionState.CLOSED
    assert active.state == ConnectionState.OPEN and not active_handle.is_cancelled
    assert lazy.state == ConnectionState.INIT


def test_catalog_permit_wait_rechecks_session_cancellation():
    manager, handle = _session_manager()
    manager._backpressure = limiter = CatalogBackpressure(1, 1, 60)

    def cancel_while_waiting(timeout=None):
        assert timeout is not None and 0 < timeout <= 0.1
        if wait.call_count > 1:
            pytest.fail("waited again after cancellation")
        handle.mark_fail_fast_cancelled()

    with limiter.permit():
        with (
            mock.patch.object(
                limiter._condition, "wait", side_effect=cancel_while_waiting
            ) as wait,
            pytest.raises(SessionCancelled),
        ):
            manager.add_query("select 1", auto_begin=False)
    handle._spark_session.sql.assert_not_called()


@pytest.fixture
def session(monkeypatch):
    manager, handle = _session_manager()
    spark = handle._spark_session
    receipt = DeltaReceipt(TAGGED, "`target`", [], "first")
    monkeypatch.setattr(DeltaReceipt, "prepare", lambda spark, sql: (receipt.sql, receipt))
    tokens = iter(["second", "third"])
    monkeypatch.setattr("dbt.adapters.fabricspark.delta_receipt._token", lambda: next(tokens))
    verify = mock.Mock()
    monkeypatch.setattr(DeltaReceipt, "verify", lambda self, spark: verify(self.token))
    return SimpleNamespace(manager=manager, handle=handle, spark=spark, verify=verify)


def _run(session, failures):
    session.spark.sql.side_effect = failures
    with mock.patch.object(session.handle, "wait_for_retry") as wait:
        try:
            session.manager.add_query(CTAS.format(option=RECEIPT_OPTION), auto_begin=False)
        finally:
            session.wait = wait
            session.sql = [call.args[0] for call in session.spark.sql.call_args_list]


INCIDENT = [
    _spark_failure(PATH_READ + DRIVER_ANALYSIS),
    _spark_failure(
        ARTIFACT_READ + ["example.Analysis.resolve"] * 450 + DRIVER_ANALYSIS,
        "java.util.concurrent.CompletionException: catalog request timed out",
    ),
    _spark_failure(POST_COMMIT),
]


def test_incident_with_converged_catalog_is_not_run_again(session):
    session.verify.return_value = 7
    _run(session, INCIDENT + [AssertionError("not run again")])
    assert session.sql == [TAGGED] * 3
    assert session.wait.call_args_list == [mock.call(30.0), mock.call(60.0)]
    session.verify.assert_called_once_with("first")


def test_incident_with_stale_catalog_runs_one_fresh_replacement(session):
    session.verify.side_effect = [StaleCatalog("catalog is stale")]
    _run(session, INCIDENT + [mock.Mock()])
    assert session.sql == [TAGGED] * 3 + [TAGGED.replace("first", "second")]


@pytest.mark.parametrize(
    "outcome, error",
    [
        (None, "rebuild timed out"),
        (StaleCatalog("still stale"), "still stale.*not run again"),
        (UnverifiedDeltaWrite("newer commit"), "newer commit.*not run again"),
    ],
)
def test_failed_fresh_replacement_is_not_retried(session, outcome, error):
    session.verify.side_effect = [StaleCatalog("catalog is stale"), outcome]
    rebuild = _spark_failure(POST_COMMIT, "rebuild timed out")
    with pytest.raises(Exception, match=error):
        _run(session, [_spark_failure(POST_COMMIT), rebuild, AssertionError("no third run")])
    assert session.sql == [TAGGED, TAGGED.replace("first", "second")]
    assert [call.args[0] for call in session.verify.call_args_list] == ["first", "second"]


def test_verified_fresh_replacement_succeeds(session):
    session.verify.side_effect = [StaleCatalog("catalog is stale"), 9]
    _run(session, [_spark_failure(POST_COMMIT), _spark_failure(POST_COMMIT)])
    assert session.sql == [TAGGED, TAGGED.replace("first", "second")]


def test_uncommitted_write_uses_the_configured_retry(session):
    session.verify.return_value = None
    _run(session, [_spark_failure(POST_COMMIT), mock.Mock()])
    assert session.sql == [TAGGED] * 2
    session.wait.assert_called_once_with(30.0)


def test_unattributable_write_is_not_run_again(session):
    session.verify.side_effect = UnverifiedDeltaWrite("newer commit")
    with pytest.raises(DbtRuntimeError, match="newer commit.*not run again"):
        _run(session, [_spark_failure(POST_COMMIT)])
    assert session.sql == [TAGGED]


def test_unreadable_history_fails_after_bounded_jittered_probes(session):
    from py4j.protocol import Py4JError

    session.verify.side_effect = Py4JError("history timed out")
    with pytest.raises(DbtRuntimeError, match="unreadable: history timed out.*not run again"):
        _run(session, [_spark_failure(POST_COMMIT)])
    assert session.sql == [TAGGED]
    assert session.verify.call_count == 3
    first, second = (call.args[0] for call in session.wait.call_args_list)
    assert 15 <= first <= 30 and 30 <= second <= 60


def test_cancellation_during_probe_backoff_does_not_rerun(session):
    session.verify.side_effect = OSError("history timed out")
    session.spark.sql.side_effect = [_spark_failure(POST_COMMIT)]
    session.handle._fail_fast_cancelled.wait = mock.Mock(
        side_effect=lambda _: session.handle._fail_fast_cancelled.set() or True
    )
    with pytest.raises(SessionCancelled):
        session.manager.add_query(CTAS.format(option=RECEIPT_OPTION), auto_begin=False)
    session.spark.sql.assert_called_once_with(TAGGED)
    session.verify.assert_called_once_with("first")


def test_session_cancellation_interrupts_statement_backoff(session):
    session.spark.sql.side_effect = _spark_failure(POST_COMMIT, "statement timed out")
    session.handle._fail_fast_cancelled.wait = mock.Mock(
        side_effect=lambda _: session.handle.mark_fail_fast_cancelled() or True
    )
    with pytest.raises(SessionCancelled):
        session.manager.add_query("select 1", auto_begin=False)

    session.handle._fail_fast_cancelled.wait.assert_called_once()
    session.spark.sql.assert_called_once_with("select 1")


def test_statement_retry_opt_out_skips_tagged_replacement_recovery(session):
    session.manager.get_thread_connection().credentials.session_statement_retries = False
    failure = _spark_failure(POST_COMMIT, "post-commit timed out")
    with pytest.raises(DbtRuntimeError, match="post-commit timed out") as raised:
        _run(session, [failure, AssertionError("replacement was replayed")])
    assert raised.value.__context__ is failure
    assert session.sql == [TAGGED]
    session.verify.assert_not_called()
    session.wait.assert_not_called()


def test_ineligible_error_is_raised_without_probing(session):
    with pytest.raises(Exception, match="syntax"):
        _run(session, [_spark_failure(POST_COMMIT, "syntax error")])
    session.verify.assert_not_called()


def test_unmarked_session_replace_keeps_configured_retry(session, monkeypatch):
    monkeypatch.undo()
    session.spark.sql.side_effect = [_spark_failure(POST_COMMIT), mock.Mock()]
    with mock.patch.object(session.handle, "wait_for_retry") as sleep:
        session.manager.add_query(CTAS.format(option=""), auto_begin=False)
    assert session.spark.sql.call_count == 2
    sleep.assert_called_once_with(30.0)
    session.spark._jsparkSession.sessionState.assert_not_called()


PRE_WRITE = MessageRetryPolicy(("timed out",), 2, 30, 60, 8, 3600)
FUTURE_TIMEOUT = "java.util.concurrent.TimeoutException: Future timed out after [60 seconds]"


def _dbt(sql, node="model.p.a"):
    return f'/* {{"app": "dbt", "target_name": "fabric-fabric", "node_id": "{node}"}} */\n{sql}'


ENSURE = _dbt("create database if not exists insights_raw.dbo")


def test_statement_retry_opt_out_still_signals_catalog_backpressure(session):
    session.manager.get_thread_connection().credentials.session_statement_retries = False
    session.manager._job_retry_policy = PRE_WRITE
    limiter = session.manager._backpressure = CatalogBackpressure(64, 16, 120)
    failure = _spark_failure(FUTURE_WAIT + DRIVER_ANALYSIS, FUTURE_TIMEOUT)
    session.spark.sql.side_effect = failure

    with (
        mock.patch.object(session.handle, "wait_for_retry") as sleep,
        pytest.raises(DbtRuntimeError, match="Future timed out") as caught,
    ):
        session.manager.add_query(ENSURE, auto_begin=False)

    assert caught.value.__context__ is failure
    session.spark.sql.assert_called_once()
    sleep.assert_not_called()
    assert limiter.limit == 32


def test_prewrite_catalog_failures_retry_without_history_checks(session):
    session.manager._job_retry_policy = PRE_WRITE
    session.manager._backpressure = CatalogBackpressure(64, 16, 120)
    pool = _spark_failure(ARTIFACT_READ + DRIVER_ANALYSIS, "pool lease timed out")
    future = _spark_failure(FUTURE_WAIT + DRIVER_ANALYSIS, FUTURE_TIMEOUT)

    _run(session, [pool, future, future, future, mock.Mock()])

    assert session.sql == [TAGGED] * 5
    session.verify.assert_not_called()
    delays = [call.args[0] for call in session.wait.call_args_list]
    assert 15 <= delays[0] <= 30 and all(30 <= delay <= 60 for delay in delays[1:])
    assert session.manager._backpressure.limit == 16


@pytest.mark.parametrize("method, message", ABFS_FAILURES)
@pytest.mark.parametrize("tagged", [False, True])
def test_abfs_metadata_uses_analysis_budget_and_backpressure(session, method, message, tagged):
    session.manager._job_retry_policy = replace(PRE_WRITE, patterns=())
    session.manager.get_thread_connection().credentials.connect_retries = 1
    session.manager._backpressure = CatalogBackpressure(64, 16, 120)
    frames = [DELTA_LOG_READ[0], ABFS_CLIENT + method] + DELTA_LOG_READ[2:] + DRIVER_ANALYSIS
    failure = _spark_failure(frames, message)
    session.spark.sql.side_effect = [failure] * 7 + [mock.Mock()]
    sql = (
        CTAS.format(option=RECEIPT_OPTION)
        if tagged
        else "select * from source where false limit 0"
    )

    with mock.patch.object(session.handle, "wait_for_retry") as sleep:
        session.manager.add_query(sql, auto_begin=False)

    assert session.spark.sql.call_args_list == [mock.call(TAGGED if tagged else sql)] * 8
    session.verify.assert_not_called()
    assert session.manager._backpressure.limit == 16
    delays = [call.args[0] for call in sleep.call_args_list]
    assert 15 <= delays[0] <= 30 and all(30 <= delay <= 60 for delay in delays[1:])


@pytest.mark.parametrize("enabled, attempts", [(True, 8), (False, 2)])
def test_abfs_metadata_attempt_cap_and_analysis_opt_out(session, enabled, attempts):
    session.manager._job_retry_policy = replace(
        PRE_WRITE, patterns=(), pre_write_max_attempts=8 if enabled else 0
    )
    session.manager.get_thread_connection().credentials.connect_retries = 1
    failure = _spark_failure(DELTA_LOG_READ + DRIVER_ANALYSIS, ABFS_FAILURES[0][1])
    session.spark.sql.side_effect = failure

    with (
        mock.patch.object(session.handle, "wait_for_retry"),
        pytest.raises(Exception, match="OperationTimedOut"),
    ):
        session.manager.add_query("select * from source where false limit 0", auto_begin=False)

    assert session.spark.sql.call_count == attempts
    session.verify.assert_not_called()


@pytest.mark.parametrize(
    "execution",
    [
        ["org.apache.spark.sql.delta.OptimisticTransaction.commit"] + DRIVER_ANALYSIS,
        ["org.apache.spark.sql.execution.QueryExecution.commandExecuted"] + DRIVER_ANALYSIS,
        POST_COMMIT,
        DRIVER_ANALYSIS[:-1] + ["example.NestedCommand.run"] + DRIVER_ANALYSIS,
    ],
)
def test_abfs_after_execution_keeps_receipt_checks(session, execution):
    session.manager._job_retry_policy = PRE_WRITE
    session.manager._backpressure = CatalogBackpressure(64, 16, 120)
    session.verify.side_effect = UnverifiedDeltaWrite("unverified commit")
    failure = _spark_failure(DELTA_LOG_READ + execution, ABFS_FAILURES[0][1])

    with pytest.raises(DbtRuntimeError, match="unverified commit.*not run again"):
        _run(session, [failure])

    assert session.sql == [TAGGED]
    session.verify.assert_called_once_with("first")
    assert session.manager._backpressure.limit == 64


@pytest.mark.parametrize("window, submissions", [(3600, 8), (100, 3)])
def test_prewrite_retries_stop_at_the_attempt_cap_or_window(session, window, submissions):
    session.manager._job_retry_policy = replace(PRE_WRITE, pre_write_window_seconds=window)
    future = _spark_failure(FUTURE_WAIT + DRIVER_ANALYSIS, FUTURE_TIMEOUT)
    now = [0.0]
    session.spark.sql.side_effect = [future] * 9
    with (
        mock.patch("dbt.adapters.fabricspark.message_retry.random.uniform", lambda _, cap: cap),
        mock.patch("dbt.adapters.fabricspark.connections.time.monotonic", lambda: now[0]),
        mock.patch.object(
            session.handle,
            "wait_for_retry",
            side_effect=lambda delay: now.__setitem__(0, now[0] + delay),
        ),
        pytest.raises(Exception, match="Future timed out"),
    ):
        session.manager.add_query(CTAS.format(option=RECEIPT_OPTION), auto_begin=False)

    assert session.spark.sql.call_count == submissions
    session.verify.assert_not_called()


@pytest.mark.parametrize("oversleep, admission_wait", [(100, 0), (0, 100)])
def test_prewrite_retry_never_starts_after_the_window(session, oversleep, admission_wait):
    session.manager._job_retry_policy = replace(PRE_WRITE, pre_write_window_seconds=100)
    now = [0.0]
    admissions = []

    class SlowAdmission:
        @contextmanager
        def permit(self, check_cancelled=None):
            if admissions:
                now[0] += admission_wait
            admissions.append("in")
            try:
                yield
            finally:
                admissions.append("out")

        def signal(self):
            pass

    session.manager._backpressure = SlowAdmission()
    session.spark.sql.side_effect = [
        _spark_failure(FUTURE_WAIT + DRIVER_ANALYSIS, FUTURE_TIMEOUT),
        mock.Mock(),
    ]
    with (
        mock.patch("dbt.adapters.fabricspark.message_retry.random.uniform", lambda _, cap: cap),
        mock.patch("dbt.adapters.fabricspark.connections.time.monotonic", lambda: now[0]),
        mock.patch.object(
            session.handle,
            "wait_for_retry",
            side_effect=lambda delay: now.__setitem__(0, now[0] + delay + oversleep),
        ),
        pytest.raises(Exception, match="Future timed out"),
    ):
        session.manager.add_query(CTAS.format(option=RECEIPT_OPTION), auto_begin=False)

    assert session.spark.sql.call_count == 1
    assert admissions == ["in", "out", "in", "out"]


def test_only_completed_statements_count_as_backpressure_progress(session):
    session.manager._job_retry_policy = replace(PRE_WRITE, pre_write_window_seconds=100)
    now = [0.0]
    limiter = session.manager._backpressure = CatalogBackpressure(2, 1, 0, clock=lambda: now[0])
    session.spark.sql.side_effect = [_spark_failure(FUTURE_WAIT + DRIVER_ANALYSIS, FUTURE_TIMEOUT)]
    with (
        mock.patch("dbt.adapters.fabricspark.message_retry.random.uniform", lambda _, cap: cap),
        mock.patch("dbt.adapters.fabricspark.connections.time.monotonic", lambda: now[0]),
        mock.patch.object(
            session.handle,
            "wait_for_retry",
            side_effect=lambda delay: now.__setitem__(0, now[0] + delay + 100),
        ),
        pytest.raises(Exception, match="Future timed out"),
    ):
        session.manager.add_query(CTAS.format(option=RECEIPT_OPTION), auto_begin=False)
    assert limiter.limit == 1

    session.spark.sql.side_effect = None
    session.manager.add_query("select 1", auto_begin=False)
    assert limiter.limit == 2


@pytest.mark.parametrize("probe_seconds, replaced", [(0, True), (200, False)])
def test_fresh_replacement_is_admitted_and_never_starts_after_the_window(
    session, probe_seconds, replaced
):
    session.manager._job_retry_policy = replace(PRE_WRITE, pre_write_window_seconds=100)
    now = [0.0]
    admissions = []

    class Admission:
        @contextmanager
        def permit(self, check_cancelled=None):
            admissions.append("in")
            try:
                yield
            finally:
                admissions.append("out")

        def signal(self):
            pass

        def succeeded(self):
            admissions.append("ok")

    def stale(token):
        now[0] += probe_seconds
        raise StaleCatalog("catalog is stale")

    session.manager._backpressure = Admission()
    session.verify.side_effect = stale
    future = _spark_failure(FUTURE_WAIT + DRIVER_ANALYSIS, FUTURE_TIMEOUT)
    session.spark.sql.side_effect = [future, _spark_failure(POST_COMMIT), mock.Mock()]
    with (
        mock.patch("dbt.adapters.fabricspark.message_retry.random.uniform", lambda _, cap: cap),
        mock.patch("dbt.adapters.fabricspark.connections.time.monotonic", lambda: now[0]),
        mock.patch.object(session.handle, "wait_for_retry"),
        nullcontext() if replaced else pytest.raises(DbtRuntimeError, match="window ended"),
    ):
        session.manager.add_query(CTAS.format(option=RECEIPT_OPTION), auto_begin=False)

    sql = [call.args[0] for call in session.spark.sql.call_args_list]
    assert sql == [TAGGED] * 2 + [TAGGED.replace("first", "second")] * replaced
    assert admissions == ["in", "out"] * 2 + (["in", "ok", "out"] if replaced else ["in", "out"])


def test_later_unproven_failure_keeps_receipt_checks_and_the_shared_count(session):
    session.manager._job_retry_policy = PRE_WRITE
    session.verify.return_value = None
    future = _spark_failure(FUTURE_WAIT + DRIVER_ANALYSIS, FUTURE_TIMEOUT)

    with pytest.raises(Exception, match="timed out"):
        _run(session, [future, future, future, _spark_failure(POST_COMMIT), mock.Mock()])

    assert session.sql == [TAGGED] * 4
    session.verify.assert_called_once_with("first")


def test_idempotent_namespace_statement_uses_the_prewrite_budget():
    cursor = mock.Mock()
    cursor.execute.side_effect = [RuntimeError(FUTURE_TIMEOUT)] * 4 + [None]
    manager = _manager(cursor, policy=PRE_WRITE)

    with mock.patch("dbt.adapters.fabricspark.connections.time.sleep"):
        manager.add_query(ENSURE, auto_begin=False)

    assert cursor.execute.call_count == 5


def test_namespace_statement_runs_once_per_invocation():
    release = threading.Event()
    cursor = mock.Mock()
    cursor.execute.side_effect = lambda *_: release.wait(5)
    manager = _manager(cursor)
    manager._namespace_cache = NamespaceCache()
    threads = [
        threading.Thread(
            target=manager.add_query,
            args=(_dbt("create database if not exists insights_raw.dbo", f"model.p.m{i}"),),
            kwargs={"auto_begin": False},
        )
        for i in range(8)
    ]
    for thread in threads:
        thread.start()
    release.set()
    for thread in threads:
        thread.join(5)

    manager.add_query(
        "create database if not exists `insights_raw`.`dbo`; /* dbt */", auto_begin=False
    )
    assert cursor.execute.call_count == 1


@pytest.mark.parametrize(
    "sql, key",
    [
        (ENSURE, ("insights_raw", "dbo")),
        ("create schema if not exists `ws`.lh.`a  b`", ("ws", "lh", "a  b")),
        ("create schema if not exists `a b`", ("a b",)),
        (ENSURE + "; drop table t", None),
        (ENSURE + " -- trailing", None),
        ("create schema if not exists a location 'x'", None),
    ],
)
def test_only_a_complete_namespace_statement_has_a_namespace_identity(sql, key):
    assert namespace_key(sql) == key


@pytest.mark.parametrize(
    "steps",
    [
        [
            (ENSURE, None),
            ("select * from `insights_raw`.`dbo`.`t`", "[SCHEMA_NOT_FOUND] `dbo` cannot be found"),
        ],
        [(ENSURE, None), (_dbt("drop database if exists insights_raw.dbo cascade"), None)],
        [(ENSURE, None), (_dbt("-- reset\ndrop database if exists insights_raw.dbo"), None)],
        [(ENSURE, None), (_dbt("use insights_raw"), None)],
        [(ENSURE, None), (_dbt("-- switch\nuse insights_raw"), None)],
        [(ENSURE, "syntax error")],
    ],
)
def test_namespace_cache_never_hides_a_missing_namespace(steps):
    cursor = mock.Mock()
    manager = _manager(cursor, policy=MessageRetryPolicy.disabled())
    manager._namespace_cache = NamespaceCache()
    for sql, error in steps:
        cursor.execute.side_effect = RuntimeError(error) if error else None
        if error:
            with pytest.raises(DbtRuntimeError, match=r"(?i)schema_not_found|syntax"):
                manager.add_query(sql, auto_begin=False)
        else:
            manager.add_query(sql, auto_begin=False)
    cursor.execute.side_effect = None
    cursor.execute.reset_mock()

    manager.add_query(ENSURE, auto_begin=False)

    cursor.execute.assert_called_once()


def test_invalidation_makes_waiting_and_later_callers_ensure_again():
    cache = NamespaceCache()
    results = {}

    def ensure(caller):
        with cache.ensure(ENSURE) as known:
            results[caller] = known

    stale = cache.ensure(ENSURE)
    assert stale.__enter__() is False
    flight = cache._flights[("insights_raw", "dbo")]
    joined, wait = threading.Event(), flight.done.wait
    flight.done.wait = lambda: joined.set() or wait()
    waiting = threading.Thread(target=ensure, args=("waiting",), daemon=True)
    waiting.start()
    assert joined.wait(5)
    cache.observe(_dbt("drop database if exists insights_raw.dbo cascade"), None)
    later = threading.Thread(target=ensure, args=("later",), daemon=True)
    later.start()
    later.join(5)
    stale.__exit__(None, None, None)
    waiting.join(5)

    assert results == {"waiting": False, "later": False}


def test_namespace_waiter_preserves_leader_cancellation():
    cache = NamespaceCache()
    joined = threading.Event()
    errors = []

    def ensure():
        try:
            with cache.ensure(ENSURE):
                errors.append(None)
        except Exception as exc:
            errors.append(exc)

    with pytest.raises(SessionCancelled, match="leader cancelled"):
        with cache.ensure(ENSURE):
            flight = cache._flights[("insights_raw", "dbo")]
            wait = flight.done.wait
            flight.done.wait = lambda: joined.set() or wait()
            waiter = threading.Thread(target=ensure, daemon=True)
            waiter.start()
            assert joined.wait(5)
            raise SessionCancelled("leader cancelled")

    waiter.join(5)
    assert not waiter.is_alive()
    assert len(errors) == 1
    assert isinstance(errors[0], SessionCancelled)
    assert errors[0].msg == "leader cancelled"


@pytest.mark.parametrize("leader_finished", [False, True])
def test_namespace_waiter_rechecks_own_session_cancellation(leader_finished):
    manager, handle = _session_manager()
    cache = manager._namespace_cache = NamespaceCache()

    with cache.ensure(ENSURE):
        flight = cache._flights[("insights_raw", "dbo")]

        def cancel_while_waiting(timeout=None):
            assert timeout is not None and 0 < timeout <= 0.1
            if wait.call_count > 1:
                pytest.fail("waited again after cancellation")
            handle.mark_fail_fast_cancelled()
            return leader_finished

        with (
            mock.patch.object(flight.done, "wait", side_effect=cancel_while_waiting) as wait,
            pytest.raises(SessionCancelled),
        ):
            manager.add_query(ENSURE, auto_begin=False)
        handle._spark_session.sql.assert_not_called()

    with cache.ensure(ENSURE) as cached:
        assert cached
    with pytest.raises(SessionCancelled):
        manager.add_query(ENSURE, auto_begin=False)


def test_skipped_namespace_statement_returns_no_rows():
    cursor = mock.Mock()
    manager = _manager(cursor, policy=MessageRetryPolicy.disabled())
    manager._namespace_cache = NamespaceCache()
    manager.add_query(ENSURE, auto_begin=False)
    cursor.description = [("id", "int", None, None, None, None, True)]
    cursor.fetchall.return_value = [(1,)]

    _, result = manager.add_query(ENSURE, auto_begin=False)

    cursor.execute.assert_called_once()
    assert len(manager.get_result_from_cursor(result, None).rows) == 0


def test_bound_namespace_statement_is_never_cached():
    cursor = mock.Mock()
    manager = _manager(cursor, policy=MessageRetryPolicy.disabled())
    manager._namespace_cache = NamespaceCache()
    sql = "create schema if not exists `tenant_%d`"

    manager.add_query(sql, auto_begin=False, bindings=[1])
    manager.add_query(sql, auto_begin=False, bindings=[2])

    assert [call.args for call in cursor.execute.call_args_list] == [(sql, [1]), (sql, [2])]


def test_retry_all_fallback_keeps_the_generic_budget_for_namespace_statements():
    cursor = mock.Mock()
    cursor.execute.side_effect = RuntimeError("insufficient privileges")
    manager = _manager(cursor, policy=PRE_WRITE, retry_all=True)
    manager._backpressure = CatalogBackpressure(64, 16, 120)

    with (
        mock.patch("dbt.adapters.fabricspark.connections.time.sleep"),
        pytest.raises(DbtRuntimeError, match="insufficient privileges"),
    ):
        manager.add_query(ENSURE, auto_begin=False)

    assert cursor.execute.call_count == 2
    assert manager._backpressure.limit == 64


def test_retry_all_fallback_keeps_the_prewrite_receipt_bypass(session):
    session.manager.get_thread_connection().credentials.retry_all = True
    session.manager._job_retry_policy = PRE_WRITE
    session.manager._backpressure = CatalogBackpressure(64, 16, 120)
    session.verify.side_effect = UnverifiedDeltaWrite("userMetadata replaces the receipt")

    _run(session, [_spark_failure(ARTIFACT_READ + DRIVER_ANALYSIS, "lookup refused"), mock.Mock()])

    assert session.sql == [TAGGED] * 2
    session.verify.assert_not_called()
    assert session.manager._backpressure.limit == 64


def test_backpressure_restores_only_after_successful_progress():
    now = [0.0]
    limiter = CatalogBackpressure(64, 16, 120, clock=lambda: now[0])
    limiter.signal()
    assert limiter.limit == 32
    limiter.signal()
    limiter.signal()
    assert limiter.limit == 16
    for _ in range(16):
        with pytest.raises(RuntimeError), limiter.permit():
            raise RuntimeError("statement failed")
    stuck = [limiter.permit() for _ in range(16)]
    for permit in stuck:
        permit.__enter__()
    now[0] = 10_000
    assert limiter.limit == 16
    for permit in stuck:
        limiter.succeeded()
        permit.__exit__(None, None, None)
    assert limiter.limit == 32
    for _ in range(32):
        with limiter.permit():
            limiter.succeeded()
    assert limiter.limit == 32
    now[0] += 120
    assert limiter.limit == 64


def test_backpressure_blocks_beyond_the_limit_and_releases_failed_statements():
    limiter = CatalogBackpressure(2, 1, 3600)
    limiter.signal()
    with pytest.raises(RuntimeError), limiter.permit():
        raise RuntimeError("statement failed")
    held, release, acquired = threading.Event(), threading.Event(), threading.Event()

    def hold():
        with limiter.permit():
            held.set()
            release.wait(5)

    def wait_for_permit():
        with limiter.permit():
            acquired.set()

    holder = threading.Thread(target=hold)
    holder.start()
    assert held.wait(5)
    waiter = threading.Thread(target=wait_for_permit)
    waiter.start()
    assert not acquired.wait(0.2)
    release.set()
    assert acquired.wait(5)
    holder.join(5)
    waiter.join(5)
