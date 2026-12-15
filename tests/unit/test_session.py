import datetime as dt
import threading
import time
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, PropertyMock, call, patch

import pytest
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.contracts.connection import Connection, ConnectionState
from dbt.adapters.fabricspark.connections import FabricSparkConnectionManager
from dbt.adapters.fabricspark.credentials import FabricSparkCredentials
from dbt.adapters.fabricspark.relation import FabricSparkRelation
from dbt.adapters.fabricspark.session import (
    SessionConnection,
    SessionConnectionWrapper,
    SessionCursor,
    _dbt_job_description,
    _load_pyspark,
    _StreamStopWorker,
)
from dbt.adapters.fabricspark.session_retry import SessionCancelled
from dbt.adapters.fabricspark.telemetry import adapter_span, capture_adapter_spans


class FakeAnalysisException(Exception):
    pass


def _make_session_connection(spark_session: Any) -> SessionConnection:
    connection = object.__new__(SessionConnection)
    connection._spark_session = spark_session
    connection._analysis_error = FakeAnalysisException
    connection._fail_fast_cancelled = threading.Event()
    return connection


def test_openivm_probe_on_one_session_does_not_block_another():
    from concurrent.futures import ThreadPoolExecutor

    slow = _make_session_connection(MagicMock())
    fast = _make_session_connection(MagicMock())
    started = threading.Event()
    release = threading.Event()

    def discover():
        started.set()
        assert release.wait(5)
        return frozenset({"guarded"})

    with ThreadPoolExecutor(max_workers=2) as pool:
        pending = pool.submit(slow.supports_openivm_capability, "guarded", discover)
        try:
            assert started.wait(5)
            independent = pool.submit(
                fast.supports_openivm_capability, "guarded", lambda: frozenset({"guarded"})
            )
            assert independent.result(timeout=3)
        finally:
            release.set()
        assert pending.result(timeout=5)


def _make_session_cursor(spark_session: Any) -> SessionCursor:
    return _make_session_connection(spark_session).cursor()


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            '/* {\n  "app": "dbt",\n  "node_id": "model.example.orders"\n} */\nselect 1',
            "model.example.orders",
        ),
        (
            '/* {"app": "dbt", "node_id": 42, "connection_name": "master"} */ select 1',
            "master",
        ),
        ('/* {"app": "dbt", "node_id": invalid} */ select 1', "dbt query"),
        ('/* {"app": "other", "node_id": "model.example.orders"} */ select 1', "dbt query"),
        ("select 1", "dbt query"),
    ],
)
def test_dbt_job_description(sql: str, expected: str) -> None:
    assert _dbt_job_description(sql) == expected


def test_session_spans_link_sql_collect_and_failure_to_captured_model():
    spark = MagicMock()
    data_frame = spark.sql.return_value
    data_frame.collect.side_effect = [(("first",),), FakeAnalysisException("query failed")]
    records = []
    cursor = _make_session_cursor(spark)
    context = {
        "campaign_id": "campaign",
        "request_id": "request",
        "correlation_id": "correlation",
        "dbt_node_id": "model.package.orders.v2",
        "parent_span_id": "runner",
        "clock_domain_id": "python:runner",
    }
    with capture_adapter_spans(records.append, context), adapter_span("adapter.query_hash"):
        cursor.execute("SHOW TBLPROPERTIES orders")
        assert cursor.fetchall() == (("first",),)
        cursor.execute("SHOW TBLPROPERTIES orders")
        with pytest.raises(FakeAnalysisException):
            cursor.fetchall()

    (
        first_sql,
        first_dispatch,
        first_collect,
        first_fetch,
        second_sql,
        second_dispatch,
        second_collect,
        second_fetch,
        hash_lookup,
    ) = records
    assert first_sql["operation"] == "adapter.sql"
    assert first_collect["operation"] == "adapter.collect"
    assert first_sql["spark_job_group_id"] == first_collect["spark_job_group_id"]
    assert second_sql["spark_job_group_id"] != first_sql["spark_job_group_id"]
    assert second_collect["status"] == "failed"
    assert (
        first_dispatch["operation"] == second_dispatch["operation"] == "adapter.session_dispatch"
    )
    assert (
        first_fetch["operation"] == second_fetch["operation"] == "adapter.session_fetch_dispatch"
    )
    for child, parent in (
        (first_sql, first_dispatch),
        (second_sql, second_dispatch),
        (first_collect, first_fetch),
        (second_collect, second_fetch),
        (first_dispatch, hash_lookup),
    ):
        assert child["parent_span_id"] == parent["span_id"]
        assert 0 <= child["duration_ns"] <= parent["duration_ns"]
    assert second_fetch["status"] == "failed"
    assert hash_lookup["parent_span_id"] == context["parent_span_id"]
    assert all(record["dbt_node_id"] == context["dbt_node_id"] for record in records)
    assert all(record["clock_domain_id"] == context["clock_domain_id"] for record in records)


def test_openivm_capability_is_reused_only_for_the_same_spark_session():
    spark = MagicMock()
    lookup = MagicMock(
        side_effect=[FakeAnalysisException("probe failed"), frozenset({"guarded"}), frozenset()]
    )
    connection = _make_session_connection(spark)
    with pytest.raises(FakeAnalysisException, match="probe failed"):
        connection.supports_openivm_capability("guarded", lookup)
    assert connection.supports_openivm_capability("guarded", lookup)
    assert _make_session_connection(spark).supports_openivm_capability("guarded", lookup)
    assert not connection.supports_openivm_capability("table_id", lookup)
    assert not _make_session_connection(MagicMock()).supports_openivm_capability("guarded", lookup)
    assert lookup.call_count == 3
    connection.mark_fail_fast_cancelled()
    with pytest.raises(DbtRuntimeError, match="cancelled"):
        connection.supports_openivm_capability("guarded", lookup)


def test_credentials_session_mode() -> None:
    with patch("dbt.adapters.fabricspark.credentials.import_module", return_value=object()):
        credentials = FabricSparkCredentials(
            method="session",
            spark_config={
                "name": "dbt-session",
                "conf": {"spark.master": "local[2]", "spark.sql.ansi.enabled": True},
            },
        )

    assert credentials.is_session_method is True
    assert credentials.is_local_mode is True
    assert credentials.workspaceid is None
    assert credentials.lakehouseid is None
    assert credentials.schema == "default"
    assert credentials.database == "default"
    assert credentials.unique_field == "session:dbt-session"
    assert credentials.spark_config["conf"] == {
        "spark.master": "local[2]",
        "spark.sql.ansi.enabled": "false",
    }


@pytest.mark.parametrize(
    ("schema", "schemas_enabled"),
    [
        ("silver", True),
        ("SilverLakehouse", False),
    ],
)
def test_session_credentials_infer_schema_mode(schema: str, schemas_enabled: bool) -> None:
    with patch("dbt.adapters.fabricspark.credentials.import_module", return_value=object()):
        credentials = FabricSparkCredentials(
            method="session",
            workspace_name="AnalyticsWorkspace",
            lakehouse="SilverLakehouse",
            schema=schema,
            spark_config={"name": "dbt-session"},
        )

    assert credentials.lakehouse_schemas_enabled is schemas_enabled


def test_session_pyspark_imports_supported_api() -> None:
    spark_session_type, analysis_error = _load_pyspark()

    assert spark_session_type.__name__ == "SparkSession"
    assert issubclass(analysis_error, Exception)


def test_credentials_session_mode_requires_pyspark() -> None:
    with (
        patch(
            "dbt.adapters.fabricspark.credentials.import_module",
            side_effect=ImportError("No module named 'pyspark'"),
        ),
        pytest.raises(DbtRuntimeError, match=r"dbt-fabricspark\[spark\]"),
    ):
        FabricSparkCredentials(
            method="session",
            spark_config={"name": "dbt-session"},
        )


def test_credentials_session_mode_requires_mapping_conf() -> None:
    with pytest.raises(ValueError, match="spark_config.conf must be a mapping"):
        FabricSparkCredentials(
            method="session",
            spark_config={"name": "dbt-session", "conf": ["not", "a", "mapping"]},
        )


def test_credentials_session_mode_requires_spark_config_name() -> None:
    with pytest.raises(ValueError, match="Missing required key: name"):
        FabricSparkCredentials(method="session", spark_config={"conf": {}})


def _builder() -> MagicMock:
    builder = MagicMock()
    builder.config.return_value = builder
    builder.appName.return_value = builder
    builder.enableHiveSupport.return_value = builder
    return builder


def test_session_connection_builds_hive_session_from_spark_config() -> None:
    builder = _builder()
    spark_session = MagicMock()
    builder.getOrCreate.return_value = spark_session
    spark_session_type = SimpleNamespace(builder=builder)

    with patch(
        "dbt.adapters.fabricspark.session._load_pyspark",
        return_value=(spark_session_type, FakeAnalysisException),
    ):
        connection = SessionConnection(
            spark_config={
                "name": "dbt-session",
                "conf": {
                    "spark.master": "local[2]",
                    "spark.sql.ansi.enabled": "false",
                },
            }
        )

    assert builder.config.call_args_list == [
        call("spark.master", "local[2]"),
        call("spark.sql.ansi.enabled", "false"),
    ]
    builder.appName.assert_called_once_with("dbt-session")
    builder.enableHiveSupport.assert_called_once_with()
    builder.getOrCreate.assert_called_once_with()
    assert connection.cursor()._spark_session is spark_session
    connection.close()
    spark_session.stop.assert_not_called()


def test_session_cancel_latches_before_cancelling_spark_work() -> None:
    spark_context = MagicMock()
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    spark_session.streams.active = ()
    connection = _make_session_connection(spark_session)
    wrapper = SessionConnectionWrapper(connection).cursor()
    wrapper._cursor._job_group_id = "dbt:model.example.orders:job"
    cancelled_at_call = []
    spark_context.cancelJobGroup.side_effect = lambda _: cancelled_at_call.append(
        connection._fail_fast_cancelled.is_set()
    )
    spark_context.cancelAllJobs.side_effect = lambda: cancelled_at_call.append(
        connection._fail_fast_cancelled.is_set()
    )

    wrapper.cancel()

    assert cancelled_at_call == [True, True]


def test_session_cancel_is_idempotent() -> None:
    spark_session = MagicMock()
    spark_session.streams.active = ()
    connection = _make_session_connection(spark_session)
    wrapper = SessionConnectionWrapper(connection)

    wrapper.cancel()
    wrapper.cancel()

    assert connection._fail_fast_cancelled.is_set()
    assert spark_session.sparkContext.cancelAllJobs.call_count == 2


def test_session_cancellation_is_shared_by_existing_and_new_cursors() -> None:
    spark_session = MagicMock()
    spark_session.streams.active = ()
    connection = _make_session_connection(spark_session)
    existing_cursor = connection.cursor()
    first_wrapper = SessionConnectionWrapper(connection)
    second_wrapper = SessionConnectionWrapper(connection)

    first_wrapper.cancel()

    spans = []
    with (
        capture_adapter_spans(spans.append, {}),
        pytest.raises(DbtRuntimeError, match="another dbt node failed"),
    ):
        existing_cursor.execute("select 1")
    assert [(span["operation"], span["status"]) for span in spans] == [
        ("adapter.session_dispatch", "cancelled")
    ]
    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        second_wrapper.cursor().execute("select 1")
    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        connection.cursor().execute("select 1")

    spark_session.sql.assert_not_called()


def test_cancel_all_jobs_marks_other_connections_on_the_same_context() -> None:
    first, second, unrelated = MagicMock(), MagicMock(), MagicMock()
    second.sparkContext = first.sparkContext
    first.streams.active = ()
    config = {"name": "dbt"}
    session_type = MagicMock()
    builder = session_type.builder.appName.return_value.enableHiveSupport.return_value
    builder.getOrCreate.side_effect = (first, second, unrelated)
    with patch(
        "dbt.adapters.fabricspark.session._load_pyspark",
        return_value=(session_type, FakeAnalysisException),
    ):
        cancelling = SessionConnection(spark_config=config)
        interrupted = SessionConnection(spark_config=config)
        independent = SessionConnection(spark_config=config)

    def cancel_jobs():
        states.append(
            (interrupted._fail_fast_cancelled.is_set(), independent._fail_fast_cancelled.is_set())
        )

    states = []
    first.sparkContext.cancelAllJobs.side_effect = cancel_jobs
    SessionConnectionWrapper(cancelling).cancel()
    assert states == [(True, False)]
    with pytest.raises(SessionCancelled):
        interrupted.require_not_cancelled()


def test_session_statement_succeeds_when_span_export_and_logging_fail(capfd):
    spark_session = MagicMock()
    cursor = _make_session_connection(spark_session).cursor()
    emit = MagicMock(side_effect=ValueError("export failed"))
    with (
        capture_adapter_spans(emit, {}),
        patch("dbt.adapters.fabricspark.telemetry._logger.exception", side_effect=OSError),
    ):
        cursor.execute("insert into target values (1)")
    spark_session.sql.assert_called_once_with("insert into target values (1)")
    assert "logging also failed" in capfd.readouterr().err


@pytest.mark.parametrize(
    ("phase", "expected"),
    [
        ("sql", ("adapter.sql", "adapter.session_dispatch")),
        ("collect", ("adapter.collect", "adapter.session_fetch_dispatch")),
    ],
)
def test_spark_error_after_fail_fast_cancels_both_spans(phase, expected):
    spark_session = MagicMock()
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    spark_error = FakeAnalysisException("spark job interrupted")

    def interrupt(*args):
        connection.mark_fail_fast_cancelled()
        raise spark_error

    if phase == "sql":
        spark_session.sql.side_effect = interrupt

        def execute():
            cursor.execute("select 1")
    else:
        spark_session.sql.return_value.collect.side_effect = interrupt
        cursor.execute("select 1")
        execute = cursor.fetchall

    spans = []
    with (
        capture_adapter_spans(spans.append, {}),
        pytest.raises(DbtRuntimeError, match="another dbt node failed") as raised,
    ):
        execute()
    assert raised.value.__context__ is spark_error
    assert [(span["operation"], span["status"]) for span in spans] == [
        (operation, "cancelled") for operation in expected
    ]


def test_session_cursor_rechecks_cancellation_immediately_before_sql() -> None:
    spark_context = MagicMock()
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    spark_context.setJobGroup.side_effect = lambda *args, **kwargs: (
        connection.mark_fail_fast_cancelled()
    )

    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        cursor.execute("select 1")

    spark_session.sql.assert_not_called()


def test_session_cursor_executes_and_fetches_rows() -> None:
    spark_session = MagicMock()
    data_type = MagicMock()
    data_type.simpleString.return_value = "array<string>"
    field = SimpleNamespace(name="items", dataType=data_type, nullable=False)
    dataframe = MagicMock()
    dataframe.schema.fields = [field]
    dataframe.collect.return_value = [("first",), ("second",), ("third",)]
    spark_session.sql.return_value = dataframe
    cursor = _make_session_cursor(spark_session)

    cursor.execute("select %s", 1)

    spark_session.sql.assert_called_once_with("select 1")
    assert cursor.description == [("items", "array<string>", None, None, None, None, False)]
    assert cursor.fetchone() == ("first",)
    assert cursor.fetchmany(1) == [("second",)]
    assert cursor.fetchall() == [("first",), ("second",), ("third",)]
    assert cursor.fetchone() == ("third",)
    assert cursor.fetchone() is None

    cursor.close()
    assert cursor.description == []
    assert cursor.fetchall() is None


def test_session_cursor_labels_eager_and_lazy_spark_work() -> None:
    spark_context = MagicMock()
    spark_context.getLocalProperty.return_value = None
    dataframe = MagicMock()
    dataframe.collect.return_value = [(1,)]
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    spark_session.sql.return_value = dataframe
    cursor = _make_session_cursor(spark_session)

    cursor.execute('/* {"app": "dbt", "node_id": "model.example.orders"} */ select 1')
    assert cursor.fetchall() == [(1,)]

    group_id = spark_context.setJobGroup.call_args_list[0].args[0]
    assert group_id.startswith("dbt:model.example.orders:")
    assert spark_context.setJobGroup.call_args_list == [
        call(group_id, "model.example.orders", interruptOnCancel=True),
        call(group_id, "model.example.orders", interruptOnCancel=True),
    ]
    cleanup = [
        call("spark.jobGroup.id", None),
        call("spark.job.description", None),
        call("spark.job.interruptOnCancel", None),
    ]
    assert spark_context.setLocalProperty.call_args_list == cleanup * 2


def test_session_cursor_rejects_collect_after_session_cancellation() -> None:
    spark_session = MagicMock()
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    cursor.execute("select 1")
    connection.mark_fail_fast_cancelled()

    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        cursor.fetchall()

    spark_session.sql.return_value.collect.assert_not_called()


def test_session_cursor_rejects_collect_if_cancelled_during_job_group_setup() -> None:
    spark_context = MagicMock()
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    cursor._df = MagicMock()
    cursor._job_group_id = "dbt:model.example.orders:job"
    cursor._job_description = "model.example.orders"
    spark_context.setJobGroup.side_effect = lambda *args, **kwargs: (
        connection.mark_fail_fast_cancelled()
    )

    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        cursor.fetchall()

    cursor._df.collect.assert_not_called()


def test_session_cursor_job_group_fails_closed_after_cancellation() -> None:
    spark_context = MagicMock()
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    cursor._job_group_id = "dbt:model.example.orders:job"
    cursor._job_description = "model.example.orders"
    connection.mark_fail_fast_cancelled()

    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        with cursor._job_group():
            pytest.fail("cancelled session entered a Spark job group")

    spark_context.setJobGroup.assert_not_called()


def test_session_cursor_restores_job_group_after_collect_failure() -> None:
    spark_context = MagicMock()
    spark_context.getLocalProperty.return_value = None
    dataframe = MagicMock()
    dataframe.collect.side_effect = RuntimeError("collect failed")
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    spark_session.sql.return_value = dataframe
    cursor = _make_session_cursor(spark_session)
    cursor.execute('/* {"app": "dbt", "connection_name": "model.example.orders"} */ select 1')

    spark_context.reset_mock()
    spark_context.getLocalProperty.side_effect = [
        "outer-group",
        "outer description",
        "false",
    ]

    with pytest.raises(RuntimeError, match="collect failed"):
        cursor.fetchall()

    group_id = spark_context.setJobGroup.call_args.args[0]
    assert group_id.startswith("dbt:model.example.orders:")
    spark_context.setJobGroup.assert_called_once_with(
        group_id,
        "model.example.orders",
        interruptOnCancel=True,
    )
    assert spark_context.setLocalProperty.call_args_list == [
        call("spark.jobGroup.id", "outer-group"),
        call("spark.job.description", "outer description"),
        call("spark.job.interruptOnCancel", "false"),
    ]


def test_session_cursor_translates_analysis_errors_and_clears_previous_result() -> None:
    spark_session = MagicMock()
    cursor = _make_session_cursor(spark_session)
    cursor._df = MagicMock()
    spark_session.sql.side_effect = FakeAnalysisException("missing table")

    with pytest.raises(DbtRuntimeError, match="missing table"):
        cursor.execute("select * from missing")

    assert cursor.description == []


def test_session_cursor_context_manager_does_not_suppress_errors() -> None:
    cursor = _make_session_cursor(MagicMock())

    with pytest.raises(RuntimeError, match="boom"):
        with cursor:
            raise RuntimeError("boom")


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (Decimal("1.25"), 1.25),
        (dt.datetime(2026, 8, 23, 19, 52, 55, 414000), "'2026-08-23 19:52:55.414'"),
        (None, "''"),
        ("O'Brien", "'O\\'Brien'"),
    ],
)
def test_session_wrapper_fixes_bindings(value, expected) -> None:
    assert SessionConnectionWrapper._fix_binding(value) == expected


def test_session_wrapper_strips_semicolon_and_passes_bindings() -> None:
    cursor = MagicMock()
    handle = MagicMock()
    handle.cursor.return_value = cursor
    wrapper = SessionConnectionWrapper(handle).cursor()

    wrapper.execute("select %s, %s;", [Decimal("1.5"), "value"])

    cursor.execute.assert_called_once_with("select %s, %s", 1.5, "'value'")


def test_session_wrapper_cancels_all_active_spark_work() -> None:
    cursor = MagicMock()
    cursor._job_group_id = "dbt:model.example.orders:job"
    spark_context = MagicMock()
    first_query = MagicMock()
    second_query = MagicMock()
    handle = MagicMock()
    handle.cursor.return_value = cursor
    handle._spark_session.sparkContext = spark_context
    handle._spark_session.streams.active = [first_query, second_query]
    wrapper = SessionConnectionWrapper(handle).cursor()

    wrapper.cancel()

    spark_context.cancelJobGroup.assert_called_once_with("dbt:model.example.orders:job")
    spark_context.cancelAllJobs.assert_called_once_with()
    first_query.stop.assert_called_once_with()
    second_query.stop.assert_called_once_with()


def test_session_wrapper_cancel_without_active_job_group_still_cancels_all_work() -> None:
    cursor = MagicMock()
    cursor._job_group_id = None
    active_query = MagicMock()
    handle = MagicMock()
    handle.cursor.return_value = cursor
    handle._spark_session.streams.active = [active_query]
    wrapper = SessionConnectionWrapper(handle).cursor()

    wrapper.cancel()

    handle._spark_session.sparkContext.cancelJobGroup.assert_not_called()
    handle._spark_session.sparkContext.cancelAllJobs.assert_called_once_with()
    active_query.stop.assert_called_once_with()


def test_session_wrapper_cancel_continues_after_individual_failures() -> None:
    cursor = MagicMock()
    cursor._job_group_id = "dbt:model.example.orders:job"
    spark_context = MagicMock()
    spark_context.cancelJobGroup.side_effect = RuntimeError("group cancel failed")
    spark_context.cancelAllJobs.side_effect = RuntimeError("all jobs cancel failed")
    failed_query = MagicMock()
    failed_query.id = "failed-query"
    failed_query.stop.side_effect = RuntimeError("query stop failed")
    stopped_query = MagicMock()
    handle = MagicMock()
    handle.cursor.return_value = cursor
    handle._spark_session.sparkContext = spark_context
    handle._spark_session.streams.active = [failed_query, stopped_query]
    wrapper = SessionConnectionWrapper(handle).cursor()

    with patch("dbt.adapters.fabricspark.session.logger.warning") as warning:
        wrapper.cancel()

    spark_context.cancelJobGroup.assert_called_once_with("dbt:model.example.orders:job")
    spark_context.cancelAllJobs.assert_called_once_with()
    failed_query.stop.assert_called_once_with()
    stopped_query.stop.assert_called_once_with()
    assert warning.call_count == 3


def _cancel_wrapper(queries: list[Any], timeout: float = 0.2) -> SessionConnectionWrapper:
    handle = MagicMock()
    handle.cursor.return_value._job_group_id = "dbt:model.example.orders:job"
    handle._spark_session.streams.active = queries
    return SessionConnectionWrapper(handle, stream_stop_timeout_seconds=timeout).cursor()


def _cancel_in_background(
    wrapper: SessionConnectionWrapper,
) -> tuple[threading.Thread, threading.Event, list[BaseException]]:
    finished = threading.Event()
    errors: list[BaseException] = []

    def cancel() -> None:
        try:
            wrapper.cancel()
        except BaseException as exc:
            errors.append(exc)
        finally:
            finished.set()

    caller = threading.Thread(target=cancel, daemon=True)
    caller.start()
    return caller, finished, errors


@pytest.mark.parametrize("query_count", [1, 5])
def test_session_wrapper_blocked_streams_share_one_deadline(query_count: int) -> None:
    release_stop = threading.Event()
    entered = [threading.Event() for _ in range(query_count)]
    stopping_threads: list[threading.Thread] = []
    order: list[str] = []
    queries = []

    def stop(index: int) -> None:
        order.append(f"stop-{index}")
        stopping_threads.append(threading.current_thread())
        entered[index].set()
        release_stop.wait()

    for index in range(query_count):
        query = MagicMock()
        query.id = f"blocked-{index}"
        query.stop.side_effect = lambda index=index: stop(index)
        queries.append(query)

    timeout = 0.2
    wrapper = _cancel_wrapper(queries, timeout)
    spark_context = wrapper.handle._spark_session.sparkContext
    spark_context.cancelJobGroup.side_effect = lambda _: order.append("group")
    spark_context.cancelAllJobs.side_effect = lambda: order.append("all")
    with patch("dbt.adapters.fabricspark.session.logger.warning") as warning:
        started = time.monotonic()
        caller, finished, errors = _cancel_in_background(wrapper)
        try:
            assert finished.wait(timeout + 0.5), "cancel exceeded the shared stream-stop deadline"
            assert time.monotonic() - started < timeout + 0.6
            assert errors == []
            assert all(event.is_set() for event in entered)
            assert order[:2] == ["group", "all"]
            assert len(set(stopping_threads)) == query_count
            assert all(worker.daemon and worker is not caller for worker in stopping_threads)
            for index, query in enumerate(queries):
                query.stop.assert_called_once_with()
                assert any(
                    f"Timed out stopping Spark streaming query blocked-{index}" in args.args[0]
                    for args in warning.call_args_list
                )
        finally:
            release_stop.set()
            caller.join(1)
            for worker in stopping_threads:
                worker.join(1)
            assert not caller.is_alive()
            assert all(not worker.is_alive() for worker in stopping_threads)


def test_session_wrapper_repeated_cancel_reuses_inflight_query_id() -> None:
    release_stop = threading.Event()
    entered = threading.Event()
    stopping_threads: list[threading.Thread] = []

    def stop() -> None:
        stopping_threads.append(threading.current_thread())
        entered.set()
        release_stop.wait()

    first_query = MagicMock()
    first_query.id = "shared-query"
    first_query.runId = "shared-run"
    first_query.stop.side_effect = stop
    wrapper = _cancel_wrapper([first_query], timeout=0.1)
    caller, finished, errors = _cancel_in_background(wrapper)
    try:
        assert finished.wait(0.6)
        assert entered.is_set()
        assert errors == []
        worker = wrapper._stream_stop_workers["shared-run"]
        second_query = MagicMock()
        second_query.id = "shared-query"
        second_query.runId = "shared-run"
        wrapper.handle._spark_session.streams.active = [second_query]

        with patch.object(worker, "join", wraps=worker.join) as join:
            wrapper.cancel()

        join.assert_called_once_with(0.0)
        first_query.stop.assert_called_once_with()
        second_query.stop.assert_not_called()
    finally:
        release_stop.set()
        caller.join(1)
        for worker in stopping_threads:
            worker.join(1)
        assert not caller.is_alive()
        assert all(not worker.is_alive() for worker in stopping_threads)


def test_session_wrapper_cancel_stops_restarted_query_with_same_id() -> None:
    release_stop = threading.Event()
    stopping_threads: list[threading.Thread] = []

    def stop() -> None:
        stopping_threads.append(threading.current_thread())
        release_stop.wait()

    first_query = MagicMock()
    first_query.id = "checkpoint-query"
    first_query.runId = "first-run"
    first_query.stop.side_effect = stop
    wrapper = _cancel_wrapper([first_query], timeout=0.1)
    caller, finished, errors = _cancel_in_background(wrapper)
    try:
        assert finished.wait(0.6)
        assert errors == []
        second_query = MagicMock()
        second_query.id = "checkpoint-query"
        second_query.runId = "second-run"
        wrapper.handle._spark_session.streams.active = [second_query]

        wrapper.cancel()

        first_query.stop.assert_called_once_with()
        second_query.stop.assert_called_once_with()
    finally:
        release_stop.set()
        caller.join(1)
        for worker in stopping_threads:
            worker.join(1)
        assert not caller.is_alive()
        assert all(not worker.is_alive() for worker in stopping_threads)


def test_session_wrapper_cancel_without_streams_does_not_start_workers() -> None:
    wrapper = _cancel_wrapper([])
    with patch("dbt.adapters.fabricspark.session._StreamStopWorker") as worker:
        wrapper.cancel()
    worker.assert_not_called()
    wrapper.handle._spark_session.sparkContext.cancelAllJobs.assert_called_once_with()


def test_session_wrapper_cancel_handles_stream_enumeration_failure() -> None:
    wrapper = _cancel_wrapper([])
    streams = wrapper.handle._spark_session.streams
    with (
        patch.object(type(streams), "active", new_callable=PropertyMock, create=True) as active,
        patch("dbt.adapters.fabricspark.session.logger.warning") as warning,
    ):
        active.side_effect = RuntimeError("streams unavailable")
        wrapper.cancel()

    wrapper.handle._spark_session.sparkContext.cancelAllJobs.assert_called_once_with()
    assert "Failed to enumerate active Spark streaming queries" in warning.call_args.args[0]


def test_session_wrapper_cancel_handles_query_id_failure() -> None:
    query = MagicMock()
    wrapper = _cancel_wrapper([query])
    with (
        patch.object(type(query), "id", new_callable=PropertyMock, create=True) as query_id,
        patch("dbt.adapters.fabricspark.session.logger.warning") as warning,
    ):
        query_id.side_effect = RuntimeError("query id unavailable")
        wrapper.cancel()

    query.stop.assert_called_once_with()
    assert "Failed to read Spark streaming query ID" in warning.call_args.args[0]


def test_session_wrapper_cancel_bounds_blocked_query_id_lookup() -> None:
    release_id = threading.Event()
    lookup_entered = threading.Event()
    lookup_threads: list[threading.Thread] = []
    query = MagicMock()
    wrapper = _cancel_wrapper([query], timeout=0.1)

    def query_id() -> str:
        lookup_threads.append(threading.current_thread())
        lookup_entered.set()
        release_id.wait()
        return "late-query"

    with (
        patch.object(type(query), "id", new_callable=PropertyMock, create=True) as identifier,
        patch("dbt.adapters.fabricspark.session.logger.warning") as warning,
    ):
        identifier.side_effect = query_id
        caller, finished, errors = _cancel_in_background(wrapper)
        try:
            assert lookup_entered.wait(0.5)
            assert finished.wait(0.6)
            assert errors == []
            assert "Timed out stopping Spark streaming query unknown" in warning.call_args.args[0]
        finally:
            release_id.set()
            caller.join(1)
            for worker in lookup_threads:
                worker.join(1)
            assert not caller.is_alive()
            assert all(not worker.is_alive() for worker in lookup_threads)
    query.stop.assert_called_once_with()


def test_session_wrapper_cancel_continues_after_worker_start_failure() -> None:
    failed_query = MagicMock()
    other_query = MagicMock()
    wrapper = _cancel_wrapper([failed_query, other_query])
    real_start = _StreamStopWorker.start

    def start(worker: _StreamStopWorker) -> None:
        if worker.query is failed_query:
            raise RuntimeError("thread creation failed")
        real_start(worker)

    with (
        patch("dbt.adapters.fabricspark.session._StreamStopWorker.start", autospec=True) as launch,
        patch("dbt.adapters.fabricspark.session.logger.warning") as warning,
    ):
        launch.side_effect = start
        wrapper.cancel()

    failed_query.stop.assert_not_called()
    other_query.stop.assert_called_once_with()
    assert "Failed to start Spark streaming query stop worker" in warning.call_args.args[0]


def test_session_wrapper_cancel_preserves_original_error_when_logging_fails(caplog) -> None:
    query = MagicMock()
    query.id = "failed-query"
    query.stop.side_effect = RuntimeError("query stop failed")
    wrapper = _cancel_wrapper([query])
    spark_context = wrapper.handle._spark_session.sparkContext
    spark_context.cancelJobGroup.side_effect = RuntimeError("group cancel failed")
    spark_context.cancelAllJobs.side_effect = RuntimeError("all jobs cancel failed")
    original = DbtRuntimeError("original model failure")

    with (
        patch(
            "dbt.adapters.fabricspark.session.logger.warning",
            side_effect=RuntimeError("adapter logging failed"),
        ),
        pytest.raises(DbtRuntimeError) as error,
    ):
        try:
            raise original
        except DbtRuntimeError:
            wrapper.cancel()
            raise

    assert error.value is original
    query.stop.assert_called_once_with()
    assert "Failed to stop Spark streaming query failed-query" in caplog.text
    assert "Failed to cancel all Spark jobs" in caplog.text


def test_session_wrapper_cancel_falls_back_to_stderr_when_loggers_fail(capfd) -> None:
    wrapper = _cancel_wrapper([])
    wrapper.handle._spark_session.sparkContext.cancelAllJobs.side_effect = RuntimeError(
        "all jobs cancel failed"
    )
    with (
        patch(
            "dbt.adapters.fabricspark.session.logger.warning",
            side_effect=RuntimeError("adapter logging failed"),
        ),
        patch("dbt.adapters.fabricspark.session.logging.getLogger") as fallback,
    ):
        fallback.return_value.warning.side_effect = RuntimeError("fallback logging failed")
        wrapper.cancel()

    assert "Failed to cancel all Spark jobs" in capfd.readouterr().err


def test_session_wrapper_cancel_survives_unavailable_diagnostic_channels() -> None:
    wrapper = _cancel_wrapper([])
    wrapper.handle._spark_session.sparkContext.cancelAllJobs.side_effect = RuntimeError(
        "all jobs cancel failed"
    )
    with (
        patch(
            "dbt.adapters.fabricspark.session.logger.warning",
            side_effect=RuntimeError("adapter logging failed"),
        ),
        patch("dbt.adapters.fabricspark.session.logging.getLogger") as fallback,
        patch("dbt.adapters.fabricspark.session.os.write", side_effect=OSError("stderr closed")),
    ):
        fallback.return_value.warning.side_effect = RuntimeError("fallback logging failed")
        wrapper.cancel()

    wrapper.handle._spark_session.sparkContext.cancelAllJobs.assert_called_once_with()


def test_session_cursor_bulk_loads_seed_with_bounded_partitions() -> None:
    spark_context = MagicMock()
    spark_context.getLocalProperty.return_value = None
    rdd = MagicMock()
    spark_context.parallelize.return_value = rdd
    raw_df = MagicMock()
    typed_df = MagicMock()
    raw_df.selectExpr.return_value = typed_df
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    spark_session.createDataFrame.return_value = raw_df
    cursor = _make_session_cursor(spark_session)

    rows = [("1", "a"), (None, "b")]
    cursor.execute_seed_insert(
        rows=rows,
        string_schema="`id` STRING, `name` STRING",
        cast_exprs=["CAST(`id` AS int) AS `id`", "CAST(`name` AS string) AS `name`"],
        table_name="silver.dbo.my_seed",
        num_partitions=2,
    )

    spark_context.parallelize.assert_called_once_with(rows, numSlices=2)
    spark_session.createDataFrame.assert_called_once_with(rdd, schema="`id` STRING, `name` STRING")
    raw_df.selectExpr.assert_called_once_with(
        ["CAST(`id` AS int) AS `id`", "CAST(`name` AS string) AS `name`"]
    )
    typed_df.write.insertInto.assert_called_once_with("silver.dbo.my_seed", overwrite=False)
    group_id = spark_context.setJobGroup.call_args_list[0].args[0]
    assert group_id.startswith("dbt:dbt seed load: silver.dbo.my_seed:")


def test_session_cursor_seed_rechecks_cancellation_before_parallelize() -> None:
    spark_context = MagicMock()
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    spark_context.setJobGroup.side_effect = lambda *args, **kwargs: (
        connection.mark_fail_fast_cancelled()
    )

    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        cursor.execute_seed_insert(
            rows=[("1",)],
            string_schema="`id` STRING",
            cast_exprs=["CAST(`id` AS int) AS `id`"],
            table_name="silver.dbo.my_seed",
            num_partitions=1,
        )

    spark_context.parallelize.assert_not_called()
    spark_session.createDataFrame.assert_not_called()


def test_session_cursor_seed_rechecks_cancellation_before_insert_into() -> None:
    spark_context = MagicMock()
    spark_session = MagicMock()
    spark_session.sparkContext = spark_context
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    raw_dataframe = MagicMock()
    typed_dataframe = MagicMock()
    raw_dataframe.selectExpr.return_value = typed_dataframe
    spark_session.createDataFrame.return_value = raw_dataframe
    spark_session.createDataFrame.side_effect = lambda *args, **kwargs: (
        connection.mark_fail_fast_cancelled() or raw_dataframe
    )

    with pytest.raises(DbtRuntimeError, match="another dbt node failed"):
        cursor.execute_seed_insert(
            rows=[("1",)],
            string_schema="`id` STRING",
            cast_exprs=["CAST(`id` AS int) AS `id`"],
            table_name="silver.dbo.my_seed",
            num_partitions=1,
        )

    spark_context.parallelize.assert_called_once_with([("1",)], numSlices=1)
    typed_dataframe.write.insertInto.assert_not_called()


def test_session_cursor_bulk_load_translates_analysis_errors() -> None:
    spark_session = MagicMock()
    spark_session.createDataFrame.side_effect = FakeAnalysisException("bad schema")
    cursor = _make_session_cursor(spark_session)

    with pytest.raises(DbtRuntimeError, match="bad schema"):
        cursor.execute_seed_insert(
            rows=[("1",)],
            string_schema="`id` STRING",
            cast_exprs=["CAST(`id` AS int) AS `id`"],
            table_name="silver.dbo.my_seed",
            num_partitions=1,
        )


def test_session_wrapper_delegates_load_seed_to_cursor() -> None:
    cursor = MagicMock()
    handle = MagicMock()
    handle.cursor.return_value = cursor
    wrapper = SessionConnectionWrapper(handle).cursor()

    wrapper.load_seed(
        rows=[("1",)],
        string_schema="`id` STRING",
        cast_exprs=["CAST(`id` AS int) AS `id`"],
        table_name="silver.dbo.my_seed",
        num_partitions=1,
    )

    cursor.execute_seed_insert.assert_called_once_with(
        [("1",)], "`id` STRING", ["CAST(`id` AS int) AS `id`"], "silver.dbo.my_seed", 1
    )


def test_running_dbt_worker_cannot_submit_sql_after_shared_cancellation() -> None:
    spark_session = MagicMock()
    spark_session.streams.active = ()
    connection = _make_session_connection(spark_session)
    cursor = connection.cursor()
    planning_started = threading.Event()
    resume_planning = threading.Event()
    worker_errors: list[BaseException] = []

    def pause_planning(_: str) -> str:
        planning_started.set()
        assert resume_planning.wait(1)
        return "dbt query"

    def run_worker() -> None:
        try:
            with patch("dbt.adapters.fabricspark.session._dbt_job_description", pause_planning):
                cursor.execute("select 1")
        except BaseException as exc:
            worker_errors.append(exc)

    worker = threading.Thread(target=run_worker, daemon=True)
    worker.start()
    try:
        assert planning_started.wait(1)
        SessionConnectionWrapper(connection).cancel()
        resume_planning.set()
        worker.join(1)

        assert not worker.is_alive()
        assert len(worker_errors) == 1
        assert isinstance(worker_errors[0], DbtRuntimeError)
        assert "another dbt node failed" in str(worker_errors[0])
        spark_session.sql.assert_not_called()
    finally:
        resume_planning.set()
        worker.join(1)
        assert not worker.is_alive()


def test_connection_manager_routes_session_without_fabric_or_livy() -> None:
    with patch("dbt.adapters.fabricspark.credentials.import_module", return_value=object()):
        credentials = FabricSparkCredentials(
            method="session",
            lakehouse="dbt_session_e2e",
            schema="dbt_session_e2e",
            stream_stop_timeout_seconds=0.75,
            spark_config={"name": "dbt-session", "conf": {"spark.master": "local[2]"}},
        )
    connection = Connection(
        type="fabricspark",
        name="session-test",
        credentials=credentials,
    )
    raw_handle = MagicMock()

    with (
        patch("dbt.adapters.fabricspark.connections.get_lakehouse_properties") as get_properties,
        patch(
            "dbt.adapters.fabricspark.session.SessionConnection",
            return_value=raw_handle,
        ) as session_connection,
        patch.object(FabricSparkConnectionManager, "fetch_spark_version"),
        patch.object(FabricSparkConnectionManager, "check_mlv_prerequisites"),
    ):
        opened = FabricSparkConnectionManager.open(connection)

    assert opened.state == ConnectionState.OPEN
    assert isinstance(opened.handle, SessionConnectionWrapper)
    assert opened.handle._stream_stop_timeout_seconds == 0.75
    session_connection.assert_called_once_with(spark_config=credentials.spark_config)
    get_properties.assert_not_called()


def test_connection_manager_propagates_inferred_session_schema_mode() -> None:
    with patch("dbt.adapters.fabricspark.credentials.import_module", return_value=object()):
        credentials = FabricSparkCredentials(
            method="session",
            workspace_name="AnalyticsWorkspace",
            lakehouse="SilverLakehouse",
            schema="silver",
            spark_config={"name": "dbt-session"},
        )
    connection = Connection(
        type="fabricspark",
        name="session-test",
        credentials=credentials,
    )

    try:
        with (
            patch(
                "dbt.adapters.fabricspark.connections.get_lakehouse_properties"
            ) as get_properties,
            patch(
                "dbt.adapters.fabricspark.session.SessionConnection",
                return_value=MagicMock(),
            ),
            patch.object(FabricSparkConnectionManager, "fetch_spark_version"),
            patch.object(FabricSparkConnectionManager, "check_mlv_prerequisites"),
        ):
            FabricSparkConnectionManager.open(connection)

        assert FabricSparkRelation._schemas_enabled is True
        assert (
            str(
                FabricSparkRelation.create(
                    database="SilverLakehouse",
                    schema="silver",
                    identifier="model",
                    workspace="AnalyticsWorkspace",
                )
            )
            == "`AnalyticsWorkspace`.`SilverLakehouse`.`silver`.model"
        )
        get_properties.assert_not_called()
    finally:
        FabricSparkRelation._schemas_enabled = False
