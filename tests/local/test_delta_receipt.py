import json
import shutil
import time
import uuid
from unittest import mock

import pytest
from dbt_common.exceptions import DbtRuntimeError
from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import lit

from dbt.adapters.fabricspark.delta_receipt import RECEIPT_OPTION, DeltaReceipt
from tests.unit.test_query_retry import (
    ARTIFACT_READ,
    DRIVER_ANALYSIS,
    PATH_READ,
    POST_COMMIT,
    _session_manager,
    _spark_failure,
)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.databricks.delta.catalog.update.enabled", "true")
        .config("spark.databricks.delta.allowArbitraryProperties.enabled", "true")
        .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
        .config("spark.databricks.delta.properties.defaults.enableDeletionVectors", "true")
        .getOrCreate()
    )
    yield session
    session.stop()


# outcome: (submissions, head version, catalog version, error)
OUTCOMES = {
    "converged": (3, 1, "1", None),
    "stale_catalog": (4, 2, "2", None),
    "stale_again": (4, 2, "0", "not run again"),
    "self_reference": (3, 1, "0", "reads the target.*not run again"),
    "target_view": (3, 1, "0", "reads the target.*not run again"),
    "target_alias": (3, 1, "0", "reads the target.*not run again"),
    "udf_view": (3, 1, "0", "user code.*not run again"),
    "unrelated_commit": (3, 2, "1", "newer Delta commit"),
    "unreadable": (3, 1, "1", "unreadable"),
    "fabric_adaptive": (3, 1, "1", None),
    "unrecorded_user_property": (3, 1, "1", "metadata does not match"),
    "different_adaptive_value": (3, 1, "1", "metadata does not match"),
    "wrong_id": (3, 1, "1", "ID or location"),
    "wrong_location": (3, 1, "1", "ID or location"),
    "unreadable_binding": (3, 1, "1", "unreadable"),
}


@pytest.mark.parametrize("outcome", OUTCOMES)
def test_partitioned_replace_after_two_analysis_failures(spark, monkeypatch, tmp_path, outcome):
    submissions, head_version, catalog_version, error = OUTCOMES[outcome]
    target = "default.receipt_" + uuid.uuid4().hex
    execute = spark.sql
    execute(
        f"CREATE TABLE {target} USING DELTA PARTITIONED BY (bucket) "
        "AS SELECT 0 AS id, CURRENT_DATE AS bucket"
    )
    reads = target if outcome == "target_view" else f"{target}_source"
    execute(f"CREATE TABLE {target}_source USING DELTA AS SELECT 1 AS id")
    execute(f"CREATE VIEW {target}_view AS SELECT id FROM {reads}")
    spark.udf.register("same", lambda value: value, "int")
    execute(f"CREATE OR REPLACE TEMP VIEW udf_source AS SELECT same(id) AS id FROM {reads}")
    alias = tmp_path / "alias"
    alias.symlink_to(execute(f"DESCRIBE DETAIL {target}").head().location.removeprefix("file:"))
    source = {
        "self_reference": target,
        "udf_view": "udf_source",
        "target_alias": f"delta.`{alias}`",
    }.get(outcome, f"{target}_view")
    sql = (
        f"CREATE OR REPLACE TABLE {target} USING DELTA {RECEIPT_OPTION} PARTITIONED BY (bucket) "
        f"AS SELECT id + 1 AS id, CURRENT_DATE AS bucket FROM {source}"
    )
    state = spark._jsparkSession.sessionState()
    ident = state.sqlParser().parseTableIdentifier(target)
    previous = state.catalog().getTableRawMetadata(ident)
    manager, handle = _session_manager()
    handle._spark_session = spark
    sleeps = []
    clock = mock.Mock(wraps=time, sleep=sleeps.append)
    monkeypatch.setattr("dbt.adapters.fabricspark.connections.time", clock)
    monkeypatch.setattr(handle, "wait_for_retry", lambda _: None)
    submitted, probes = [], []
    extra = {
        "fabric_adaptive": "delta.targetFileSize.adaptive",
        "different_adaptive_value": "delta.targetFileSize.adaptive",
        "unrecorded_user_property": "custom.size",
    }.get(outcome)
    if extra:
        original_head = DeltaReceipt._head

        def reported_head(self, spark, target):
            head = original_head(self, spark, target).asDict()
            params = dict(head["operationParameters"])
            props = json.loads(params["properties"])
            assert props[extra] == "128m"
            if outcome == "different_adaptive_value":
                props[extra] = "64m"
            else:
                del props[extra]
            head["operationParameters"] = {**params, "properties": json.dumps(props)}
            return Row(**head)

        monkeypatch.setattr(DeltaReceipt, "_head", reported_head)

    def inject(query, *args, **kwargs):
        if query.startswith("DESCRIBE DETAIL"):
            if outcome == "fabric_adaptive" and "location" not in kwargs:
                raise _spark_failure([], "named DESCRIBE DETAIL catalog timeout")
            if outcome in {"wrong_id", "wrong_location"}:
                column = "id" if outcome == "wrong_id" else "location"
                return execute(query, *args, **kwargs).withColumn(column, lit("different"))
        if query.startswith("DESCRIBE HISTORY"):
            probes.append(query)
            if outcome == "unreadable" or len(probes) == 1:
                raise _spark_failure([], "catalog unavailable")
        if not query.startswith("CREATE OR REPLACE"):
            return execute(query, *args, **kwargs)
        submitted.append(query)
        if len(submitted) == 1:
            raise _spark_failure(PATH_READ + DRIVER_ANALYSIS)
        if len(submitted) == 2:
            raise _spark_failure(ARTIFACT_READ + DRIVER_ANALYSIS, "CompletionException: timed out")
        if extra:
            query = query.replace(" AS SELECT", f" TBLPROPERTIES ('{extra}'='128m') AS SELECT")
        result = execute(query)
        failed = len(submitted) == 3 or outcome == "stale_again"
        if outcome == "unrelated_commit":
            execute(f"INSERT INTO {target} VALUES (2, CURRENT_DATE)")
        elif failed and outcome in {
            "stale_catalog",
            "stale_again",
            "self_reference",
            "target_view",
            "target_alias",
            "udf_view",
        }:
            state.catalog().alterTable(previous)
        if failed:
            raise _spark_failure(POST_COMMIT)
        return result

    monkeypatch.setattr(spark, "sql", inject)
    if outcome == "unreadable_binding":
        monkeypatch.setattr(
            spark, "table", mock.Mock(side_effect=_spark_failure([], "catalog unavailable"))
        )
    if error is None:
        manager.add_query(sql, auto_begin=False)
    else:
        with pytest.raises(DbtRuntimeError, match=error):
            manager.add_query(sql, auto_begin=False)

    assert sleeps == [30, 60]
    assert len(submitted) == submissions and len(set(submitted[:3])) == 1
    assert len(set(submitted)) == submissions - 2
    history = execute(f"DESCRIBE HISTORY {target}").collect()
    tagged = [row.userMetadata for row in history if row.userMetadata]
    assert len(tagged) == len(set(tagged)) == submissions - 2
    assert history[0].version == head_version
    raw = state.catalog().getTableRawMetadata(ident)
    assert raw.properties().apply("delta.lastUpdateVersion") == catalog_version
    features = execute(f"DESCRIBE DETAIL {target}").head().tableFeatures
    assert {"changeDataFeed", "deletionVectors"} <= set(features)


@pytest.mark.parametrize("changed", [None, "operation", "detail", "binding"])
def test_clustered_replacement_after_commit(spark, monkeypatch, changed):
    target = "default.receipt_" + uuid.uuid4().hex
    sql = (
        f"CREATE OR REPLACE TABLE {target} USING DELTA {RECEIPT_OPTION} "
        "CLUSTER BY (b, a) AS SELECT 1 AS a, 2 AS b"
    )
    manager, handle = _session_manager()
    handle._spark_session = spark
    execute = spark.sql
    submitted = []

    def inject(query, *args, **kwargs):
        if query.startswith("CREATE OR REPLACE"):
            assert not submitted, "committed clustered replacement was submitted twice"
            submitted.append(query)
            execute(query)
            raise _spark_failure(POST_COMMIT)
        frame = execute(query, *args, **kwargs)
        if changed == "detail" and query.startswith("DESCRIBE DETAIL"):
            return frame.withColumn("clusteringColumns", lit(["a", "b"]))
        return frame

    if changed == "operation":
        head = DeltaReceipt._head

        def reverse_operation(self, spark, target):
            row = head(self, spark, target).asDict()
            row["operationParameters"] = {**row["operationParameters"], "clusterBy": '["a","b"]'}
            return Row(**row)

        monkeypatch.setattr(DeltaReceipt, "_head", reverse_operation)
    elif changed == "binding":
        resolve = DeltaReceipt._catalog_table

        def reverse_catalog(self, spark):
            binding, table_id = resolve(self, spark)
            changed_binding = mock.Mock(wraps=binding)
            changed_binding.properties.return_value = binding.properties().updated(
                "clusteringColumns", '[["a"],["b"]]'
            )
            return changed_binding, table_id

        monkeypatch.setattr(DeltaReceipt, "_catalog_table", reverse_catalog)

    monkeypatch.setattr(spark, "sql", inject)
    if changed:
        with pytest.raises(DbtRuntimeError, match="does not match.*not run again"):
            manager.add_query(sql, auto_begin=False)
    else:
        manager.add_query(sql, auto_begin=False)
    history = execute(f"DESCRIBE HISTORY {target}").collect()
    assert len(history) == len(submitted) == 1
    assert history[0].userMetadata.startswith("dbt-fabricspark:")
    assert history[0].userMetadata in submitted[0]


def test_session_user_metadata_replacement_is_not_run_again(spark, monkeypatch):
    target = "default.receipt_" + uuid.uuid4().hex
    execute = spark.sql
    execute(f"CREATE TABLE {target} USING DELTA AS SELECT 0 AS id")
    manager, handle = _session_manager()
    handle._spark_session = spark
    clock = mock.Mock(wraps=time, sleep=lambda _: None)
    monkeypatch.setattr("dbt.adapters.fabricspark.connections.time", clock)
    submitted = []

    def inject(query, *args, **kwargs):
        if not query.startswith("CREATE OR REPLACE"):
            return execute(query, *args, **kwargs)
        submitted.append(query)
        execute(query)
        raise _spark_failure(POST_COMMIT)

    monkeypatch.setattr(spark, "sql", inject)
    spark.conf.set("spark.databricks.delta.commitInfo.userMetadata", "audit")
    try:
        with pytest.raises(DbtRuntimeError, match="userMetadata.*not run again"):
            manager.add_query(
                f"CREATE OR REPLACE TABLE {target} USING DELTA {RECEIPT_OPTION} AS SELECT 1 AS id",
                auto_begin=False,
            )
    finally:
        spark.conf.unset("spark.databricks.delta.commitInfo.userMetadata")
    assert len(submitted) == 1
    history = execute(f"DESCRIBE HISTORY {target}").collect()
    assert [row.userMetadata for row in history] == ["audit", None]


@pytest.mark.parametrize("relocated", [False, True])
def test_unregistered_first_replacement_is_not_run_again(spark, monkeypatch, tmp_path, relocated):
    database = "receipt_" + uuid.uuid4().hex
    target = f"{database}.first"
    execute = spark.sql
    execute(f"CREATE DATABASE {database}")
    manager, handle = _session_manager()
    handle._spark_session = spark
    submitted, locations = [], []

    def inject(query, *args, **kwargs):
        if not query.startswith("CREATE OR REPLACE"):
            return execute(query, *args, **kwargs)
        submitted.append(query)
        execute(query)
        location = execute(f"DESCRIBE DETAIL {target}").head().location.removeprefix("file:")
        locations.append(location)
        shutil.copytree(location, tmp_path / "committed")
        execute(f"DROP TABLE {target}")
        shutil.move(tmp_path / "committed", location)
        if relocated:
            execute(f"ALTER DATABASE {database} SET LOCATION '{tmp_path / 'elsewhere'}'")
        raise _spark_failure(POST_COMMIT)

    monkeypatch.setattr(spark, "sql", inject)
    with pytest.raises(DbtRuntimeError, match="not registered.*not run again"):
        manager.add_query(
            f"CREATE OR REPLACE TABLE {target} USING DELTA {RECEIPT_OPTION} AS SELECT 1 AS id",
            auto_begin=False,
        )
    assert len(submitted) == 1
    assert not spark.catalog.tableExists(target)
    assert len(execute(f"DESCRIBE HISTORY delta.`{locations[0]}`").collect()) == 1
