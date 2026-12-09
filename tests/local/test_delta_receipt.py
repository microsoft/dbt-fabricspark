import uuid

import pytest
from dbt_common.exceptions import DbtRuntimeError
from pyspark.sql import SparkSession

from dbt.adapters.fabricspark.delta_receipt import RECEIPT_OPTION
from tests.unit.test_query_retry import (
    ARTIFACT_READ,
    DRIVER_ANALYSIS,
    PATH_READ,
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
        .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
        .config("spark.databricks.delta.catalog.update.enabled", "true")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.mark.parametrize(
    "outcome", ["verified", "stale_catalog", "unrelated_commit", "reused_receipt", "unavailable"]
)
def test_partitioned_replace_after_two_analysis_failures(spark, monkeypatch, outcome):
    target = "default.receipt_" + uuid.uuid4().hex
    sql = f"CREATE OR REPLACE TABLE {target} USING DELTA {{option}} PARTITIONED BY (bucket) AS SELECT 1 AS id, CURRENT_DATE AS bucket"
    execute = spark.sql
    execute(sql.format(option="").replace("1 AS id", "0 AS previous_id"))
    state = spark._jsparkSession.sessionState()
    ident = state.sqlParser().parseTableIdentifier(target)
    previous = state.catalog().getTableRawMetadata(ident)
    manager, handle, _ = _session_manager()
    handle._spark_session = spark
    monkeypatch.setattr(handle, "wait_for_retry", lambda _: handle.require_not_cancelled())
    submitted = []
    probes = []

    def inject(query, *args, **kwargs):
        if query.startswith("CREATE OR REPLACE"):
            submitted.append(query)
            if len(submitted) == 1:
                raise _spark_failure(PATH_READ + DRIVER_ANALYSIS)
            if len(submitted) == 2:
                raise _spark_failure(
                    ARTIFACT_READ + ["example.Analysis.resolve"] * 450 + DRIVER_ANALYSIS,
                    "CompletionException: ConnectionPoolTimeoutException",
                )
            assert len(submitted) == 3
            execute(query)
            if outcome == "stale_catalog":
                state.catalog().alterTable(previous)
            elif outcome == "unrelated_commit":
                execute(sql.format(option=""))
            elif outcome == "reused_receipt":
                execute(query.replace("1 AS id", "2 AS id"))
            raise _spark_failure(
                [
                    "example.SessionCatalog.requireDbExists",
                    "example.UpdateCatalog$.replaceTable",
                    "example.CreateDeltaTableCommand.runPostCommitUpdates",
                ]
            )
        if query.startswith("DESCRIBE HISTORY"):
            probes.append(query)
            if outcome == "unavailable" or (outcome == "verified" and len(probes) == 1):
                raise _spark_failure([], "catalog unavailable")
        return execute(query, *args, **kwargs)

    monkeypatch.setattr(spark, "sql", inject)
    if outcome == "verified":
        manager.add_query(sql.format(option=RECEIPT_OPTION))
    else:
        with pytest.raises(DbtRuntimeError, match="Read-only verification failed"):
            manager.add_query(sql.format(option=RECEIPT_OPTION))
    assert len(submitted) == 3 and len(set(submitted)) == 1
    history = execute(f"DESCRIBE HISTORY {target}").collect()
    tagged = [r for r in history if (r.userMetadata or "").startswith("dbt-fabricspark:")]
    assert len(tagged) == (2 if outcome == "reused_receipt" else 1)
    assert history[0].version == (2 if outcome in {"unrelated_commit", "reused_receipt"} else 1)
    if outcome == "stale_catalog":
        assert (
            state.catalog()
            .getTableRawMetadata(ident)
            .properties()
            .apply("delta.lastUpdateVersion")
            == "0"
        )
