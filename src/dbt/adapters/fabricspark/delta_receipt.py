from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING

from dbt_common.exceptions import DbtRuntimeError

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

RECEIPT_OPTION = "OPTIONS ('userMetadata' '__dbt_fabricspark_delta_receipt__')"
_RTAS = "CREATE OR REPLACE TABLE AS SELECT"


class UnverifiedDeltaWrite(Exception):
    pass


def _quoted(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


@dataclass(frozen=True)
class DeltaReceipt:
    target: str
    partitions: list[str]
    token: str

    @classmethod
    def prepare(cls, spark: SparkSession, sql: str) -> tuple[str, DeltaReceipt]:
        if sql.count(RECEIPT_OPTION) != 1:
            raise DbtRuntimeError("Expected exactly one Delta receipt option")
        plan = spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
        if not (
            plan.getClass().getName()
            == "org.apache.spark.sql.catalyst.plans.logical.ReplaceTableAsSelect"
            and plan.orCreate()
        ):
            raise DbtRuntimeError(
                "verify_delta_replace requires CREATE OR REPLACE TABLE AS SELECT"
            )
        spec = plan.tableSpec()
        options = spec.optionExpression().options()
        if (
            spec.provider().get().lower() != "delta"
            or spec.location().isDefined()
            or spec.external()
            or spec.properties().nonEmpty()
            or spec.comment().isDefined()
            or options.size() != 1
            or options.apply(0)._1() != "userMetadata"
            or options.apply(0)._2().getClass().getSimpleName() != "Literal"
            or options.apply(0)._2().value().toString() != "__dbt_fabricspark_delta_receipt__"
            or spark.conf.get("spark.databricks.delta.commitInfo.userMetadata", None)
        ):
            raise DbtRuntimeError(
                "verify_delta_replace requires a managed Delta table without custom metadata"
            )
        parts = plan.name().nameParts()
        target = ".".join(_quoted(parts.apply(i)) for i in range(parts.size()))
        partitions = []
        transforms = plan.partitioning()
        for i in range(transforms.size()):
            transform = transforms.apply(i)
            if transform.name() != "identity":
                raise DbtRuntimeError(
                    "verify_delta_replace supports only identity partition columns"
                )
            fields = transform.references()[0].fieldNames()
            if len(fields) != 1:
                raise DbtRuntimeError(
                    "verify_delta_replace does not support nested partition columns"
                )
            partitions.append(fields[0])
        token = f"dbt-fabricspark:{uuid.uuid4().hex}"
        return sql.replace(RECEIPT_OPTION, f"OPTIONS ('userMetadata' '{token}')"), cls(
            target, partitions, token
        )

    def _head(self, spark: SparkSession, target: str):
        history = (
            spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1")
            .selectExpr(
                "version",
                "operation",
                "operationParameters",
                "userMetadata",
                "unix_millis(timestamp) AS millis",
            )
            .head()
        )
        if history is None or history.userMetadata != self.token or history.operation != _RTAS:
            raise UnverifiedDeltaWrite("Latest Delta commit is not this replacement")
        return history

    def verify(self, spark: SparkSession) -> int:
        spark.catalog.refreshTable(self.target)
        head = self._head(spark, self.target)
        detail = spark.sql(f"DESCRIBE DETAIL {self.target}").head()
        params = head.operationParameters
        if (
            detail is None
            or detail.format != "delta"
            or not detail.id
            or not detail.location
            or params.get("isManaged") != "true"
            or detail.partitionColumns != self.partitions
            or json.loads(params["partitionBy"]) != self.partitions
            or json.loads(params["properties"]) != detail.properties
            or set(detail.tableFeatures)
            - {
                "appendOnly",
                "invariants",
                "checkConstraints",
                "generatedColumns",
                "changeDataFeed",
            }
            or any(key.startswith("delta.universalFormat.") for key in detail.properties)
        ):
            raise UnverifiedDeltaWrite(
                "Delta metadata does not match the supported managed replacement"
            )

        # A Delta-backed DESCRIBE can reconstruct a current schema from the log even
        # when the metastore is stale. Use the resolved identifier for an external catalog read.
        plan = spark.table(self.target)._jdf.queryExecution().analyzed()
        while plan.getClass().getSimpleName() == "SubqueryAlias":
            plan = plan.child()
        if plan.getClass().getSimpleName() == "LogicalRelation":
            catalog_table = plan.catalogTable()
        elif plan.getClass().getSimpleName() == "DataSourceV2Relation":
            catalog_table = plan.table().catalogTable()
        else:
            raise UnverifiedDeltaWrite("Target did not resolve to a catalog-backed Delta table")
        if catalog_table.isEmpty():
            raise UnverifiedDeltaWrite("No resolved catalog identifier")
        raw = (
            spark._jsparkSession.sessionState()
            .catalog()
            .getTableRawMetadata(catalog_table.get().identifier())
        )
        schema = (
            spark.read.format("delta")
            .option("versionAsOf", head.version)
            .load(detail.location)
            .schema
        )
        expected = {
            **detail.properties,
            "delta.minReaderVersion": str(detail.minReaderVersion),
            "delta.minWriterVersion": str(detail.minWriterVersion),
            "delta.lastUpdateVersion": str(head.version),
            "delta.lastCommitTimestamp": str(head.millis),
        }
        if detail.minWriterVersion >= 7:
            expected.update(
                {f"delta.feature.{feature}": "supported" for feature in detail.tableFeatures}
            )
        props = raw.properties()
        catalog_partitions = raw.partitionColumnNames()
        if (
            raw.provider().isEmpty()
            or raw.provider().get().lower() != "delta"
            or raw.tableType().name() != "MANAGED"
            or raw.location().toString() != detail.location
            or raw.comment().isDefined()
            or (
                catalog_partitions.nonEmpty()
                and [catalog_partitions.apply(i) for i in range(catalog_partitions.size())]
                != self.partitions
            )
            or json.loads(raw.schema().json()) != schema.jsonValue()
            or props.size() != len(expected)
            or any(not props.contains(k) or props.apply(k) != v for k, v in expected.items())
        ):
            raise UnverifiedDeltaWrite(
                "Fresh catalog binding, schema or properties do not match the committed version"
            )
        physical = "delta." + _quoted(detail.location)
        history = spark.sql(f"DESCRIBE HISTORY {physical}")
        matches = (
            history.where(history.userMetadata == self.token).select("version").limit(2).collect()
        )
        if len(matches) != 1 or matches[0].version != head.version:
            raise UnverifiedDeltaWrite("The receipt does not identify a unique Delta commit")
        if self._head(spark, physical) != head or self._head(spark, self.target) != head:
            raise UnverifiedDeltaWrite("Delta head changed during catalog verification")
        return head.version
