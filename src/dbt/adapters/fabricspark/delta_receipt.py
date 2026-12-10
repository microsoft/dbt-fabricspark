from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Optional

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

RECEIPT_OPTION = "OPTIONS ('userMetadata' '__dbt_fabricspark_delta_receipt__')"
_RTAS = "CREATE OR REPLACE TABLE AS SELECT"


class UnverifiedDeltaWrite(Exception):
    pass


class StaleCatalog(UnverifiedDeltaWrite):
    pass


def _quoted(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def _token() -> str:
    return f"dbt-fabricspark:{uuid.uuid4().hex}"


@dataclass(frozen=True)
class DeltaReceipt:
    sql: str
    target: str
    partitions: list[str]
    token: str
    rerunnable: bool

    @classmethod
    def prepare(cls, spark: SparkSession, sql: str) -> tuple[str, Optional[DeltaReceipt]]:
        try:
            receipt = cls._parse(spark, sql) if sql.count(RECEIPT_OPTION) == 1 else None
        except Exception:
            receipt = None
        return (receipt.sql, receipt) if receipt else (sql.replace(RECEIPT_OPTION, ""), None)

    @classmethod
    def _parse(cls, spark: SparkSession, sql: str) -> Optional[DeltaReceipt]:
        if spark.conf.get("spark.databricks.delta.commitInfo.userMetadata", None):
            return None
        jvm = spark._jvm
        plan = spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)
        if not (
            plan.getClass().getName()
            == "org.apache.spark.sql.catalyst.plans.logical.ReplaceTableAsSelect"
            and plan.orCreate()
        ):
            return None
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
        ):
            return None
        parts = plan.name().nameParts()
        names = [parts.apply(i) for i in range(parts.size())]
        partitions = []
        transforms = plan.partitioning()
        for i in range(transforms.size()):
            transform = transforms.apply(i)
            fields = transform.references()[0].fieldNames()
            if transform.name() != "identity" or len(fields) != 1:
                return None
            partitions.append(fields[0])

        # A full rerun is only a fresh replacement when the query cannot read the target
        # or call code with side effects.
        query = plan.query().treeString()
        builtin = jvm.org.apache.spark.sql.catalyst.analysis.FunctionRegistry.builtin()
        identifier = jvm.org.apache.spark.sql.catalyst.FunctionIdentifier
        rerunnable = (
            "ScriptTransformation" not in query
            and all(
                relation.split(", ")[-1].lower() != names[-1].lower()
                for relation in re.findall(r"UnresolvedRelation \[([^\]]*)\]", query)
            )
            and all(
                builtin.functionExists(identifier.apply(name))
                for name in set(re.findall(r"'([\w.]+)\(", query))
            )
        )
        token = _token()
        return cls(
            sql.replace(RECEIPT_OPTION, f"OPTIONS ('userMetadata' '{token}')"),
            ".".join(_quoted(name) for name in names),
            partitions,
            token,
            rerunnable,
        )

    def renew(self) -> DeltaReceipt:
        token = _token()
        return replace(self, sql=self.sql.replace(self.token, token), token=token)

    def _head(self, spark: SparkSession, target: str):
        return (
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

    def _versions(self, spark: SparkSession, target: str) -> list[int]:
        history = spark.sql(f"DESCRIBE HISTORY {target}")
        rows = history.where(history.userMetadata == self.token).select("version").limit(2)
        return [row.version for row in rows.collect()]

    def verify(self, spark: SparkSession) -> Optional[int]:
        from pyspark.errors import AnalysisException

        try:
            spark.catalog.refreshTable(self.target)
        except AnalysisException as err:
            if getattr(err, "getCondition", err.getErrorClass)() == "TABLE_OR_VIEW_NOT_FOUND":
                return None
            raise
        head = self._head(spark, self.target)
        if head is None or head.userMetadata != self.token:
            if self._versions(spark, self.target):
                raise UnverifiedDeltaWrite("A newer Delta commit follows this replacement")
            return None
        detail = spark.sql(f"DESCRIBE DETAIL {self.target}").head()
        stale = self._mismatch(spark, head, detail)
        physical = "delta." + _quoted(detail.location)
        if (
            head.operation != _RTAS
            or self._versions(spark, physical) != [head.version]
            or self._head(spark, physical) != head
            or self._head(spark, self.target) != head
        ):
            raise UnverifiedDeltaWrite("The receipt is not the unique latest Delta commit")
        if stale:
            raise StaleCatalog(stale)
        return head.version

    def _mismatch(self, spark: SparkSession, head, detail) -> Optional[str]:
        params = head.operationParameters
        if (
            detail.format != "delta"
            or not detail.id
            or not detail.location
            or params.get("isManaged") != "true"
            or detail.partitionColumns != self.partitions
            or json.loads(params["partitionBy"]) != self.partitions
            or json.loads(params["properties"]) != detail.properties
            or any(feature.startswith("icebergCompat") for feature in detail.tableFeatures)
            or any(key.startswith("delta.universalFormat.") for key in detail.properties)
        ):
            return "Delta metadata does not match a supported managed replacement"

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
            return "Target did not resolve to a catalog-backed Delta table"
        if catalog_table.isEmpty():
            return "No resolved catalog identifier"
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
            return "Fresh catalog binding, schema or properties do not match the committed version"
        return None
