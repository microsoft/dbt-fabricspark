from __future__ import annotations

import json
import re
import uuid
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Optional

from dbt.adapters.events.logging import AdapterLogger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = AdapterLogger("Microsoft Fabric-Spark")
RECEIPT_OPTION = "OPTIONS ('userMetadata' '__dbt_fabricspark_delta_receipt__')"
_RTAS = "CREATE OR REPLACE TABLE AS SELECT"
_CLUSTER_TRANSFORM = "org.apache.spark.sql.delta.skipping.clustering.temp.ClusterByTransform"
_FABRIC_CATALOG = {
    "xCatalogMetadataVersion": "202405",
    "xCatalogTableType": "MANAGED",
    "xStorageProvider": "delta",
}
_SAFE_PACKAGES = (
    "org.apache.spark.sql.catalyst.expressions.",
    "org.apache.spark.sql.catalyst.plans.logical.",
    "org.apache.spark.sql.execution.datasources.LogicalRelation",
)
_USER_CODE = re.compile(
    r"\.objects\.|UDF|Reflect|Script|Python|Pandas|Arrow|InR$|ToObject|TypedFilter"
    r"|AppendColumns|MapGroups|CoGroup|MapPartitions|MapElements|WithState"
)


class UnverifiedDeltaWrite(Exception):
    pass


class StaleCatalog(UnverifiedDeltaWrite):
    pass


def _quoted(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def _token() -> str:
    return f"dbt-fabricspark:{uuid.uuid4().hex}"


def _seq(values) -> list:
    return [values.apply(i) for i in range(values.size())]


def _fabric_catalog_fields(bound, fresh, expected: dict) -> dict:
    # Fabric's catalog record carries its own revision, separate from Delta properties.
    keys = (*_FABRIC_CATALOG, "eTag", "lastModifiedTime")
    if not any(k not in expected and (bound.contains(k) or fresh.contains(k)) for k in keys):
        return {}
    if any(
        k in expected
        or not bound.contains(k)
        or not fresh.contains(k)
        or bound.apply(k) != fresh.apply(k)
        for k in keys
    ):
        raise UnverifiedDeltaWrite("Fabric catalog revision changed or could not be verified")
    service = {k: fresh.apply(k) for k in keys}
    if (
        any(service[k] != v for k, v in _FABRIC_CATALOG.items())
        or not re.fullmatch(r"0x[0-9a-fA-F]+", service["eTag"])
        or not re.fullmatch(
            r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z", service["lastModifiedTime"]
        )
    ):
        raise UnverifiedDeltaWrite("Unrecognized Fabric catalog revision metadata")
    return service


@dataclass(frozen=True)
class DeltaReceipt:
    sql: str
    target: str
    partitions: list[str]
    token: Optional[str]
    clustering: list[str] = field(default_factory=list)

    @classmethod
    def prepare(cls, spark: SparkSession, sql: str) -> tuple[str, Optional[DeltaReceipt]]:
        try:
            receipt = cls._parse(spark, sql) if sql.count(RECEIPT_OPTION) == 1 else None
        except Exception as err:
            logger.warning(
                f"Delta replacement is not tagged; ambiguous writes will not retry: {err}"
            )
            receipt = None
        return (receipt.sql, receipt) if receipt else (sql.replace(RECEIPT_OPTION, ""), None)

    @classmethod
    def _parse(cls, spark: SparkSession, sql: str) -> Optional[DeltaReceipt]:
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
        clustering = []
        transforms = plan.partitioning()
        for transform in _seq(transforms):
            if transform.getClass().getName() == _CLUSTER_TRANSFORM:
                columns = _seq(transform.columnNames())
                if transforms.size() != 1 or not columns:
                    return None
                for column in columns:
                    fields = column.fieldNames()
                    if len(fields) != 1:
                        return None
                    clustering.append(fields[0])
            elif transform.name() == "identity":
                references = transform.references()
                if len(references) != 1 or len(fields := references[0].fieldNames()) != 1:
                    return None
                partitions.append(fields[0])
            else:
                return None
        # A session-level userMetadata is kept, so the commit cannot carry a receipt.
        metadata = spark.conf.get("spark.databricks.delta.commitInfo.userMetadata", None)
        token = None if metadata else _token()
        return cls(
            sql.replace(RECEIPT_OPTION, f"OPTIONS ('userMetadata' '{token}')" if token else ""),
            ".".join(_quoted(name) for name in names),
            partitions,
            token,
            clustering,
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

        if self.token is None:
            raise UnverifiedDeltaWrite("Session-level Delta userMetadata replaces the receipt")
        try:
            spark.catalog.refreshTable(self.target)
        except AnalysisException as err:
            if getattr(err, "getCondition", err.getErrorClass)() != "TABLE_OR_VIEW_NOT_FOUND":
                raise
            # A new table is committed before it is registered, at a location the client
            # cannot verify, so absence of a commit cannot be shown.
            raise UnverifiedDeltaWrite(
                "The target is not registered, so a commit to its location cannot be ruled out"
            )
        head = self._head(spark, self.target)
        if head is None or head.userMetadata != self.token:
            if self._versions(spark, self.target):
                raise UnverifiedDeltaWrite("A newer Delta commit follows this replacement")
            return None
        binding, table_id = self._catalog_table(spark)
        location = binding.location().toString()
        # A path literal avoids a second named-table lookup in Fabric's Delta SQL parser.
        detail = spark.sql("DESCRIBE DETAIL {location}", location=location).head()
        if detail is None or not table_id or detail.id != table_id or detail.location != location:
            raise UnverifiedDeltaWrite(
                "Resolved table ID or location does not match the Delta table"
            )
        stale = self._mismatch(spark, head, detail, binding)
        physical = "delta." + _quoted(detail.location)
        if (
            head.operation != _RTAS
            or self._versions(spark, physical) != [head.version]
            or self._head(spark, physical) != head
            or self._head(spark, self.target) != head
        ):
            raise UnverifiedDeltaWrite("The receipt is not the unique latest Delta commit")
        if stale:
            unsafe = self._rerun_risk(spark, detail)
            raise UnverifiedDeltaWrite(f"{stale}; {unsafe}") if unsafe else StaleCatalog(stale)
        return head.version

    def _rerun_risk(self, spark: SparkSession, detail) -> Optional[str]:
        from py4j.protocol import Py4JError

        # A full rerun is only a fresh replacement when the analyzed query, including
        # views and subqueries, cannot read the target or run user code.
        state = spark._jsparkSession.sessionState()
        mode = spark._jvm.org.apache.spark.sql.execution.CommandExecutionMode.ALL()
        query = state.sqlParser().parsePlan(self.sql).query()
        plan = state.executePlan(query, mode).analyzed()
        try:
            classes = set(re.findall(r'"class":"([^"]+)"', plan.toJSON()))
        except Exception:
            return "the query plan could not be inspected"
        if any(not name.startswith(_SAFE_PACKAGES) or _USER_CODE.search(name) for name in classes):
            return "the query may run user code or read an unsupported source"
        plans = [plan] + _seq(plan.subqueriesAll())
        for leaf in (leaf for p in plans for leaf in _seq(p.collectLeaves())):
            if leaf.getClass().getSimpleName() != "LogicalRelation":
                continue
            # Paths can alias the target, so compare the Delta table id of each file source.
            try:
                index = leaf.relation().location()
                paths = [p.toString().rstrip("/") for p in _seq(index.rootPaths())]
                table_id = index.metadata().id()
            except Py4JError:
                return "the query may run user code or read an unsupported source"
            if table_id == detail.id or detail.location.rstrip("/") in paths:
                return "the query reads the target"
        return None

    def _catalog_table(self, spark: SparkSession):
        plan = spark.table(self.target)._jdf.queryExecution().analyzed()
        while plan.getClass().getSimpleName() == "SubqueryAlias":
            plan = plan.child()
        if plan.getClass().getSimpleName() == "LogicalRelation":
            catalog_table = plan.catalogTable()
            table_id = plan.relation().location().metadata().id()
        elif plan.getClass().getSimpleName() == "DataSourceV2Relation":
            catalog_table = plan.table().catalogTable()
            table_id = plan.table().initialSnapshot().metadata().id()
        else:
            raise UnverifiedDeltaWrite("Target did not resolve to a catalog-backed Delta table")
        if catalog_table.isEmpty():
            raise UnverifiedDeltaWrite("No resolved catalog identifier")
        return catalog_table.get(), table_id

    def _mismatch(self, spark: SparkSession, head, detail, binding) -> Optional[str]:
        params = head.operationParameters
        recorded = json.loads(params["properties"])
        physical = dict(detail.properties)
        # Fabric can add the adaptive file-size setting without including it in commitInfo.
        # The full set, including this setting, must still match the external catalog below.
        if "delta.targetFileSize.adaptive" not in recorded:
            physical.pop("delta.targetFileSize.adaptive", None)
        if (
            detail.format != "delta"
            or not detail.id
            or not detail.location
            or params.get("isManaged") != "true"
            or detail.partitionColumns != self.partitions
            or json.loads(params["partitionBy"]) != self.partitions
            or json.loads(params.get("clusterBy", "[]")) != self.clustering
            or detail.asDict().get("clusteringColumns", []) != self.clustering
            or recorded != physical
            or any(feature.startswith("icebergCompat") for feature in detail.tableFeatures)
            or any(key.startswith("delta.universalFormat.") for key in detail.properties)
        ):
            raise UnverifiedDeltaWrite(
                "Delta metadata does not match a supported managed replacement"
            )

        raw = (
            spark._jsparkSession.sessionState().catalog().getTableRawMetadata(binding.identifier())
        )
        if raw.location().toString() != detail.location:
            raise UnverifiedDeltaWrite("Catalog binding changed during receipt verification")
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
        bound, props = binding.properties(), raw.properties()
        if self.clustering:
            key = "clusteringColumns"
            columns = [[column] for column in self.clustering]
            if not all(
                p.contains(key) and json.loads(p.apply(key)) == columns for p in (bound, props)
            ):
                raise UnverifiedDeltaWrite(
                    "Catalog clustering does not match the Delta replacement"
                )
            expected.setdefault(key, props.apply(key))
        expected.update(_fabric_catalog_fields(bound, props, expected))
        catalog_partitions = raw.partitionColumnNames()
        if (
            raw.provider().isEmpty()
            or raw.provider().get().lower() != "delta"
            or raw.tableType().name() != "MANAGED"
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
