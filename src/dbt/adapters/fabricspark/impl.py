import os
import re
import uuid
from concurrent.futures import Future
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Dict,
    FrozenSet,
    Iterable,
    List,
    Optional,
    Set,
    Tuple,
    Union,
)

from typing_extensions import TypeAlias

if TYPE_CHECKING:
    # Indirectly imported via agate_helper, which is lazy loaded further downfile.
    # Used by mypy for earlier type hints.
    import agate

from dbt_common.clients.agate_helper import DEFAULT_TYPE_TESTER
from dbt_common.contracts.constraints import ConstraintType
from dbt_common.exceptions import CompilationError, DbtRuntimeError
from dbt_common.utils import AttrDict, executor

from dbt.adapters.base import AdapterConfig, BaseRelation, available
from dbt.adapters.base.impl import ConstraintSupport, catch_as_completed
from dbt.adapters.base.relation import InformationSchema
from dbt.adapters.contracts.relation import RelationConfig, RelationType
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.fabricspark import (
    FabricSparkColumn,
    FabricSparkConnectionManager,
    experimental,
    mlv_api,
    onelake,
)
from dbt.adapters.fabricspark.relation import FabricSparkRelation
from dbt.adapters.fabricspark.session_retry import SessionCancelled
from dbt.adapters.fabricspark.telemetry import adapter_span, measure_adapter_phase
from dbt.adapters.sql import SQLAdapter

logger = AdapterLogger("fabricspark")

GET_COLUMNS_IN_RELATION_RAW_MACRO_NAME = "get_columns_in_relation_raw"
LIST_SCHEMAS_MACRO_NAME = "list_schemas"
LIST_RELATIONS_MACRO_NAME = "list_relations_without_caching"
LIST_RELATIONS_SHOW_TABLES_MACRO_NAME = "list_relations_show_tables_without_caching"
DESCRIBE_TABLE_EXTENDED_MACRO_NAME = "describe_table_extended_without_caching"

KEY_TABLE_OWNER = "Owner"
KEY_TABLE_STATISTICS = "Statistics"

TABLE_OR_VIEW_NOT_FOUND_MESSAGES = (
    "[TABLE_OR_VIEW_NOT_FOUND]",
    "Table or view not found",
    "NoSuchTableException",
)

SKIP_OPTIMIZE_ENV_VAR = "DBT_FABRICSPARK_SKIP_OPTIMIZE"
SCHEMA_EVOLUTION_CONF = "spark.databricks.delta.schema.autoMerge.enabled"
TRUTHY_STRINGS = frozenset({"1", "true", "t", "yes", "y", "on"})
FALSEY_STRINGS = frozenset({"0", "false", "f", "no", "n", "off"})
_GUARDED_TARGET_PART = r"(?:[a-zA-Z0-9_]+|`(?:[^`]|``)+`)"
_GUARDED_TARGET = re.compile(rf"{_GUARDED_TARGET_PART}(?:\.{_GUARDED_TARGET_PART}){{0,2}}")
GUARDED_REFRESH_SUCCESS_OUTCOMES = frozenset(
    {
        "no_pending_deltas",
        "noop_fast_exit",
        "cdf_net_zero_skip",
        "runtime_empty_delta_skip",
        "incremental_executed",
        "correctness_repair_executed",
        "full_refresh_executed",
    }
)

_GUARDED_QUOTED_TARGET_PART = r"`(?:[^`]|``)+`"
_GUARDED_QUOTED_TARGET = re.compile(
    rf"{_GUARDED_QUOTED_TARGET_PART}(?:\.{_GUARDED_QUOTED_TARGET_PART}){{0,2}}"
)
GUARDED_REFRESH_LIFECYCLE_REASONS = frozenset(
    {
        "registration_missing",
        "legacy_identity_missing",
        "query_hash_policy",
        "public_relation_missing",
        "async_unsupported",
    }
)
GUARDED_REFRESH_POLICIES = frozenset({"AUTO", "FULL", "INCREMENTAL", "INCREMENTAL STRICT"})


def _as_bool(value: Any, default: Optional[bool]) -> Optional[bool]:
    """Coerce a Jinja/YAML/env value to a bool, returning ``default`` if absent.

    Jinja hands string values through unconverted, so ``auto_optimize: "false"``
    and ``AUTO_OPTIMIZE=0`` must be read as False rather than as truthy strings.
    Unrecognized strings fall back to ``default`` instead of guessing.
    """
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in TRUTHY_STRINGS:
            return True
        if normalized in FALSEY_STRINGS:
            return False
        return default
    return bool(value)


@dataclass
class FabricSparkConfig(AdapterConfig):
    file_format: str = "parquet"
    location_root: Optional[str] = None
    partition_by: Optional[Union[List[str], str]] = None
    clustered_by: Optional[Union[List[str], str]] = None
    buckets: Optional[int] = None
    options: Optional[Dict[str, str]] = None
    merge_update_columns: Optional[str] = None
    merge_exclude_columns: Optional[str] = None
    skip_matched_step: Optional[bool] = None
    skip_not_matched_step: Optional[bool] = None
    matched_condition: Optional[str] = None
    not_matched_condition: Optional[str] = None
    not_matched_by_source_action: Optional[str] = None
    not_matched_by_source_condition: Optional[str] = None
    target_alias: Optional[str] = None
    source_alias: Optional[str] = None
    merge_with_schema_evolution: Optional[bool] = None
    # Cross-workspace 4-part naming. When set on a model's
    # ``{{ config() }}``, the rendered relation becomes
    # ``\`workspace_name\`.\`database\`.\`schema\`.identifier`` — enabling
    # cross-workspace reads (``SELECT``) and writes (``CREATE TABLE AS
    # SELECT``) against schema-enabled lakehouses in another Fabric workspace.
    # Allowed only when the target *write* lakehouse is schema-enabled; the
    # macro layer raises a parse-time error otherwise. The target schema is
    # auto-created via the standard ``fabricspark__create_schema`` flow for
    # Fabric Livy. Runtime Spark sessions require that schema to exist already.
    workspace_name: Optional[str] = None
    # Opt out of the automatic post-build ``OPTIMIZE`` for a single model.
    # Precedence: DBT_FABRICSPARK_SKIP_OPTIMIZE env var > this key > the
    # profile's ``auto_optimize`` > enabled.
    auto_optimize: Optional[bool] = None
    persist_docs_onelake: bool = False
    tblproperties: Optional[Dict[str, Any]] = None
    cluster_by: Optional[Union[List[str], str]] = None
    output_mode: str = "append"
    on_query_change: str = "fail"


class FabricSparkAdapter(SQLAdapter):
    COLUMN_NAMES = (
        "table_database",
        "table_schema",
        "table_name",
        "table_type",
        "table_comment",
        "table_owner",
        "column_name",
        "column_index",
        "column_type",
        "column_comment",
        "stats:bytes:label",
        "stats:bytes:value",
        "stats:bytes:description",
        "stats:bytes:include",
        "stats:rows:label",
        "stats:rows:value",
        "stats:rows:description",
        "stats:rows:include",
    )
    INFORMATION_COLUMNS_REGEX = re.compile(r"^ \|-- (.*): (.*) \(nullable = (.*)\b", re.MULTILINE)
    INFORMATION_OWNER_REGEX = re.compile(r"^Owner: (.*)$", re.MULTILINE)
    INFORMATION_STATISTICS_REGEX = re.compile(r"^Statistics: (.*)$", re.MULTILINE)

    CONSTRAINT_SUPPORT = {
        ConstraintType.check: ConstraintSupport.NOT_ENFORCED,
        ConstraintType.not_null: ConstraintSupport.NOT_ENFORCED,
        ConstraintType.unique: ConstraintSupport.NOT_ENFORCED,
        ConstraintType.primary_key: ConstraintSupport.NOT_ENFORCED,
        ConstraintType.foreign_key: ConstraintSupport.NOT_ENFORCED,
    }

    Relation: TypeAlias = FabricSparkRelation
    RelationInfo = Tuple[str, str, str]
    Column: TypeAlias = FabricSparkColumn
    ConnectionManager: TypeAlias = FabricSparkConnectionManager
    AdapterSpecificConfigs: TypeAlias = FabricSparkConfig

    @available
    def persist_onelake_descriptions(
        self, relation: FabricSparkRelation, description: Optional[str], columns: dict
    ) -> None:
        descriptions = {
            name: col["description"] for name, col in columns.items() if col.get("description")
        }
        if not description and not descriptions:
            return
        _, metadata = self.execute(f"describe extended {relation}", auto_begin=False, fetch=True)
        provider = next((row[1] for row in metadata.rows if row[0] == "Provider"), None)
        if not provider:
            raise DbtRuntimeError(f"Could not determine table provider for {relation}")
        if provider.lower() == "delta":
            onelake.persist_descriptions(
                self.config.credentials, relation, description or None, descriptions
            )

    @available
    def require_experimental_unstable(self, feature: str) -> None:
        experimental.require_experimental_unstable(self, feature)

    @available
    def execute_streaming_table(self, relation: Any, sql: str) -> Tuple[Any, "agate.Table"]:
        return experimental.execute_streaming_table(self, relation, sql)

    @available
    def measure_materialized_view_phase(self, operation: str, caller) -> str:
        work_class = "lifecycle" if operation == "adapter.hooks" else "metadata"
        with adapter_span(operation, work_class=work_class):
            return caller()

    @available
    def guarded_materialized_view_target(self, sql_target: str) -> Optional[str]:
        if not _GUARDED_TARGET.fullmatch(sql_target):
            return None
        return ".".join(
            part if part.startswith("`") else f"`{part}`"
            for part in re.findall(_GUARDED_TARGET_PART, sql_target)
        )

    @available
    @measure_adapter_phase("adapter.guarded_refresh_capability")
    def supports_guarded_materialized_view_refresh(self) -> bool:
        from dbt.adapters.fabricspark.session import SessionConnectionWrapper

        if not self.is_session_method():
            return False
        wrapper = self.connections.get_thread_connection().handle
        if not isinstance(wrapper, SessionConnectionWrapper):
            return False
        return wrapper.handle.supports_openivm_capability(
            "ensure_refresh_v2", self._discover_openivm_capabilities
        )

    def _discover_openivm_capabilities(self) -> frozenset[str]:
        _, result = self.execute("SET spark.openivm.capabilities", auto_begin=False, fetch=True)
        if (
            result is None
            or tuple(getattr(result, "column_names", ())) != ("key", "value")
            or len(getattr(result, "rows", ())) != 1
        ):
            raise DbtRuntimeError("Could not read the OpenIVM extension capabilities")
        key, value = result.rows[0]
        if key != "spark.openivm.capabilities" or not isinstance(value, str):
            raise DbtRuntimeError("Invalid OpenIVM extension capability response")
        return frozenset(item.strip() for item in value.split(","))

    @available
    def run_guarded_materialized_view_refresh(self, caller) -> str:
        with FabricSparkConnectionManager.no_retry():
            return caller()

    @available
    def materialized_view_was_refreshed(
        self, result: "agate.Table", query_hash: str, expected_target: str
    ) -> bool:
        from agate import Table

        columns = (
            "status",
            "query_hash",
            "target",
            "target_table_id",
            "refresh_id",
            "outcome",
        )
        if (
            not isinstance(result, Table)
            or tuple(result.column_names) not in (columns, (*columns, "reason"))
            or len(result.rows) != 1
        ):
            raise DbtRuntimeError("Guarded materialized view refresh returned an invalid result")
        status, observed_hash, target, table_id, refresh_id, outcome, *reason_column = result.rows[
            0
        ]
        reason = reason_column[0] if reason_column else None
        if observed_hash != query_hash or target != expected_target:
            raise DbtRuntimeError("Guarded materialized view refresh returned an invalid identity")
        proof = (table_id, refresh_id, outcome, reason)
        if status == "absent" and all(value is None for value in proof):
            return False
        if (
            status == "refreshed"
            and all(isinstance(value, str) and value.strip() for value in (table_id, refresh_id))
            and isinstance(outcome, str)
            and outcome in GUARDED_REFRESH_SUCCESS_OUTCOMES
            and (reason is None or (isinstance(reason, str) and reason.strip()))
        ):
            return True
        raise DbtRuntimeError("Guarded materialized view refresh returned an invalid outcome")

    @available
    @measure_adapter_phase("adapter.query_hash")
    def get_materialized_view_query_hash(
        self, relation: BaseRelation, allow_missing_delta: bool = False
    ) -> Optional[str]:
        """Read the target hash, allowing explicit rebuild of a missing Delta target."""
        try:
            _, result = self.execute(
                f"SHOW TBLPROPERTIES {relation} ('dbt.fabricspark.materialized_view.query_hash')",
                auto_begin=False,
                fetch=True,
            )
        except DbtRuntimeError as exc:
            missing_delta = re.match(
                r"(?:(?:Runtime|Database) Error\s+)*\[DELTA_PATH_DOES_NOT_EXIST\]",
                str(exc).lstrip(),
            )
            if not allow_missing_delta or missing_delta is None:
                raise
            logger.warning(
                f"Materialized-view target {relation} has no committed Delta log; "
                "proceeding with the explicitly requested on_query_change='rebuild'."
            )
            return None
        return result.rows[0][1] if len(result.rows) == 1 else None

    @available
    def get_workspace_name_from_config(self, config) -> Optional[str]:
        """Resolve ``workspace_name`` from a model's ``config`` (top-level or
        ``meta.workspace_name``), exposed to macros via ``adapter``.

        dbt-core's Jinja environment is sandboxed and blocks attribute access
        to underscore-prefixed names (e.g. ``config._extra``), so this lookup
        cannot be done safely from within a macro directly -- it must happen
        in Python, where we can inspect ``_extra``/``meta`` without going
        through ``BaseConfig.get()`` (which fires ``GetMetaKeyWarning`` when
        the key is absent from real fields/``_extra`` but present under
        ``meta``, exactly the ``meta.workspace_name`` case this adapter
        supports).
        """
        return FabricSparkRelation._get_workspace_name_from_config(config)

    @available
    def is_lakehouse_schemas_enabled(self) -> bool:
        """Expose lakehouse_schemas_enabled to macros via adapter.

        Uses the class-level flag on FabricSparkRelation which is set during
        connection open. This avoids requiring a thread connection, which
        may not exist during manifest parsing when generate_schema_name
        is called.

        Note: This returns False during manifest parsing (before connection.open).
        The generate_schema_name macro uses a parse-time fallback by comparing
        target.schema != target.lakehouse to infer schema-enabled mode.
        """
        return FabricSparkRelation._schemas_enabled

    @available
    def validate_workspace_name_supported(
        self,
        workspace_name: Optional[str],
        target_database: Optional[str] = None,
        target_schema: Optional[str] = None,
        target_lakehouse: Optional[str] = None,
    ) -> None:
        """Parse-time guard for cross-workspace 4-part naming.

        Raises ``DbtRuntimeError`` when ``workspace_name`` is set but the
        session-bound lakehouse is non-schema-enabled. Fabric Livy only
        supports 4-part naming against schema-enabled lakehouses, and that
        constraint applies symmetrically to both cross-workspace reads
        (``SELECT``) and cross-workspace writes (``CREATE TABLE AS SELECT``).

        Parameters
        ----------
        workspace_name : Optional[str]
            The model's ``workspace_name`` config value (may be None / empty).
        target_database : Optional[str]
            The lakehouse the model writes to (post-resolution by
            ``generate_database_name``). Currently informational.
        target_schema : Optional[str]
            The model's resolved schema (post ``generate_schema_name``).
        target_lakehouse : Optional[str]
            The profile's ``lakehouse`` value (``target.lakehouse``).
        """
        if not workspace_name:
            return

        if FabricSparkRelation._schemas_enabled:
            return

        if target_schema and target_lakehouse and target_schema != target_lakehouse:
            return

        raise DbtRuntimeError(
            "config.workspace_name=" + repr(workspace_name) + " requires a "
            "schema-enabled lakehouse for the model's write target. Fabric "
            "Livy only supports 4-part naming against schema-enabled "
            "lakehouses. Either:\n"
            "  1. Use a schema-enabled lakehouse and set `schema` to a value "
            "different from `lakehouse` in profiles.yml (e.g. schema: dbo); or\n"
            "  2. Remove `workspace_name` from this model's config; or\n"
            "  3. Use a OneLake shortcut to bring the cross-workspace data "
            "into the current workspace.\n"
            "See docs/CROSS_WORKSPACE.md for details."
        )

    @available
    def is_session_method(self) -> bool:
        """Expose the connection method independently from local-mode behavior."""
        credentials = getattr(self.config, "credentials", None)
        return bool(credentials and getattr(credentials, "is_session_method", False))

    @available
    def supports_guarded_materialized_view_eligibility(self) -> bool:
        from dbt.adapters.fabricspark.session import SessionConnectionWrapper

        if not self.is_session_method():
            return False
        wrapper = self.connections.get_thread_connection().handle
        if not isinstance(wrapper, SessionConnectionWrapper):
            return False
        return wrapper.handle.supports_openivm_capability(
            "ensure_refresh_eligibility_v1", self._discover_openivm_capabilities
        )

    @available
    def supports_guarded_materialized_view_refresh_table_id(self) -> bool:
        from dbt.adapters.fabricspark.session import SessionConnectionWrapper

        if not self.is_session_method():
            return False
        wrapper = self.connections.get_thread_connection().handle
        if not isinstance(wrapper, SessionConnectionWrapper):
            return False
        return wrapper.handle.supports_openivm_capability(
            "ensure_refresh_table_id_v1", self._discover_openivm_capabilities
        )

    @available
    def materialized_view_refresh_is_eligible(
        self, result: "agate.Table", query_hash: str, expected_target: str
    ) -> bool:
        from agate import Table

        columns = ("status", "query_hash", "target", "target_table_id", "reason")
        if (
            not isinstance(result, Table)
            or tuple(result.column_names) not in (columns, (*columns, "refresh_policy"))
            or len(result.rows) != 1
        ):
            raise DbtRuntimeError(
                "Materialized view refresh eligibility returned an invalid result"
            )
        if (
            not isinstance(query_hash, str)
            or re.fullmatch(r"[0-9a-f]{32}", query_hash) is None
            or not isinstance(expected_target, str)
            or _GUARDED_QUOTED_TARGET.fullmatch(expected_target) is None
        ):
            raise DbtRuntimeError("Materialized view refresh eligibility has an invalid identity")
        status, observed_hash, target, table_id, reason, *policy_column = result.rows[0]
        policy = policy_column[0] if policy_column else None
        if observed_hash != query_hash or target != expected_target:
            raise DbtRuntimeError(
                "Materialized view refresh eligibility returned an invalid identity"
            )
        valid_registered_policy = not policy_column or (
            isinstance(policy, str) and policy in GUARDED_REFRESH_POLICIES
        )
        if (
            status == "eligible"
            and isinstance(table_id, str)
            and table_id.strip()
            and reason is None
            and valid_registered_policy
        ):
            return True
        if (
            status == "lifecycle_required"
            and table_id is None
            and isinstance(reason, str)
            and reason in GUARDED_REFRESH_LIFECYCLE_REASONS
            and (policy is None if reason == "registration_missing" else valid_registered_policy)
        ):
            return False
        raise DbtRuntimeError(
            "Materialized view refresh eligibility returned an invalid disposition"
        )

    @available
    def materialized_view_refresh_eligible_table_id(
        self, result: "agate.Table", query_hash: str, expected_target: str
    ) -> Optional[str]:
        if not self.materialized_view_refresh_is_eligible(result, query_hash, expected_target):
            return None
        table_id = result.rows[0][3]
        try:
            if str(uuid.UUID(table_id)) != table_id:
                raise ValueError("non-canonical UUID")
        except ValueError as exc:
            raise DbtRuntimeError(
                "Materialized view refresh eligibility returned an invalid Delta table ID"
            ) from exc
        return table_id

    @available
    def load_seed_rows_session(
        self,
        table_name: str,
        agate_table: "agate.Table",
        column_types: List[str],
        max_partitions: int,
    ) -> None:
        """Bulk-load a seed's rows for ``method: session`` in one bounded write.

        The batched ``INSERT ... VALUES`` path (used for ``livy``/``odbc``)
        issues one Spark job per row-chunk; on a large, fixed-executor Fabric
        cluster each chunk's local-data DataFrame silently inherits
        ``sc.defaultParallelism`` in its ``ParallelCollectionRDD``, turning a
        tiny seed's Delta ``AddFile`` stats aggregation into millions of
        tasks (see issue #290). Loading the whole seed as one
        explicitly-partitioned write bounds the partition count regardless of
        cluster size, without mutating any shared SparkContext settings.

        Values are shipped as strings so the actual per-column cast still
        happens in Spark SQL, preserving the same ``cast(? as type)``
        semantics (nulls, decimals, timestamps, escaping) as the batched path.
        """
        from dbt.adapters.fabricspark.session import SessionConnectionWrapper

        conn = self.connections.get_thread_connection()
        wrapper = conn.handle
        if not isinstance(wrapper, SessionConnectionWrapper):
            raise DbtRuntimeError("load_seed_rows_session requires method: session")

        num_rows = len(agate_table.rows)
        num_partitions = max(1, min(num_rows, max_partitions)) if num_rows else 1

        quoted_columns = [f"`{col}`" for col in agate_table.column_names]
        string_schema = ", ".join(f"{col} STRING" for col in quoted_columns)
        cast_exprs = [
            f"CAST({col} AS {col_type}) AS {col}"
            for col, col_type in zip(quoted_columns, column_types)
        ]
        rows = [
            tuple(None if value is None else str(value) for value in row)
            for row in agate_table.rows
        ]

        wrapper.load_seed(
            rows=rows,
            string_schema=string_schema,
            cast_exprs=cast_exprs,
            table_name=table_name,
            num_partitions=num_partitions,
        )

    @available
    def is_local_mode(self) -> bool:
        """Expose local mode flag to macros via adapter.

        Falls back to False if no connection is available (e.g. during parsing).
        """
        try:
            conn = self.connections.get_thread_connection()
            return conn.credentials.is_local_mode
        except Exception:
            return False

    @available
    def should_auto_optimize(
        self,
        auto_optimize: Any = None,
        file_format: Any = None,
        relation_is_delta: Any = None,
    ) -> bool:
        """Resolve whether a post-build ``OPTIMIZE`` should run for this model.

        Non-Delta relations are always skipped. ``relation_is_delta`` alone is
        not a sufficient test: it is False for a table being created for the
        first time without an explicit ``file_format``, and None for ``this`` in
        the incremental materialization. An unset ``file_format`` means Delta,
        because the adapter then emits no ``using`` clause and both Fabric and
        the local Spark install default to the Delta provider.

        Opt-out precedence, highest first:

        1. ``DBT_FABRICSPARK_SKIP_OPTIMIZE`` env var — an unconditional kill
           switch so operators can stop OPTIMIZE without editing any project.
        2. The model's ``config(auto_optimize=...)`` when explicitly set.
        3. The profile's ``auto_optimize``.
        4. Enabled.
        """
        is_delta = file_format is None or file_format == "delta" or bool(relation_is_delta)
        if not is_delta:
            return False

        if _as_bool(os.environ.get(SKIP_OPTIMIZE_ENV_VAR), default=False):
            return False

        resolved = _as_bool(auto_optimize, default=None)
        if resolved is not None:
            return resolved

        creds = getattr(self.config, "credentials", None)
        return bool(_as_bool(getattr(creds, "auto_optimize", None), default=True))

    @available
    def run_optimize(self, sql: str) -> bool:
        """Execute an ``OPTIMIZE`` statement, downgrading failures to a warning.

        File compaction is maintenance, not part of the model's contract, so a
        transient Livy error or a Delta concurrent-modification conflict must
        never fail an otherwise-successful build.  Retries are suppressed for the
        same reason: waiting out ``connect_retries`` backoffs to re-attempt a
        best-effort compaction would cost far more than the compaction is worth.
        """
        try:
            with self.connections.no_retry():
                self.execute(sql, auto_begin=False, fetch=False)
        except Exception as exc:
            logger.warning(f"OPTIMIZE failed and was skipped; the model itself succeeded: {exc}")
            return False
        return True

    def _read_schema_evolution(self) -> str:
        try:
            _, result = self.execute(f"set {SCHEMA_EVOLUTION_CONF}", auto_begin=False, fetch=True)
            for row in result.rows:
                value = str(row[-1]).strip().lower()
                return "true" if value == "true" else "false"
        except Exception as exc:
            logger.debug(f"Could not read {SCHEMA_EVOLUTION_CONF}: {exc}")
        return "false"

    @available
    def set_schema_evolution(self, enabled: bool) -> str:
        """Force the Delta MERGE schema-evolution session conf on or off.

        Returns the value that was in effect beforehand, or an empty string when
        it already matched and nothing was changed.  Livy sessions are reused
        across models and runs, so leaving this conf set would silently apply
        schema evolution to every later MERGE — including snapshot merges, which
        would then absorb dbt's internal staging columns and corrupt the table.
        """
        desired = "true" if enabled else "false"
        previous = self._read_schema_evolution()
        if previous == desired:
            return ""
        self.execute(f"set {SCHEMA_EVOLUTION_CONF} = {desired}", auto_begin=False, fetch=False)
        return previous

    @available
    def restore_schema_evolution(self, previous: str) -> None:
        """Undo a :meth:`set_schema_evolution` call, tolerating a failed statement."""
        if not previous:
            return
        try:
            self.execute(
                f"set {SCHEMA_EVOLUTION_CONF} = {previous}", auto_begin=False, fetch=False
            )
        except Exception as exc:
            logger.warning(f"Could not restore {SCHEMA_EVOLUTION_CONF} to {previous}: {exc}")

    @available
    def mlv_run_on_demand(self, lakehouse_id: Optional[str] = None) -> Dict[str, Any]:
        """Trigger an on-demand MLV lineage refresh via the Fabric REST API.

        Exposed to macros as ``adapter.mlv_run_on_demand()``.
        Raises ``MLVApiError`` (a ``DbtRuntimeError``) on failure, which
        causes the model to fail.
        """
        conn = self.connections.get_thread_connection()
        return mlv_api.run_on_demand_refresh(conn.credentials, lakehouse_id)

    @available
    def mlv_create_or_update_schedule(
        self, schedule_config: Dict[str, Any], lakehouse_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """Create or update an MLV refresh schedule via the Fabric REST API.

        Exposed to macros as ``adapter.mlv_create_or_update_schedule(schedule_config)``.
        Raises ``MLVApiError`` (a ``DbtRuntimeError``) on failure, which
        causes the model to fail.
        """
        conn = self.connections.get_thread_connection()
        return mlv_api.create_or_update_schedule(conn.credentials, schedule_config, lakehouse_id)

    @available
    def mlv_resolve_lakehouse_id(self, lakehouse_name: str) -> str:
        """Resolve a lakehouse name to its ID within the workspace.

        Exposed to macros as ``adapter.mlv_resolve_lakehouse_id(lakehouse_name)``.
        Uses the Fabric REST API with caching to avoid repeated calls.
        Raises ``MLVApiError`` if the lakehouse is not found.
        """
        conn = self.connections.get_thread_connection()
        return mlv_api.resolve_lakehouse_id(conn.credentials, lakehouse_name)

    @available
    def mlv_validate_prerequisites(self) -> None:
        """Validate runtime prerequisites for Materialized Lake View models.

        Reads the cached result from ``check_mlv_prerequisites()`` which
        ran at connection open time. If prerequisites are not met, raises
        ``DbtRuntimeError`` immediately — no SQL is executed first.
        """
        error = FabricSparkConnectionManager.mlv_prereq_error
        if error:
            raise DbtRuntimeError(error)

    @available
    def mlv_validate_delta_sources(self, upstream_relations: List[Dict[str, Any]]) -> None:
        """Validate that all upstream source tables are Delta format.

        Parameters
        ----------
        upstream_relations : list of dict
            Each dict has keys ``database``, ``schema``, ``identifier`` for an
            upstream table.

        Raises ``DbtRuntimeError`` if any source is not a Delta table.
        """
        non_delta = []
        for rel_info in upstream_relations:
            try:
                relation = self.Relation.create(
                    database=rel_info.get("database"),
                    schema=rel_info.get("schema"),
                    identifier=rel_info["identifier"],
                    type=RelationType.Table,
                )
                # Use list_relations to find the relation with metadata
                relations = self.list_relations_without_caching(
                    self.Relation.create(
                        database=rel_info.get("database"),
                        schema=rel_info.get("schema"),
                        identifier=None,
                        type=RelationType.Table,
                    )
                )
                found = False
                for r in relations:
                    if r.identifier == rel_info["identifier"]:
                        if hasattr(r, "is_delta") and not r.is_delta:
                            non_delta.append(str(relation))
                        found = True
                        break
                if not found:
                    logger.warning(
                        f"Could not verify Delta format for {relation} — table not found. "
                        "Proceeding, but MLV creation may fail if the table is not Delta."
                    )
            except Exception as e:
                logger.warning(f"Could not verify Delta format for {rel_info}: {e}")

        if non_delta:
            raise DbtRuntimeError(
                "Materialized Lake Views require all source tables to be Delta format. "
                f"The following tables are NOT Delta: {', '.join(non_delta)}"
            )

    @classmethod
    def date_function(cls) -> str:
        return "current_timestamp()"

    @classmethod
    def convert_text_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return "string"

    @classmethod
    def convert_number_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        import agate

        decimals = agate_table.aggregate(agate.MaxPrecision(col_idx))
        return "double" if decimals else "bigint"

    @classmethod
    def convert_integer_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return "bigint"

    @classmethod
    def convert_date_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return "date"

    @classmethod
    def convert_time_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return "time"

    @classmethod
    def convert_datetime_type(cls, agate_table: "agate.Table", col_idx: int) -> str:
        return "timestamp"

    def quote(self, identifier: str) -> str:
        return "`{}`".format(identifier)

    def _get_relation_information(self, row: "agate.Row") -> RelationInfo:
        """relation info was fetched with SHOW TABLES EXTENDED"""
        try:
            _schema, name, is_temporary, information = row
        except ValueError:
            raise DbtRuntimeError(
                f'Invalid value from "show tables extended ...", got {len(row)} values, expected 4'
            )

        # ``show table extended`` returns session-scoped temporary views alongside
        # real relations. When multiple xdist workers share a single Livy session
        # (tests are sharded across N sessions by worker index), temp views
        # created by one worker's test leak into every other worker's listing
        # for the same session. Surface them as a sentinel that the caller
        # filters out; otherwise ``docs generate`` and other catalog lookups try
        # to describe relations that don't exist in the requested schema.
        if is_temporary:
            return None  # type: ignore[return-value]

        return _schema, name, information

    def _get_relation_information_using_describe(self, row: "agate.Row") -> RelationInfo:
        """Relation info fetched using SHOW TABLES and an auxiliary DESCRIBE statement"""
        try:
            _schema, name, is_temporary = row
        except ValueError:
            raise DbtRuntimeError(
                f'Invalid value from "show tables ...", got {len(row)} values, expected 3'
            )

        # Skip session-scoped temp views — see _get_relation_information.
        if is_temporary:
            return None  # type: ignore[return-value]

        table_name = f"{_schema}.{name}"
        try:
            table_results = self.execute_macro(
                DESCRIBE_TABLE_EXTENDED_MACRO_NAME, kwargs={"table_name": table_name}
            )
        except SessionCancelled:
            raise
        except DbtRuntimeError as e:
            logger.debug(f"Error while retrieving information about {table_name}: {e.msg}")
            table_results = AttrDict()

        information = ""
        for info_row in table_results:
            info_type, info_value, _ = info_row
            if not info_type.startswith("#"):
                information += f"{info_type}: {info_value}\n"

        return _schema, name, information

    def _build_spark_relation_list(
        self,
        row_list: "agate.Table",
        relation_info_func: Callable[["agate.Row"], RelationInfo],
        schema_relation: Optional[BaseRelation] = None,
    ) -> List[BaseRelation]:
        """Aggregate relations with format metadata included."""
        relations = []
        for row in row_list:
            info = relation_info_func(row)
            if info is None:
                # Session-scoped temp views (see _get_relation_information) — skip.
                continue
            _schema, name, information = info

            rel_type: RelationType = (
                RelationType.MaterializedView
                if "Type: MATERIALIZED_LAKE_VIEW" in information
                else RelationType.MaterializedView
                if "Type: MATERIALIZED_VIEW" in information
                else RelationType.View
                if "Type: VIEW" in information
                else RelationType.Table
            )
            is_delta: bool = "Provider: delta" in information
            # Use database/schema from the input relation when available.
            # Schema-enabled lakehouses return a multi-part backtick-quoted
            # namespace that doesn't match the cache key.
            # Workspace propagates from the input relation when set so that
            # cross-workspace listings render 4-part consistently.
            relation: BaseRelation = self.Relation.create(
                database=schema_relation.database if schema_relation else None,
                schema=schema_relation.schema if schema_relation else _schema,
                identifier=name,
                type=rel_type,
                information=information,
                is_delta=is_delta,
                workspace=getattr(schema_relation, "workspace", None) if schema_relation else None,
                _skip_prefix=True,
            )
            # In no_schema mode, filter to only relations matching the active
            # identifier prefix - which presents a similar API as schema.
            active_prefix = self.Relation._identifier_prefix
            if (
                active_prefix
                and relation.identifier
                and not relation.identifier.startswith(active_prefix)
            ):
                continue
            relations.append(relation)

        return relations

    def _catalog_requires_database_scoping(self, schema_relation: BaseRelation) -> bool:
        """Return True when SHOW / DESCRIBE statements must be database-qualified.

        ``FabricSparkRelation`` captures ``include_policy.database`` from the
        class-level ``_schemas_enabled`` flag at instance creation time, and the
        flag only flips to True inside ``connections.open`` after a Fabric REST
        round-trip detects schema support on the session-bound lakehouse. Code
        paths that construct catalog listing relations during manifest parsing
        (e.g. ``_get_cache_schemas`` → ``Relation.create_from``) therefore lock
        in ``database=False`` even when the rest of the run requires three-part
        names. That mismatch is the root cause of issue #209: the rendered
        ``SHOW TABLE EXTENDED IN <schema> LIKE '*'`` runs against the
        session-bound default catalog, returns the wrong lakehouse's tables,
        and the cache stores them under whichever ``schema_relation.database``
        the caller asked about — silently mis-attributing tables across
        lakehouses that share a schema name.

        We treat database qualification as required when either the
        class-level ``_schemas_enabled`` flag is set, the bound credentials
        report schemas-enabled, or the parse-time fallback (``schema !=
        lakehouse``) signals a schema-enabled lakehouse — mirroring the same
        decision rule used by ``generate_schema_name`` in the macro layer.
        """
        if not schema_relation.database:
            return False
        if self.Relation._schemas_enabled:
            return True
        creds = getattr(self.config, "credentials", None)
        if creds is None:
            return False
        if getattr(creds, "lakehouse_schemas_enabled", False):
            return True
        schema = getattr(creds, "schema", None)
        lakehouse = getattr(creds, "lakehouse", None)
        return bool(schema and lakehouse and schema != lakehouse)

    def _database_scoped_schema_relation(self, relation: BaseRelation) -> BaseRelation:
        """Re-include the database on a schema relation that lost it before
        ``connections.open`` set the naming mode, so schema DDL targets the
        intended lakehouse instead of the session-bound one."""
        if not relation.include_policy.database and self._catalog_requires_database_scoping(
            relation
        ):
            return relation.include(database=True)
        return relation

    def create_schema(self, relation: BaseRelation) -> None:
        super().create_schema(self._database_scoped_schema_relation(relation))

    def drop_schema(self, relation: BaseRelation) -> None:
        super().drop_schema(self._database_scoped_schema_relation(relation))

    def list_relations_without_caching(self, schema_relation: BaseRelation) -> List[BaseRelation]:
        """Distinct Spark compute engines may not support the same SQL featureset. Thus, we must
        try different methods to fetch relation information."""

        # Defend against stale ``include_policy`` snapshots: ``schema_relation``
        # may have been constructed during manifest parsing — before
        # ``connections.open`` detected schemas-enabled mode and flipped
        # ``FabricSparkRelation._schemas_enabled`` to True. The include_policy
        # is captured at relation-instantiation time, so a later flip does not
        # update existing relations. Without this guard the rendered SHOW SQL
        # would be database-unqualified and Fabric Spark would resolve it
        # against the session-bound lakehouse — returning tables from the
        # WRONG lakehouse when multiple lakehouses share a schema name and
        # poisoning the relations cache (issue #209).
        if not schema_relation.include_policy.database and self._catalog_requires_database_scoping(
            schema_relation
        ):
            schema_relation = schema_relation.include(database=True)

        # In no_schema mode, use a prefix-specific LIKE pattern so Spark only
        # returns tables belonging to that prefix.
        prefix = self.Relation._identifier_prefix
        if prefix:
            schema_clause = schema_relation.schema
            if schema_relation.include_policy.database and schema_relation.database:
                schema_clause = f"{schema_relation.database}.{schema_clause}"
            # When the relation carries a workspace prefix (cross-workspace
            # listing), prepend it as a backtick-quoted segment so Spark
            # routes the SHOW TABLE EXTENDED to the correct workspace
            # catalog, e.g. workspaces with spaces / mixed case.
            ws = getattr(schema_relation, "workspace", None)
            if ws:
                schema_clause = f"`{ws}`.{schema_clause}"
            sql = f"show table extended in {schema_clause} like '{prefix}*'"
            try:
                _, result = self.execute(sql, auto_begin=False, fetch=True)
                return self._build_spark_relation_list(
                    row_list=result,
                    relation_info_func=self._get_relation_information,
                    schema_relation=schema_relation,
                )
            except SessionCancelled:
                raise
            except DbtRuntimeError as e:
                errmsg = getattr(e, "msg", "")
                if (
                    f"Database '{schema_relation}' not found" in errmsg
                    or "[SCHEMA_NOT_FOUND]" in errmsg
                ):
                    return []
                logger.debug(
                    f"Error while retrieving information about {schema_relation}: {errmsg}"
                )
                return []

        kwargs = {"schema_relation": schema_relation}

        try:
            # Default compute engine behavior: show tables extended
            show_table_extended_rows = self.execute_macro(LIST_RELATIONS_MACRO_NAME, kwargs=kwargs)
            return self._build_spark_relation_list(
                row_list=show_table_extended_rows,
                relation_info_func=self._get_relation_information,
                schema_relation=schema_relation,
            )
        except SessionCancelled:
            raise
        except DbtRuntimeError as e:
            errmsg = getattr(e, "msg", "")
            if (
                f"Database '{schema_relation}' not found" in errmsg
                or "[SCHEMA_NOT_FOUND]" in errmsg
            ):
                return []
            # Iceberg compute engine behavior: show table
            elif "SHOW TABLE EXTENDED is not supported for v2 tables" in errmsg:
                # this happens with spark-iceberg with v2 iceberg tables
                # https://issues.apache.org/jira/browse/SPARK-33393
                try:
                    # Iceberg behavior: 3-row result of relations obtained
                    show_table_rows = self.execute_macro(
                        LIST_RELATIONS_SHOW_TABLES_MACRO_NAME, kwargs=kwargs
                    )
                    return self._build_spark_relation_list(
                        row_list=show_table_rows,
                        relation_info_func=self._get_relation_information_using_describe,
                        schema_relation=schema_relation,
                    )
                except SessionCancelled:
                    raise
                except DbtRuntimeError as e:
                    description = "Error while retrieving information about"
                    logger.debug(f"{description} {schema_relation}: {e.msg}")
                    return []
            else:
                logger.debug(
                    f"Error while retrieving information about {schema_relation}: {errmsg}"
                )
                return []

    @measure_adapter_phase("adapter.relation_lookup")
    def get_relation(self, database: str, schema: str, identifier: str) -> Optional[BaseRelation]:
        if not self.Relation.get_default_include_policy().database:
            database = None  # type: ignore

        # Apply identifier prefix for cache lookup in no_schema mode.
        # Macros pass the model alias (un-prefixed) but the cache stores
        # relations with their physical (prefixed) identifiers.
        prefix = self.Relation._identifier_prefix
        if prefix and identifier and not identifier.startswith(prefix):
            identifier = f"{prefix}{identifier}"

        return super().get_relation(database, schema, identifier)

    def parse_describe_extended(
        self, relation: BaseRelation, raw_rows: AttrDict
    ) -> List[FabricSparkColumn]:
        # Convert the Row to a dict
        dict_rows = [dict(zip(row._keys, row._values)) for row in raw_rows]
        # Find the separator between the rows and the metadata provided
        # by the DESCRIBE TABLE EXTENDED statement
        pos = self.find_table_information_separator(dict_rows)

        # Remove rows that start with a hash, they are comments
        rows = [row for row in raw_rows[0:pos] if not row["col_name"].startswith("#")]
        metadata = {col["col_name"]: col["data_type"] for col in raw_rows[pos + 1 :]}

        raw_table_stats = metadata.get(KEY_TABLE_STATISTICS)
        table_stats = FabricSparkColumn.convert_table_stats(raw_table_stats)
        return [
            FabricSparkColumn(
                table_database=None,
                table_schema=relation.schema,
                table_name=relation.name,
                table_type=relation.type,
                table_owner=str(metadata.get(KEY_TABLE_OWNER)),
                table_stats=table_stats,
                column=column["col_name"],
                column_index=idx,
                dtype=column["data_type"],
            )
            for idx, column in enumerate(rows)
        ]

    @staticmethod
    def find_table_information_separator(rows: List[dict]) -> int:
        pos = 0
        for row in rows:
            if not row["col_name"] or row["col_name"].startswith("#"):
                break
            pos += 1
        return pos

    def get_columns_in_relation(self, relation: BaseRelation) -> List[FabricSparkColumn]:
        from dbt.adapters.contracts.connection import ConnectionState
        from dbt.adapters.fabricspark.session import SessionConnectionWrapper

        columns = []
        # Retry once on transient errors — Fabric Livy sessions can
        # occasionally return errors under concurrent load.
        for attempt in range(2):
            try:
                rows: AttrDict = self.execute_macro(
                    GET_COLUMNS_IN_RELATION_RAW_MACRO_NAME, kwargs={"relation": relation}
                )
                columns = self.parse_describe_extended(relation, rows)
                break
            except SessionCancelled:
                raise
            except DbtRuntimeError as e:
                # spark would throw error when table doesn't exist, where other
                # CDW would just return and empty list, normalizing the behavior here
                errmsg = getattr(e, "msg", "")
                found_msgs = (msg in errmsg for msg in TABLE_OR_VIEW_NOT_FOUND_MESSAGES)
                if any(found_msgs):
                    break
                if attempt == 0 and self.config.credentials.session_statement_retries:
                    import time as _time

                    logger.debug(f"Retrying get_columns_in_relation for {relation}: {errmsg}")
                    connection = (
                        self.connections.get_if_exists() if self.is_session_method() else None
                    )
                    wrapper = (
                        connection.handle
                        if connection is not None and connection.state == ConnectionState.OPEN
                        else None
                    )
                    if isinstance(wrapper, SessionConnectionWrapper):
                        wrapper.handle.wait_for_retry(2)
                    else:
                        _time.sleep(2)
                    continue
                raise e
        return columns

    def parse_columns_from_information(self, relation: BaseRelation) -> List[FabricSparkColumn]:
        if hasattr(relation, "information"):
            information = relation.information or ""
        else:
            information = ""
        owner_match = re.findall(self.INFORMATION_OWNER_REGEX, information)
        owner = owner_match[0] if owner_match else None
        matches = re.finditer(self.INFORMATION_COLUMNS_REGEX, information)
        columns = []
        stats_match = re.findall(self.INFORMATION_STATISTICS_REGEX, information)
        raw_table_stats = stats_match[0] if stats_match else None
        table_stats = FabricSparkColumn.convert_table_stats(raw_table_stats)
        for match_num, match in enumerate(matches):
            column_name, column_type, nullable = match.groups()
            column = FabricSparkColumn(
                table_database=None,
                table_schema=relation.schema,
                table_name=relation.table,
                table_type=relation.type,
                column_index=match_num,
                table_owner=owner,
                column=column_name,
                dtype=column_type,
                table_stats=table_stats,
            )
            columns.append(column)
        return columns

    def _get_columns_for_catalog(self, relation: BaseRelation) -> Iterable[Dict[str, Any]]:
        ws = getattr(relation, "workspace", None)
        if ws:
            ws_q = f"`{ws}`"
            db_q = f"`{relation.database}`" if relation.database else None
            schema_q = f"`{relation.schema}`" if relation.schema else None
            parts = [ws_q]
            if db_q:
                parts.append(db_q)
            if schema_q:
                parts.append(schema_q)
            parts.append(relation.identifier)
            table_name = ".".join(parts)
        elif relation.database:
            table_name = f"{relation.database}.{relation.schema}.{relation.identifier}"
        else:
            table_name = f"{relation.schema}.{relation.identifier}"
        raw_rows = None
        try:
            raw_rows = self.execute_macro(
                DESCRIBE_TABLE_EXTENDED_MACRO_NAME, kwargs={"table_name": table_name}
            )
        except DbtRuntimeError as e:
            logger.debug(f"Error while retrieving information about {table_name}: {e.msg}")
            raise e

        # Not using parsing to extract schema and other properties using describe table extended command
        columns = self.parse_describe_extended(relation, raw_rows)

        # In no_schema mode, strip the identifier prefix from table_name
        # so dbt-core can match catalog rows to manifest nodes.  Manifest
        # nodes use node.alias (un-prefixed model name) as the key, while
        # the physical relation identifier carries the prefix.
        prefix = self.Relation._identifier_prefix

        for column in columns:
            # convert SparkColumns into catalog dicts
            as_dict = column.to_column_dict()
            as_dict["column_name"] = as_dict.pop("column", None)
            as_dict["column_type"] = as_dict.pop("dtype")
            # Must match the database value from generate_database_name (target.lakehouse)
            # so dbt-core can join catalog rows to manifest nodes via CatalogKey.
            as_dict["table_database"] = relation.database or self.config.credentials.lakehouse
            if prefix and as_dict.get("table_name", "").startswith(prefix):
                as_dict["table_name"] = as_dict["table_name"][len(prefix) :]
            yield as_dict

    def get_filtered_catalog(
        self,
        relation_configs,
        used_schemas,
        relations=None,
    ):
        """Override to bypass relation-level filtering in no_schema mode.

        When ``_identifier_prefix`` is active, ``_get_columns_for_catalog``
        strips the prefix from ``table_name`` so dbt-core can match catalog
        rows to manifest nodes (which use the un-prefixed model alias).
        However, the base implementation's relation-map filter uses prefixed
        identifiers from ``Relation.create_from`` — causing a mismatch.

        Bypassing the per-relation filter is safe because
        ``list_relations_without_caching`` already filters by prefix, so the
        catalog only contains the current test class's tables.
        """
        if self.Relation._identifier_prefix:
            return self.get_catalog(relation_configs, used_schemas)
        return super().get_filtered_catalog(relation_configs, used_schemas, relations)

    def get_catalog(
        self,
        relation_configs: Iterable[RelationConfig],
        used_schemas: FrozenSet[Tuple[str, str]],
    ) -> Tuple["agate.Table", List[Exception]]:
        schema_map = self._get_catalog_schemas(relation_configs)

        with executor(self.config) as tpe:
            futures: List[Future["agate.Table"]] = []
            for info, schemas in schema_map.items():
                for schema in schemas:
                    futures.append(
                        tpe.submit_connected(
                            self,
                            schema,
                            self._get_one_catalog,
                            info,
                            [schema],
                            relation_configs,
                        )
                    )
            catalogs, exceptions = catch_as_completed(futures)
        return catalogs, exceptions

    def _get_one_catalog(
        self,
        information_schema: InformationSchema,
        schemas: Set[str],
        used_schemas: FrozenSet[Tuple[str, str]],
    ) -> "agate.Table":
        if len(schemas) != 1:
            raise CompilationError(
                f"Expected only one schema in spark _get_one_catalog, found {schemas}"
            )

        database = information_schema.database
        if not self.Relation.get_default_include_policy().database:
            database = None
        logger.debug(f"database name is {database}")
        schema = list(schemas)[0]

        columns: List[Dict[str, Any]] = []
        for relation in self.list_relations(database, schema):
            # Defensive guard against cache mis-attribution: drop any relation
            # whose database does not match the catalog cell we are iterating
            # for. Without this, a stale cache entry (e.g. populated before
            # schemas-enabled detection finalized — see #209) could cause
            # ``DESCRIBE TABLE`` to run against the wrong lakehouse, surfacing
            # as ``[TABLE_OR_VIEW_NOT_FOUND]`` even though the manifest is
            # correctly resolved.
            if (
                database
                and relation.database
                and relation.database.casefold() != str(database).casefold()
            ):
                logger.debug(
                    f"Skipping relation {relation} during catalog of {database}.{schema}: "
                    f"database mismatch ({relation.database!r} != {database!r})"
                )
                continue
            logger.debug("Getting table schema for relation {}", str(relation))
            columns_to_add = self._get_columns_for_catalog(relation)
            columns.extend(columns_to_add)
        import agate

        return agate.Table.from_object(columns, column_types=DEFAULT_TYPE_TESTER)

    def check_schema_exists(self, database: str, schema: str) -> bool:
        results = self.execute_macro(LIST_SCHEMAS_MACRO_NAME, kwargs={"database": database})

        exists = True if schema in [row[0] for row in results] else False
        return exists

    def get_rows_different_sql(
        self,
        relation_a: BaseRelation,
        relation_b: BaseRelation,
        column_names: Optional[List[str]] = None,
        except_operator: str = "EXCEPT",
    ) -> str:
        """Generate SQL for a query that returns a single row with two
        columns: the number of rows that are different between the two
        relations and the number of mismatched rows.
        """
        # This method only really exists for test reasons.
        names: List[str]
        if column_names is None:
            columns = self.get_columns_in_relation(relation_a)
            names = sorted((self.quote(c.name) for c in columns))
        else:
            names = sorted((self.quote(n) for n in column_names))
        columns_csv = ", ".join(names)

        sql = COLUMNS_EQUAL_SQL.format(
            columns=columns_csv,
            relation_a=str(relation_a),
            relation_b=str(relation_b),
        )

        return sql

    def run_sql_for_tests(self, sql, fetch, conn):
        cursor = conn.handle.cursor()
        try:
            cursor.execute(sql)
            if fetch == "one":
                if hasattr(cursor, "fetchone"):
                    return cursor.fetchone()
                else:
                    return cursor.fetchall()[0]
            elif fetch == "all":
                return cursor.fetchall()
            else:
                return
        except BaseException as e:
            print(sql)
            print(e)
            raise
        finally:
            conn.transaction_open = False

    def standardize_grants_dict(self, grants_table: "agate.Table") -> dict:
        grants_dict: Dict[str, List[str]] = {}
        for row in grants_table:
            grantee = row["Principal"]
            privilege = row["ActionType"]
            object_type = row["ObjectType"]

            # we only want to consider grants on this object
            # (view or table both appear as 'TABLE')
            # and we don't want to consider the OWN privilege
            if object_type == "TABLE" and privilege != "OWN":
                if privilege in grants_dict.keys():
                    grants_dict[privilege].append(grantee)
                else:
                    grants_dict.update({privilege: [grantee]})
        return grants_dict

    def debug_query(self) -> None:
        """Override for DebugTask method"""
        if os.environ.get("FABRIC_SKIP_DEBUG_QUERY"):
            return
        self.execute("select 1 as id")

    @classmethod
    def _get_adapter_specific_run_info(cls, config: RelationConfig) -> Dict[str, Any]:
        table_format: Optional[str] = None
        # Full table_format support within this adapter is coming. Until then, for telemetry,
        # we're relying on table_formats_within_file_formats - a subset of file_format values
        table_formats_within_file_formats = ["delta"]

        if (
            config
            and hasattr(config, "_extra")
            and (file_format := config._extra.get("file_format"))
        ):
            if file_format in table_formats_within_file_formats:
                table_format = file_format

        return {
            "adapter_type": "fabricspark",
            "table_format": table_format,
        }


# spark does something interesting with joins when both tables have the same
# static values for the join condition and complains that the join condition is
# "trivial". Which is true, though it seems like an unreasonable cause for
# failure! It also doesn't like the `from foo, bar` syntax as opposed to
# `from foo cross join bar`.
COLUMNS_EQUAL_SQL = """
with diff_count as (
    SELECT
        1 as id,
        COUNT(*) as num_missing FROM (
            (SELECT {columns} FROM {relation_a} EXCEPT
             SELECT {columns} FROM {relation_b})
             UNION ALL
            (SELECT {columns} FROM {relation_b} EXCEPT
             SELECT {columns} FROM {relation_a})
        ) as a
), table_a as (
    SELECT COUNT(*) as num_rows FROM {relation_a}
), table_b as (
    SELECT COUNT(*) as num_rows FROM {relation_b}
), row_count_diff as (
    select
        1 as id,
        table_a.num_rows - table_b.num_rows as difference
    from table_a
    cross join table_b
)
select
    INT(row_count_diff.difference) as row_count_difference,
    INT(diff_count.num_missing) as num_mismatched
from row_count_diff
cross join diff_count
""".strip()
