from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import agate
import pytest
from dbt_common.exceptions import CompilationError, DbtRuntimeError
from jinja2 import Environment

from dbt.adapters.fabricspark import FabricSparkAdapter
from dbt.adapters.fabricspark.session import SessionConnectionWrapper

QUERY_HASH = "a" * 32
MACRO = (
    Path(__file__).resolve().parents[2]
    / "src/dbt/include/fabricspark/macros/materializations/materialized_view.sql"
)
MISSING_DELTA = "[DELTA_PATH_DOES_NOT_EXIST] /warehouse/mv_example is not a Delta table"


def _materialize(
    *,
    error=None,
    stored_hash=QUERY_HASH,
    policy="rebuild",
    exists=True,
    guarded=False,
    guard_row=None,
    guard_error=None,
    rendered_relation="`analytics`.`dbo`.`mv_example`",
    namespace_statements=None,
):
    """Render the real materialization body with dbt side effects stubbed."""
    relation = MagicMock()
    relation.__str__.return_value = rendered_relation
    relation.render.return_value = rendered_relation
    relation.without_identifier.return_value.render.return_value = rendered_relation.rpartition(
        "."
    )[0]
    relation.incorporate.return_value = relation
    relation.schema = "dbo"
    relation.database = "analytics"
    relation.workspace = None
    adapter = MagicMock(spec=FabricSparkAdapter)
    adapter.measure_materialized_view_phase.side_effect = lambda operation, caller: caller()
    adapter.run_guarded_materialized_view_refresh.side_effect = (
        lambda caller: FabricSparkAdapter.run_guarded_materialized_view_refresh(adapter, caller)
    )
    adapter.connections = MagicMock()
    adapter.is_session_method.return_value = True
    wrapper = MagicMock(spec=SessionConnectionWrapper)
    wrapper.handle = MagicMock()
    wrapper.handle.supports_openivm_capability.side_effect = lambda token, discover: (
        token in discover()
    )
    adapter.connections.get_thread_connection.return_value.handle = wrapper
    adapter.supports_guarded_materialized_view_refresh.side_effect = lambda: (
        FabricSparkAdapter.supports_guarded_materialized_view_refresh(adapter)
    )
    adapter._discover_openivm_capabilities.return_value = frozenset({"ensure_refresh_v2"})
    adapter.guarded_materialized_view_target.side_effect = (
        lambda sql: FabricSparkAdapter.guarded_materialized_view_target(adapter, sql)
    )
    adapter.materialized_view_was_refreshed.side_effect = (
        lambda table, query_hash, expected: FabricSparkAdapter.materialized_view_was_refreshed(
            adapter, table, query_hash, expected
        )
    )
    guard_table = agate.Table(
        [guard_row] if guard_row is not None else [],
        ["status", "query_hash", "target", "target_table_id", "refresh_id", "outcome", "reason"],
        column_types=[agate.Text(null_values=())] * 7,
    )
    rows = [] if stored_hash is None else [["query_hash", stored_hash]]
    adapter.execute.return_value = (None, agate.Table(rows, ["key", "value"]))
    adapter.execute.side_effect = error
    adapter.get_materialized_view_query_hash = MagicMock(
        side_effect=lambda target, **kwargs: FabricSparkAdapter.get_materialized_view_query_hash(
            adapter, target, **kwargs
        )
    )
    ensure_namespace = MagicMock()
    if namespace_statements is not None:

        def record_namespace(name, caller):
            namespace_statements.append(" ".join(caller().split()))
            return ""

        schema_macros = MACRO.parents[1] / "adapters/schema.sql"
        module = (
            Environment(extensions=["jinja2.ext.do"])
            .from_string(schema_macros.read_text())
            .make_module(
                {
                    "adapter": SimpleNamespace(
                        is_session_method=lambda: True, is_lakehouse_schemas_enabled=lambda: True
                    ),
                    "statement": record_namespace,
                }
            )
        )
        ensure_namespace = module.fabricspark__ensure_database_exists

    config = MagicMock()
    config.get.side_effect = lambda key, default=None: {"on_query_change": policy}.get(
        key, default
    )
    statements = []
    results = {}

    def statement(name, fetch_result=False, caller=None):
        sql = " ".join(caller().split())
        if sql.startswith("SHOW TBLPROPERTIES"):
            adapter.execute(sql, auto_begin=False, fetch=True)
        else:
            statements.append(sql)
        if "EXPECT QUERY HASH" in sql:
            assert FabricSparkAdapter.ConnectionManager.retries_disabled()
            if guard_error is not None:
                raise guard_error
            if fetch_result:
                results[name] = SimpleNamespace(table=guard_table)
        return ""

    def compiler_error(message):
        raise CompilationError(message)

    body = (
        MACRO.read_text()
        .split("{% materialization materialized_view, adapter='fabricspark' %}", 1)[1]
        .split("{% endmaterialization %}", 1)[0]
    )
    env = {"DBT_FABRICSPARK_GUARDED_REFRESH": "1"} if guarded else {}
    context = {
        "adapter": adapter,
        "config": config,
        "env_var": env.get,
        "model": {"language": "sql"},
        "flags": SimpleNamespace(FULL_REFRESH=False),
        "should_full_refresh": lambda: False,
        "fabricspark_materialized_view_columns": lambda *args: [],
        "compiled_code": "select id from source_events where action = 'CREATE MATERIALIZED VIEW'",
        "local_md5": lambda code: QUERY_HASH,
        "this": relation,
        "load_cached_relation": lambda target: relation if exists else None,
        "ensure_database_exists": ensure_namespace,
        "run_hooks": lambda *args, **kwargs: "",
        "pre_hooks": [],
        "post_hooks": [],
        "statement": statement,
        "load_result": results.get,
        "exceptions": SimpleNamespace(raise_compiler_error=compiler_error),
        "return": lambda value: "",
    }
    return (
        adapter,
        relation,
        statements,
        lambda: Environment(extensions=["jinja2.ext.do"]).from_string(body).render(context),
    )


@pytest.mark.parametrize(
    ("guarded", "advertised", "use_guarded"),
    [
        (False, "ensure_refresh_v2", False),
        (True, "<undefined>", False),
        (True, "ensure_refresh_v1", False),
        (True, "ensure_refresh_v20", False),
        (True, "other, ensure_refresh_v2", True),
    ],
)
def test_guarded_refresh_requires_explicit_opt_in_and_exact_capability(
    guarded, advertised, use_guarded
):
    target = "`analytics`.`dbo`.`mv_example`"
    adapter, _, statements, run = _materialize(
        guarded=guarded,
        policy="fail",
        guard_row=["refreshed", QUERY_HASH, target, "table", "refresh", "noop_fast_exit", None],
    )
    properties = adapter.execute.return_value
    adapter.execute.side_effect = lambda sql, **kwargs: (
        (None, agate.Table([["spark.openivm.capabilities", advertised]], ["key", "value"]))
        if sql == "SET spark.openivm.capabilities"
        else properties
    )
    adapter._discover_openivm_capabilities.side_effect = lambda: (
        FabricSparkAdapter._discover_openivm_capabilities(adapter)
    )
    run()
    assert len(statements) == 1
    assert ("EXPECT QUERY HASH" in statements[0]) is use_guarded
    assert adapter._discover_openivm_capabilities.call_count == int(guarded)


@pytest.mark.parametrize(
    ("status", "outcome", "reason"),
    [
        ("refreshed", "no_pending_deltas", None),
        ("refreshed", "no_pending_deltas", "policy_full"),
        ("refreshed", "noop_fast_exit", None),
        ("refreshed", "cdf_net_zero_skip", None),
        ("refreshed", "runtime_empty_delta_skip", None),
        ("refreshed", "incremental_executed", None),
        ("refreshed", "correctness_repair_executed", "snapshot_bound_cdf_recompute"),
        ("refreshed", "full_refresh_executed", "policy_full"),
        ("absent", None, None),
    ],
)
def test_guarded_refresh_falls_back_only_on_authoritative_absence(status, outcome, reason):
    refreshed = status == "refreshed"
    proof = ["delta-table-id", "refresh-id", outcome, reason] if refreshed else [None] * 4
    namespace_statements = []
    target = "`Analytics.QA`.`d``bo`.mv_example"
    adapter, _, statements, run = _materialize(
        guarded=True,
        policy="fail",
        rendered_relation=target,
        namespace_statements=namespace_statements,
        guard_row=[status, QUERY_HASH, "`Analytics.QA`.`d``bo`.`mv_example`", *proof],
    )
    run()
    assert namespace_statements == ["create database if not exists `Analytics.QA`.`d``bo`"]
    assert statements[0].startswith(f"REFRESH MATERIALIZED VIEW {target} EXPECT QUERY HASH ")
    if refreshed:
        assert len(statements) == 1
        adapter.get_materialized_view_query_hash.assert_not_called()
    else:
        assert statements[1].startswith(f"CREATE MATERIALIZED VIEW IF NOT EXISTS {target} ")
        assert "where action = 'CREATE MATERIALIZED VIEW'" in statements[1]
        assert statements[2] == f"REFRESH MATERIALIZED VIEW {target}"
        adapter.get_materialized_view_query_hash.assert_called_once()


def test_guarded_refresh_skips_namespace_ddl_for_one_part_target():
    namespace_statements = []
    _, _, statements, run = _materialize(
        guarded=True,
        policy="fail",
        rendered_relation="mv_daily",
        namespace_statements=namespace_statements,
        guard_row=[
            "refreshed",
            QUERY_HASH,
            "`mv_daily`",
            "table",
            "refresh",
            "noop_fast_exit",
            None,
        ],
    )
    run()
    assert namespace_statements == []
    assert statements == [
        f"REFRESH MATERIALIZED VIEW mv_daily EXPECT QUERY HASH '{QUERY_HASH}' IF EXISTS"
    ]


def test_guarded_refresh_engine_and_malformed_proof_errors_never_replay():
    target = "`analytics`.`dbo`.`mv_example`"
    for error, proof in (
        (DbtRuntimeError("hash mismatch"), None),
        (None, ["absent", "wrong_hash", target, None, None, None, None]),
        (None, ["absent", QUERY_HASH, "`dbo`.`mv_example`", None, None, None, None]),
        (None, ["absent", QUERY_HASH, target, "table", None, None, None]),
        (None, ["absent", QUERY_HASH, target, None, None, None, "policy_full"]),
        (None, ["refreshed", QUERY_HASH, target, "  ", "r", "noop_fast_exit", None]),
        (None, ["refreshed", QUERY_HASH, target, "id", "  ", "noop_fast_exit", None]),
        (None, ["refreshed", QUERY_HASH, target, "id", "r", "noop_fast_exit", "  "]),
        (
            None,
            [
                "refreshed",
                QUERY_HASH,
                "`other`.`dbo`.`mv_example`",
                "id",
                "r",
                "noop_fast_exit",
                None,
            ],
        ),
        *(
            (None, ["refreshed", QUERY_HASH, target, "table", "refresh", outcome, None])
            for outcome in ("refresh_failed", "source_versions_already_applied", "unknown")
        ),
    ):
        adapter, _, statements, run = _materialize(
            guarded=True, policy="fail", guard_row=proof, guard_error=error
        )
        with pytest.raises(
            DbtRuntimeError, match="hash mismatch|invalid identity|invalid outcome"
        ):
            run()
        assert len(statements) == 1
        assert "EXPECT QUERY HASH" in statements[0]
        adapter.get_materialized_view_query_hash.assert_not_called()


def test_guarded_refresh_keeps_legacy_for_explicit_rebuild():
    _, _, statements, run = _materialize(guarded=True, policy="rebuild")
    run()
    assert statements == ["REFRESH MATERIALIZED VIEW `analytics`.`dbo`.`mv_example`"]


def test_four_part_target_keeps_legacy_without_a_guard_probe():
    adapter, relation, statements, run = _materialize(
        guarded=True,
        policy="fail",
        rendered_relation="`Workspace One`.`analytics`.`dbo`.mv_example",
    )
    run()
    adapter.supports_guarded_materialized_view_refresh.assert_not_called()
    assert statements == ["REFRESH MATERIALIZED VIEW `Workspace One`.`analytics`.`dbo`.mv_example"]


@pytest.mark.parametrize("nested", [False, True])
def test_missing_delta_rebuilds_cached_target(nested):
    error = DbtRuntimeError(MISSING_DELTA)
    if nested:
        error = DbtRuntimeError(str(error))
    adapter, relation, statements, run = _materialize(error=error)
    with patch("dbt.adapters.fabricspark.impl.logger") as logger:
        run()
    logger.warning.assert_called_once()
    adapter.drop_relation.assert_called_once_with(relation)
    assert len(statements) == 1
    assert statements[0].startswith("CREATE MATERIALIZED VIEW ")
    assert "IF NOT EXISTS" not in statements[0]
    assert QUERY_HASH in statements[0]
    adapter.execute.assert_called_once_with(
        f"SHOW TBLPROPERTIES {relation} ('dbt.fabricspark.materialized_view.query_hash')",
        auto_begin=False,
        fetch=True,
    )


@pytest.mark.parametrize(("policy", "exists"), [("fail", True), ("rebuild", False)])
def test_missing_delta_requires_existing_target_and_explicit_rebuild(policy, exists):
    error = DbtRuntimeError(MISSING_DELTA)
    adapter, _, statements, run = _materialize(error=error, policy=policy, exists=exists)
    with pytest.raises(DbtRuntimeError) as raised:
        run()
    assert raised.value is error
    adapter.drop_relation.assert_not_called()
    assert len(statements) == (0 if exists else 1)


@pytest.mark.parametrize(
    "message",
    [
        "[PERMISSION_DENIED] access denied",
        "[PERMISSION_DENIED] diagnostic mentions [DELTA_PATH_DOES_NOT_EXIST]",
        "[SPARK_JOB_CANCELLED] job cancelled",
        "[TABLE_OR_VIEW_NOT_FOUND] target missing",
        "BlobStorageException: Status code 503 ServerBusy",
        "UnknownHostException: Temporary failure in name resolution",
    ],
)
def test_unrelated_errors_are_not_recovered(message):
    error = DbtRuntimeError(message)
    adapter, _, statements, run = _materialize(error=error)
    with pytest.raises(DbtRuntimeError) as raised:
        run()
    assert raised.value is error
    adapter.drop_relation.assert_not_called()
    assert statements == []


def test_matching_hash_refreshes_without_drop():
    adapter, _, statements, run = _materialize()
    run()
    adapter.drop_relation.assert_not_called()
    assert statements == ["REFRESH MATERIALIZED VIEW `analytics`.`dbo`.`mv_example`"]


def test_changed_managed_hash_uses_materialized_view_drop():
    adapter, _, statements, run = _materialize(stored_hash="b" * 32)
    run()
    adapter.drop_relation.assert_not_called()
    assert statements[0] == "DROP MATERIALIZED VIEW `analytics`.`dbo`.`mv_example`"
    assert statements[1].startswith("CREATE MATERIALIZED VIEW ")


@pytest.mark.parametrize("stored_hash", [None, "missing property"])
def test_unmanaged_target_rebuild_behavior_is_preserved(stored_hash):
    adapter, relation, statements, run = _materialize(stored_hash=stored_hash)
    run()
    adapter.drop_relation.assert_called_once_with(relation)
    assert len(statements) == 1
    assert statements[0].startswith("CREATE MATERIALIZED VIEW ")


def test_changed_hash_still_fails_without_rebuild():
    adapter, _, statements, run = _materialize(stored_hash="b" * 32, policy="fail")
    with pytest.raises(CompilationError, match="SQL changed"):
        run()
    adapter.drop_relation.assert_not_called()
    assert statements == []


def test_new_target_still_creates_then_refreshes():
    adapter, _, statements, run = _materialize(exists=False)
    run()
    adapter.drop_relation.assert_not_called()
    assert statements[0].startswith("CREATE MATERIALIZED VIEW IF NOT EXISTS ")
    assert statements[1].startswith("REFRESH MATERIALIZED VIEW ")


ELIGIBILITY_COLUMNS = (
    "status",
    "query_hash",
    "target",
    "target_table_id",
    "reason",
    "refresh_policy",
)
ELIGIBILITY_TARGET = "`Analytics.QA`.`d``bo`.`mv_example`"
DELTA_TABLE_ID = "79097174-f726-45b5-af69-134c6ba73333"


def _eligibility_result(rows, columns=ELIGIBILITY_COLUMNS):
    return agate.Table(rows, columns, column_types=[agate.Text(null_values=())] * len(columns))


def test_guarded_refresh_retains_legacy_result_contracts():
    target = ELIGIBILITY_TARGET
    proof = agate.Table(
        [["refreshed", QUERY_HASH, target, DELTA_TABLE_ID, "refresh", "incremental_executed"]],
        ["status", "query_hash", "target", "target_table_id", "refresh_id", "outcome"],
    )
    eligibility = _eligibility_result(
        [["eligible", QUERY_HASH, target, DELTA_TABLE_ID, None]], ELIGIBILITY_COLUMNS[:-1]
    )
    adapter = object.__new__(FabricSparkAdapter)
    assert adapter.materialized_view_was_refreshed(proof, QUERY_HASH, target)
    assert (
        adapter.materialized_view_refresh_eligible_table_id(eligibility, QUERY_HASH, target)
        == DELTA_TABLE_ID
    )


@pytest.mark.parametrize(
    ("advertised", "supported"),
    [
        ("<undefined>", False),
        ("ensure_refresh_v2", False),
        ("ensure_refresh_eligibility_v10", False),
        ("ensure_refresh_eligibility_v1", True),
        ("ensure_refresh_v2, ensure_refresh_eligibility_v1", True),
    ],
)
def test_eligibility_capability_requires_its_own_exact_token(advertised, supported):
    adapter = MagicMock(spec=FabricSparkAdapter)
    adapter.execute.return_value = (
        None,
        agate.Table([["spark.openivm.capabilities", advertised]], ["key", "value"]),
    )
    capabilities = FabricSparkAdapter._discover_openivm_capabilities(adapter)
    assert ("ensure_refresh_eligibility_v1" in capabilities) is supported
    adapter.execute.assert_called_once_with(
        "SET spark.openivm.capabilities", auto_begin=False, fetch=True
    )


@pytest.mark.parametrize(
    "result",
    [
        None,
        agate.Table([], ["key", "value"]),
        agate.Table([["unexpected", "ensure_refresh_eligibility_v1"]], ["key", "value"]),
        agate.Table([["spark.openivm.capabilities", None]], ["key", "value"]),
        agate.Table([["spark.openivm.capabilities", "x"]], ["wrong", "value"]),
    ],
)
def test_eligibility_capability_probe_rejects_malformed_results(result):
    adapter = MagicMock(spec=FabricSparkAdapter)
    adapter.execute.return_value = (None, result)
    with pytest.raises(DbtRuntimeError, match="OpenIVM extension capabilit"):
        FabricSparkAdapter._discover_openivm_capabilities(adapter)


def test_eligibility_capability_is_only_available_to_session_connections():
    adapter = MagicMock(spec=FabricSparkAdapter)
    adapter.is_session_method.return_value = True
    adapter.connections = MagicMock()
    adapter.connections.get_thread_connection.return_value.handle = object()
    assert not FabricSparkAdapter.supports_guarded_materialized_view_eligibility(adapter)
    adapter.execute.assert_not_called()
    wrapper = MagicMock(spec=SessionConnectionWrapper)
    wrapper.handle = MagicMock()
    wrapper.handle.supports_openivm_capability.return_value = True
    adapter.connections.get_thread_connection.return_value.handle = wrapper
    assert FabricSparkAdapter.supports_guarded_materialized_view_eligibility(adapter)
    wrapper.handle.supports_openivm_capability.assert_called_once_with(
        "ensure_refresh_eligibility_v1", adapter._discover_openivm_capabilities
    )


@pytest.mark.parametrize(
    ("advertised", "supported"),
    [
        ("<undefined>", False),
        ("ensure_refresh_v2, ensure_refresh_eligibility_v1", False),
        ("ensure_refresh_table_id_v10", False),
        ("ensure_refresh_table_id_v1", True),
        ("ensure_refresh_v2, ensure_refresh_table_id_v1", True),
    ],
)
def test_table_id_capability_requires_its_own_exact_token(advertised, supported):
    adapter = MagicMock(spec=FabricSparkAdapter)
    adapter.execute.return_value = (
        None,
        agate.Table([["spark.openivm.capabilities", advertised]], ["key", "value"]),
    )
    capabilities = FabricSparkAdapter._discover_openivm_capabilities(adapter)
    assert ("ensure_refresh_table_id_v1" in capabilities) is supported
    adapter.execute.assert_called_once_with(
        "SET spark.openivm.capabilities", auto_begin=False, fetch=True
    )


def test_table_id_capability_is_only_available_to_session_connections():
    adapter = MagicMock(spec=FabricSparkAdapter)
    adapter.is_session_method.return_value = True
    adapter.connections = MagicMock()
    adapter.connections.get_thread_connection.return_value.handle = object()
    assert not FabricSparkAdapter.supports_guarded_materialized_view_refresh_table_id(adapter)
    adapter.execute.assert_not_called()
    wrapper = MagicMock(spec=SessionConnectionWrapper)
    wrapper.handle = MagicMock()
    wrapper.handle.supports_openivm_capability.return_value = True
    adapter.connections.get_thread_connection.return_value.handle = wrapper
    assert FabricSparkAdapter.supports_guarded_materialized_view_refresh_table_id(adapter)
    wrapper.handle.supports_openivm_capability.assert_called_once_with(
        "ensure_refresh_table_id_v1", adapter._discover_openivm_capabilities
    )


@pytest.mark.parametrize(
    "supports",
    [
        FabricSparkAdapter.supports_guarded_materialized_view_refresh,
        FabricSparkAdapter.supports_guarded_materialized_view_eligibility,
        FabricSparkAdapter.supports_guarded_materialized_view_refresh_table_id,
    ],
)
def test_livy_openivm_capability_probe_does_not_access_connection(supports):
    adapter = MagicMock(spec=FabricSparkAdapter)
    adapter.is_session_method.return_value = False
    adapter.connections = MagicMock()
    assert supports(adapter) is False
    adapter.connections.get_thread_connection.assert_not_called()


@pytest.mark.parametrize(
    ("status", "table_id", "reason", "policy", "expected"),
    [
        ("eligible", "table-id", None, "AUTO", True),
        ("eligible", "table-id", None, "FULL", True),
        ("lifecycle_required", None, "registration_missing", None, False),
        ("lifecycle_required", None, "legacy_identity_missing", "AUTO", False),
        ("lifecycle_required", None, "query_hash_policy", "INCREMENTAL", False),
        ("lifecycle_required", None, "public_relation_missing", "FULL", False),
        ("lifecycle_required", None, "async_unsupported", "INCREMENTAL STRICT", False),
    ],
)
def test_eligibility_accepts_only_authoritative_dispositions(
    status, table_id, reason, policy, expected
):
    result = _eligibility_result(
        [[status, QUERY_HASH, ELIGIBILITY_TARGET, table_id, reason, policy]]
    )
    assert (
        FabricSparkAdapter.materialized_view_refresh_is_eligible(
            None, result, QUERY_HASH, ELIGIBILITY_TARGET
        )
        is expected
    )


@pytest.mark.parametrize(
    "row",
    [
        ["eligible", QUERY_HASH, ELIGIBILITY_TARGET, None, None, "AUTO"],
        ["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "   ", None, "AUTO"],
        ["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "table-id", "registration_missing", "AUTO"],
        ["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "table-id", None, None],
        ["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "table-id", None, "unknown"],
        [
            "lifecycle_required",
            QUERY_HASH,
            ELIGIBILITY_TARGET,
            "table-id",
            "registration_missing",
            None,
        ],
        ["lifecycle_required", QUERY_HASH, ELIGIBILITY_TARGET, None, None, "AUTO"],
        ["lifecycle_required", QUERY_HASH, ELIGIBILITY_TARGET, None, "unknown", "AUTO"],
        [
            "lifecycle_required",
            QUERY_HASH,
            ELIGIBILITY_TARGET,
            None,
            "registration_missing",
            "AUTO",
        ],
        ["absent", QUERY_HASH, ELIGIBILITY_TARGET, None, None, None],
        ["eligible", "b" * 32, ELIGIBILITY_TARGET, "table-id", None, "AUTO"],
        ["eligible", QUERY_HASH, "`other`.`dbo`.`mv_example`", "table-id", None, "AUTO"],
    ],
)
def test_eligibility_rejects_forged_or_unrecognized_proofs(row):
    with pytest.raises(DbtRuntimeError, match="invalid"):
        FabricSparkAdapter.materialized_view_refresh_is_eligible(
            None, _eligibility_result([row]), QUERY_HASH, ELIGIBILITY_TARGET
        )


@pytest.mark.parametrize(
    ("result", "query_hash", "target"),
    [
        (None, QUERY_HASH, ELIGIBILITY_TARGET),
        (_eligibility_result([]), QUERY_HASH, ELIGIBILITY_TARGET),
        (
            _eligibility_result(
                [["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "id", None, "AUTO"]] * 2
            ),
            QUERY_HASH,
            ELIGIBILITY_TARGET,
        ),
        (
            _eligibility_result(
                [["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "id", None, "AUTO"]],
                ("reason", "query_hash", "target", "target_table_id", "status", "refresh_policy"),
            ),
            QUERY_HASH,
            ELIGIBILITY_TARGET,
        ),
        (
            _eligibility_result(
                [["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "id", None, "AUTO"]]
            ),
            "A" * 32,
            ELIGIBILITY_TARGET,
        ),
        (
            _eligibility_result(
                [["eligible", QUERY_HASH, ELIGIBILITY_TARGET, "id", None, "AUTO"]]
            ),
            QUERY_HASH,
            "analytics.dbo.mv_example",
        ),
    ],
)
def test_eligibility_rejects_invalid_shapes_and_expected_identities(result, query_hash, target):
    with pytest.raises(DbtRuntimeError, match="invalid"):
        FabricSparkAdapter.materialized_view_refresh_is_eligible(None, result, query_hash, target)


def test_eligible_table_id_returns_exact_canonical_uuid():
    result = _eligibility_result(
        [["eligible", QUERY_HASH, ELIGIBILITY_TARGET, DELTA_TABLE_ID, None, "INCREMENTAL STRICT"]]
    )
    assert (
        object.__new__(FabricSparkAdapter).materialized_view_refresh_eligible_table_id(
            result, QUERY_HASH, ELIGIBILITY_TARGET
        )
        == DELTA_TABLE_ID
    )


def test_eligible_table_id_returns_none_for_valid_lifecycle_decline():
    result = _eligibility_result(
        [
            [
                "lifecycle_required",
                QUERY_HASH,
                ELIGIBILITY_TARGET,
                None,
                "registration_missing",
                None,
            ]
        ]
    )
    assert (
        object.__new__(FabricSparkAdapter).materialized_view_refresh_eligible_table_id(
            result, QUERY_HASH, ELIGIBILITY_TARGET
        )
        is None
    )


@pytest.mark.parametrize("table_id", ["not-a-uuid", "79097174-F726-45B5-AF69-134C6BA73333"])
def test_eligible_table_id_rejects_noncanonical_uuid(table_id):
    result = _eligibility_result(
        [["eligible", QUERY_HASH, ELIGIBILITY_TARGET, table_id, None, "AUTO"]]
    )
    with pytest.raises(DbtRuntimeError, match="invalid Delta table ID"):
        object.__new__(FabricSparkAdapter).materialized_view_refresh_eligible_table_id(
            result, QUERY_HASH, ELIGIBILITY_TARGET
        )
