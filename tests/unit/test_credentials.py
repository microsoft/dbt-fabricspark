import threading
from typing import Any

import pytest
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError

from dbt.adapters.fabricspark import FabricSparkCredentials
from dbt.adapters.fabricspark.connections import _is_permanent_error, _is_retryable_error
from dbt.adapters.fabricspark.credentials import DEFAULT_STREAM_STOP_TIMEOUT_SECONDS


def test_credentials_fabric_mode_defaults_schema_to_lakehouse() -> None:
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="tests",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    assert credentials.schema == "tests"


def test_credentials_fabric_mode_default() -> None:
    """Test that Fabric mode is the default and requires workspace/lakehouse IDs."""
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="tests",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    assert credentials.livy_mode == "fabric"
    assert credentials.is_local_mode is False


def test_explicit_shortcut_sources_conflict_only_when_shortcuts_enabled():
    sources = {
        "method": "livy",
        "livy_mode": "local",
        "spark_config": {"name": "test-session"},
        "shortcuts_json_str": "",
        "shortcuts_json_file": "shortcuts.json",
    }
    FabricSparkCredentials(**sources)
    with pytest.raises(
        DbtRuntimeError, match="only one of shortcuts_json_file and shortcuts_json_str"
    ):
        FabricSparkCredentials(create_shortcuts=True, **sources)


def test_credentials_local_mode() -> None:
    """Test local mode credentials without workspace/lakehouse IDs."""
    credentials = FabricSparkCredentials(
        method="livy",
        livy_mode="local",
        livy_url="http://localhost:8998",
        spark_config={"name": "test-session"},
    )
    assert credentials.livy_mode == "local"
    assert credentials.is_local_mode is True
    assert credentials.lakehouse_endpoint == "http://localhost:8998"
    assert credentials.schema == "default"
    assert credentials.database == "default"


def test_credentials_local_mode_custom_url() -> None:
    """Test local mode with custom Livy URL."""
    credentials = FabricSparkCredentials(
        method="livy",
        livy_mode="local",
        livy_url="http://custom-host:9999",
        spark_config={"name": "test-session"},
    )
    assert credentials.lakehouse_endpoint == "http://custom-host:9999"
    assert credentials.schema == "default"
    assert credentials.database == "default"


def test_credentials_fabric_mode_endpoint() -> None:
    """Test Fabric mode generates correct endpoint."""
    credentials = FabricSparkCredentials(
        method="livy",
        livy_mode="fabric",
        authentication="CLI",
        lakehouse="tests",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        endpoint="https://api.fabric.microsoft.com/v1",
        spark_config={"name": "test-session"},
    )
    expected_endpoint = "https://api.fabric.microsoft.com/v1/workspaces/1de8390c-9aca-4790-bee8-72049109c0f4/lakehouses/8c5bc260-bc3a-4898-9ada-01e433d461ba/livyapi/versions/2023-12-01"
    assert credentials.lakehouse_endpoint == expected_endpoint


def test_credentials_fabric_mode_requires_workspaceid() -> None:
    """Test that Fabric mode raises error without workspaceid."""
    with pytest.raises(DbtRuntimeError, match="workspaceid"):
        FabricSparkCredentials(
            method="livy",
            livy_mode="fabric",
            lakehouse="tests",
            lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
            spark_config={"name": "test-session"},
        )


def test_credentials_fabric_mode_requires_lakehouseid() -> None:
    """Test that Fabric mode raises error without lakehouseid."""
    with pytest.raises(DbtRuntimeError, match="lakehouseid"):
        FabricSparkCredentials(
            method="livy",
            livy_mode="fabric",
            lakehouse="tests",
            workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
            spark_config={"name": "test-session"},
        )


def test_credentials_fabric_mode_requires_lakehouse() -> None:
    """Test that Fabric mode raises error without lakehouse."""
    with pytest.raises(DbtRuntimeError, match="lakehouse"):
        FabricSparkCredentials(
            method="livy",
            livy_mode="fabric",
            workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
            lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
            spark_config={"name": "test-session"},
        )


def test_credentials_local_mode_no_workspace_required() -> None:
    """Test that local mode doesn't require workspace/lakehouse IDs."""
    credentials = FabricSparkCredentials(
        method="livy",
        livy_mode="local",
        spark_config={"name": "test-session"},
    )
    assert credentials.workspaceid is None
    assert credentials.lakehouseid is None
    assert credentials.schema == "default"
    assert credentials.database == "default"


def test_credentials_fabric_mode_requires_endpoint() -> None:
    """Test that Fabric mode raises error without endpoint."""
    with pytest.raises(DbtRuntimeError, match="endpoint"):
        FabricSparkCredentials(
            method="livy",
            livy_mode="fabric",
            lakehouse="tests",
            workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
            lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
            endpoint=None,
            spark_config={"name": "test-session"},
        )


def test_credentials_local_mode_no_endpoint_required() -> None:
    """Test that local mode doesn't require endpoint."""
    credentials = FabricSparkCredentials(
        method="livy",
        livy_mode="local",
        endpoint=None,
        spark_config={"name": "test-session"},
    )
    assert credentials.endpoint is None
    assert credentials.schema == "default"
    assert credentials.database == "default"


def test_credentials_type() -> None:
    """Test that type property returns 'fabricspark'."""
    credentials = FabricSparkCredentials(
        method="livy",
        livy_mode="local",
        spark_config={"name": "test-session"},
    )
    assert credentials.type == "fabricspark"


def test_credentials_session_idle_timeout_defaults_to_none() -> None:
    """Default ``session_idle_timeout`` must be falsy.

    A truthy default would inject ``spark.livy.session.idle.timeout`` into
    the Livy session ``conf``, which Fabric treats as session-immutable —
    disqualifying starter-pool matching and forcing on-demand cold start.
    """
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="tests",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    assert not credentials.session_idle_timeout


def test_credentials_database_defaults_to_lakehouse() -> None:
    """Test that database is always derived from lakehouse name."""
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="my_lakehouse",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    assert credentials.database == "my_lakehouse"
    assert credentials.schema == "my_lakehouse"


def test_credentials_custom_schema() -> None:
    """Test that user can provide a custom schema name for schema-enabled lakehouses."""
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="my_lakehouse",
        schema="custom_schema",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    assert credentials.schema == "custom_schema"
    # database is always set to lakehouse name; include_policy controls rendering
    assert credentials.database == "my_lakehouse"


def test_apply_lakehouse_properties_schemas_enabled() -> None:
    """Test that schema-enabled lakehouse allows custom schema."""
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="my_lakehouse",
        schema="custom_schema",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    credentials.apply_lakehouse_properties({"defaultSchema": "dbo", "oneLakeTablesPath": "..."})
    assert credentials.lakehouse_schemas_enabled is True
    assert credentials.schema == "custom_schema"
    assert credentials.database == "my_lakehouse"


def test_apply_lakehouse_properties_schemas_enabled_rejects_default_schema() -> None:
    """Test that schema-enabled lakehouse rejects schema == lakehouse (user must pick a real schema)."""
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="my_lakehouse",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    # schema defaults to lakehouse name — should be rejected for schema-enabled lakehouse
    with pytest.raises(DbtRuntimeError, match="schemas enabled.*schema.*other than"):
        credentials.apply_lakehouse_properties(
            {"defaultSchema": "dbo", "oneLakeTablesPath": "..."}
        )


def test_apply_lakehouse_properties_no_schemas() -> None:
    """Test that non-schema lakehouse sets schema to lakehouse name."""
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="my_lakehouse",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    credentials.apply_lakehouse_properties({"oneLakeTablesPath": "..."})
    assert credentials.lakehouse_schemas_enabled is False
    assert credentials.schema == "my_lakehouse"
    assert credentials.database == "my_lakehouse"


def test_apply_lakehouse_properties_overrides_mismatched_schema() -> None:
    """Test that non-schema lakehouse silently overrides schema to lakehouse name."""
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        lakehouse="my_lakehouse",
        schema="different_name",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        spark_config={"name": "test-session"},
    )
    credentials.apply_lakehouse_properties({"oneLakeTablesPath": "..."})
    assert credentials.schema == "my_lakehouse"


# --- Tests for _is_retryable_error and statement_timeout defaults ---


def test_default_statement_timeout_is_12_hours() -> None:
    """Default statement_timeout should be 43200s (12 hours)."""
    credentials = FabricSparkCredentials(
        method="livy",
        livy_mode="local",
        spark_config={"name": "test-session"},
    )
    assert credentials.statement_timeout == 43200


def test_statement_timeout_error_is_not_retryable() -> None:
    """Client-side statement polling timeouts must NOT be retried.

    Retrying re-submits the SQL while the original statement may still be
    running on the Spark cluster, causing overlapping statements.
    """
    exc = DbtDatabaseError(
        "Timeout (43200s) waiting for statement 42 to complete. "
        "Increase `statement_timeout` in profiles.yml."
    )
    assert _is_retryable_error(exc) == ""


def test_transient_timeout_is_still_retryable() -> None:
    """Generic 'timeout' errors (e.g. HTTP timeouts) should still be retried."""
    exc = DbtDatabaseError("Connection timeout while reaching the server")
    assert _is_retryable_error(exc) != ""


def test_other_retryable_keywords_still_work() -> None:
    """Sanity check that other retryable keywords are unaffected."""
    for keyword in ["throttling", "service busy", "rate limit", "unavailable"]:
        exc = Exception(f"The server returned: {keyword}")
        assert _is_retryable_error(exc) != "", f"Expected '{keyword}' to be retryable"


def test_livy_rejects_session_only_statement_retry_opt_out():
    with pytest.raises(DbtRuntimeError, match="requires method: session"):
        FabricSparkCredentials(session_statement_retries=False, **_base_fabric_kwargs())


@pytest.mark.parametrize("value", ["false", 0])
def test_session_statement_retries_rejects_non_boolean_values(value):
    kwargs = {**_base_fabric_kwargs(), "session_statement_retries": value}
    with pytest.raises(DbtRuntimeError, match="session_statement_retries must be true or false"):
        FabricSparkCredentials(**kwargs)
    with pytest.raises(DbtRuntimeError, match="session_statement_retries must be true or false"):
        FabricSparkCredentials.from_dict(kwargs)


class TestJobRetryFields:
    def test_defaults(self) -> None:
        credentials = FabricSparkCredentials(**_base_fabric_kwargs())
        assert credentials.enable_job_retry is True
        assert credentials.job_retry_on_messages == []
        assert credentials.job_retry_max_attempts == 3
        assert credentials.job_retry_initial_wait_seconds == 30.0
        assert credentials.job_retry_max_wait_seconds == 300.0

    def test_custom_values_and_connection_keys(self) -> None:
        credentials = FabricSparkCredentials(
            enable_job_retry=False,
            job_retry_on_messages=["re:ServerBusy", "Transient"],
            job_retry_max_attempts=5,
            job_retry_initial_wait_seconds=10,
            job_retry_max_wait_seconds=120,
            **_base_fabric_kwargs(),
        )
        assert credentials.enable_job_retry is False
        assert credentials.job_retry_on_messages == ["re:ServerBusy", "Transient"]
        assert credentials.job_retry_max_attempts == 5
        keys = credentials._connection_keys()
        assert "enable_job_retry" in keys
        assert "job_retry_on_messages" in keys
        assert "job_retry_max_attempts" in keys
        assert "job_retry_initial_wait_seconds" in keys
        assert "job_retry_max_wait_seconds" in keys

    @pytest.mark.parametrize(
        "kwargs, message",
        [
            ({"job_retry_max_attempts": 0}, "job_retry_max_attempts"),
            ({"job_retry_initial_wait_seconds": 0}, "job_retry_initial_wait_seconds"),
            ({"job_retry_initial_wait_seconds": float("nan")}, "finite"),
            ({"job_retry_max_wait_seconds": 0}, "job_retry_max_wait_seconds"),
            ({"job_retry_max_wait_seconds": float("inf")}, "finite"),
            (
                {
                    "job_retry_initial_wait_seconds": 20,
                    "job_retry_max_wait_seconds": 10,
                },
                "must be <=",
            ),
            ({"job_retry_on_messages": [""]}, "non-empty"),
            ({"job_retry_on_messages": ["re:["]}, "Invalid"),
            ({"analysis_retry": "true"}, "analysis_retry must be true or false"),
            ({"analysis_retry_max_attempts": 0}, "analysis_retry_max_attempts"),
            ({"catalog_backpressure_min_concurrency": True}, "catalog_backpressure_min"),
            ({"analysis_retry_window_seconds": float("inf")}, "analysis_retry_window"),
            ({"catalog_backpressure_restore_seconds": 0}, "catalog_backpressure_restore"),
        ],
    )
    def test_invalid_values(self, kwargs, message) -> None:
        with pytest.raises(DbtRuntimeError, match=message):
            FabricSparkCredentials(**kwargs, **_base_fabric_kwargs())


class TestStreamStopTimeoutFields:
    def test_default(self) -> None:
        credentials = FabricSparkCredentials(**_base_fabric_kwargs())
        assert credentials.stream_stop_timeout_seconds == DEFAULT_STREAM_STOP_TIMEOUT_SECONDS
        assert DEFAULT_STREAM_STOP_TIMEOUT_SECONDS == 30.0

    @pytest.mark.parametrize("value", [1, 0.25, 30.5, threading.TIMEOUT_MAX])
    def test_custom_values_and_connection_key(self, value: float) -> None:
        credentials = FabricSparkCredentials(
            stream_stop_timeout_seconds=value, **_base_fabric_kwargs()
        )
        assert credentials.stream_stop_timeout_seconds == value
        assert "stream_stop_timeout_seconds" in credentials._connection_keys()

    @pytest.mark.parametrize("from_dict", [False, True], ids=["constructor", "from_dict"])
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(True, id="true"),
            pytest.param(False, id="false"),
            pytest.param(None, id="none"),
            pytest.param("30", id="integer-string"),
            pytest.param("0.25", id="fractional-string"),
            pytest.param("nan", id="nan-string"),
            pytest.param("inf", id="infinity-string"),
            pytest.param("", id="empty-string"),
            pytest.param(0, id="zero-int"),
            pytest.param(0.0, id="zero-float"),
            pytest.param(-1, id="negative-int"),
            pytest.param(-0.25, id="negative-float"),
            pytest.param(float("nan"), id="nan"),
            pytest.param(float("inf"), id="positive-infinity"),
            pytest.param(float("-inf"), id="negative-infinity"),
            pytest.param(threading.TIMEOUT_MAX + 1, id="above-join-limit-float"),
            pytest.param(int(threading.TIMEOUT_MAX) + 1, id="above-join-limit-int"),
            pytest.param(10**1000, id="huge-int"),
        ],
    )
    def test_invalid_values(self, value: Any, from_dict: bool) -> None:
        kwargs = {"stream_stop_timeout_seconds": value, **_base_fabric_kwargs()}
        with pytest.raises(DbtRuntimeError, match="stream_stop_timeout_seconds"):
            if from_dict:
                FabricSparkCredentials.from_dict(kwargs)
            else:
                FabricSparkCredentials(**kwargs)

    @pytest.mark.parametrize("value", [1, 0.25, threading.TIMEOUT_MAX])
    def test_valid_from_dict(self, value: float) -> None:
        credentials = FabricSparkCredentials.from_dict(
            {"stream_stop_timeout_seconds": value, **_base_fabric_kwargs()}
        )
        assert credentials.stream_stop_timeout_seconds == value


# --- Tests for _is_permanent_error (SCHEMA_NOT_FOUND retry-storm regression) ---


def test_schema_not_found_is_permanent_error() -> None:
    """[SCHEMA_NOT_FOUND] must be classified as a permanent error.

    Regression: dbt docs generate fans out catalog queries to foreign source
    schemas. When Spark returns [SCHEMA_NOT_FOUND] and retry_all:true is set,
    the pre-fix adapter retried the query 24 times (~120s per schema) before
    finally returning [].  _is_permanent_error must short-circuit that storm.
    """
    exc = DbtDatabaseError(
        "Error while executing query: [SCHEMA_NOT_FOUND] "
        "The schema `nonexistent_foreign_schema` cannot be found. "
        "Verify the spelling and correctness of the schema and catalog."
    )
    assert _is_permanent_error(exc) is True


def test_table_or_view_not_found_is_permanent_error() -> None:
    """[TABLE_OR_VIEW_NOT_FOUND] must also be classified as permanent."""
    exc = DbtDatabaseError(
        "Error while executing query: [TABLE_OR_VIEW_NOT_FOUND] "
        "The table or view `my_table` cannot be found."
    )
    assert _is_permanent_error(exc) is True


def test_schema_not_found_is_not_retryable() -> None:
    """[SCHEMA_NOT_FOUND] must not match retryable keywords either."""
    exc = DbtDatabaseError(
        "Error while executing query: [SCHEMA_NOT_FOUND] The schema `foo_db` cannot be found."
    )
    assert _is_retryable_error(exc) == ""


def test_transient_error_is_not_permanent() -> None:
    """Regular transient errors must not be falsely classified as permanent."""
    for msg in ["service busy", "throttling", "gateway timeout", "connection reset"]:
        exc = Exception(f"The server returned: {msg}")
        assert _is_permanent_error(exc) is False, f"'{msg}' should not be permanent"


def test_permanent_error_case_insensitive() -> None:
    """_is_permanent_error matching is case-insensitive."""
    exc = DbtRuntimeError(
        "Error while executing query: [schema_not_found] The schema `foo` cannot be found."
    )
    assert _is_permanent_error(exc) is True


# --- Tests for token_credential auth ---


def _base_fabric_kwargs() -> dict:
    return {
        "method": "livy",
        "lakehouse": "tests",
        "workspaceid": "00000000-0000-0000-0000-000000000000",
        "lakehouseid": "00000000-0000-0000-0000-000000000001",
        "spark_config": {"name": "test-session"},
    }


def test_token_credential_requires_credential_class() -> None:
    """authentication=token_credential without credential_class must raise."""
    with pytest.raises(DbtRuntimeError, match="credential_class"):
        FabricSparkCredentials(
            authentication="token_credential",
            **_base_fabric_kwargs(),
        )


def test_token_credential_accepts_dotted_path() -> None:
    credentials = FabricSparkCredentials(
        authentication="token_credential",
        credential_class="my_pkg.auth.ExternalTokenCredential",
        credential_kwargs={"token_url": "https://broker.internal/token", "user_id": "alice"},
        **_base_fabric_kwargs(),
    )
    assert credentials.credential_class == "my_pkg.auth.ExternalTokenCredential"
    assert credentials.credential_kwargs == {
        "token_url": "https://broker.internal/token",
        "user_id": "alice",
    }


def test_token_credential_case_insensitive() -> None:
    """authentication value should be matched case-insensitively."""
    credentials = FabricSparkCredentials(
        authentication="Token_Credential",
        credential_class="my_pkg.auth.Cred",
        **_base_fabric_kwargs(),
    )
    assert credentials.credential_class == "my_pkg.auth.Cred"


def test_credential_class_with_non_token_auth_raises() -> None:
    """credential_class set but authentication != token_credential must raise."""
    with pytest.raises(DbtRuntimeError, match="token_credential"):
        FabricSparkCredentials(
            authentication="CLI",
            credential_class="my_pkg.auth.Cred",
            **_base_fabric_kwargs(),
        )


def test_credential_kwargs_with_non_token_auth_raises() -> None:
    """credential_kwargs set but authentication != token_credential must raise."""
    with pytest.raises(DbtRuntimeError, match="token_credential"):
        FabricSparkCredentials(
            authentication="CLI",
            credential_kwargs={"token_url": "https://x"},
            **_base_fabric_kwargs(),
        )


def test_repr_masks_credential_kwargs_values() -> None:
    """__repr__ must not leak credential_kwargs values (broker URLs, user ids)."""
    # Bind both fixture values to named constants so any future change to
    # the fixture stays in lockstep with the assertions below.
    SECRET_URL = "secret-broker.internal/token"
    SECRET_USER_ID = "user-123"
    credentials = FabricSparkCredentials(
        authentication="token_credential",
        credential_class="my_pkg.auth.Cred",
        # Two value shapes: a URL-like string and a plain scalar. We want
        # both kinds masked so the redaction isn't accidentally only
        # matching things that look like URLs.
        credential_kwargs={"token_url": SECRET_URL, "user_id": SECRET_USER_ID},
        **_base_fabric_kwargs(),
    )
    rendered = repr(credentials)
    # Values must be redacted; keys must still appear so operators can
    # debug shape mismatches.
    assert SECRET_URL not in rendered
    assert SECRET_USER_ID not in rendered
    assert "token_url" in rendered
    assert "user_id" in rendered
    assert "my_pkg.auth.Cred" in rendered


# --- Tests for profile-level workspace_name ---


def test_workspace_name_defaults_to_none() -> None:
    """workspace_name defaults to None when not set in the profile."""
    credentials = FabricSparkCredentials(**_base_fabric_kwargs())
    assert credentials.workspace_name is None


def test_workspace_name_parses_from_profile() -> None:
    """workspace_name is accepted as a profile field."""
    credentials = FabricSparkCredentials(workspace_name="vd-domain-prod", **_base_fabric_kwargs())
    assert credentials.workspace_name == "vd-domain-prod"


def test_workspace_name_in_repr() -> None:
    """workspace_name is visible in repr (it is not sensitive)."""
    credentials = FabricSparkCredentials(workspace_name="my-ws", **_base_fabric_kwargs())
    rendered = repr(credentials)
    assert "my-ws" in rendered


def test_workspace_name_in_connection_keys() -> None:
    """workspace_name appears in _connection_keys() so it is shown in dbt debug."""
    credentials = FabricSparkCredentials(workspace_name="my-ws", **_base_fabric_kwargs())
    assert "workspace_name" in credentials._connection_keys()


def test_apply_lakehouse_properties_warns_on_workspace_name_without_schemas() -> None:
    """When workspace_name is set but the lakehouse is not schema-enabled, a warning is logged."""
    from unittest import mock

    credentials = FabricSparkCredentials(
        workspace_name="vd-domain-prod",
        schema="my_lakehouse",
        **_base_fabric_kwargs(),
    )
    with mock.patch("dbt.adapters.fabricspark.credentials.logger") as mock_logger:
        credentials.apply_lakehouse_properties({"oneLakeTablesPath": "..."})

    assert credentials.lakehouse_schemas_enabled is False
    mock_logger.warning.assert_called_once()
    warning_msg = mock_logger.warning.call_args[0][0]
    assert "workspace_name" in warning_msg
    assert "ignored" in warning_msg


def test_apply_lakehouse_properties_no_warning_when_workspace_name_unset() -> None:
    """No warning is emitted when workspace_name is None (default)."""
    from unittest import mock

    credentials = FabricSparkCredentials(**_base_fabric_kwargs())
    with mock.patch("dbt.adapters.fabricspark.credentials.logger") as mock_logger:
        credentials.apply_lakehouse_properties({"oneLakeTablesPath": "..."})

    mock_logger.warning.assert_not_called()


def test_apply_lakehouse_properties_no_warning_when_schemas_enabled() -> None:
    """No warning when workspace_name is set and schemas ARE enabled."""
    from unittest import mock

    credentials = FabricSparkCredentials(
        workspace_name="vd-domain-prod",
        schema="dbo",
        **_base_fabric_kwargs(),
    )
    with mock.patch("dbt.adapters.fabricspark.credentials.logger") as mock_logger:
        credentials.apply_lakehouse_properties(
            {"defaultSchema": "dbo", "oneLakeTablesPath": "..."}
        )

    assert credentials.lakehouse_schemas_enabled is True
    mock_logger.warning.assert_not_called()


def test_spark_config_in_connection_keys() -> None:
    """spark_config appears in _connection_keys() so dbt debug echoes what was configured."""
    kwargs = _base_fabric_kwargs()
    kwargs["spark_config"] = {"name": "app", "conf": {"spark.dbt.canary": "alive"}}
    credentials = FabricSparkCredentials(**kwargs)
    assert "spark_config" in credentials._connection_keys()


def test_high_concurrency_in_connection_keys() -> None:
    """high_concurrency decides which backend sends spark_config, so dbt debug must show it."""
    credentials = FabricSparkCredentials(**_base_fabric_kwargs())
    assert "high_concurrency" in credentials._connection_keys()


def test_prune_shortcuts_defaults_off_and_parses_profile_value():
    defaults = FabricSparkCredentials(**_base_fabric_kwargs())
    assert defaults.prune_shortcuts is False

    parsed = FabricSparkCredentials.from_dict({"prune_shortcuts": True, **_base_fabric_kwargs()})
    assert parsed.prune_shortcuts is True
