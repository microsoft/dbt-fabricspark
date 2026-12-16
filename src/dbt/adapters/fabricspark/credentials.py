import math
import os
import re
import threading
from dataclasses import dataclass, field
from importlib import import_module
from typing import Any, Dict, Literal, Optional, Tuple
from urllib.parse import urlparse

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.contracts.connection import Credentials
from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("fabricspark")

_UUID_PATTERN = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE
)

_ALLOWED_FABRIC_DOMAINS = [
    r"\.fabric\.microsoft\.com$",
    r"\.pbidedicated\.windows\.net$",
    r"\.analysis\.windows\.net$",
    r"\.microsoftfabric\.com$",
]

# Mode types for Livy connection
LivyMode = Literal["fabric", "local"]

# Default session ID file name
DEFAULT_SESSION_ID_FILENAME = "livy-session-id.txt"
DEFAULT_STREAM_STOP_TIMEOUT_SECONDS = 30.0


def _validate_session_statement_retries(value: Any) -> None:
    if not isinstance(value, bool):
        raise DbtRuntimeError(
            "session_statement_retries must be true or false, not a quoted string or a number"
        )


def _validate_experimental_flag(value: Any) -> None:
    if not isinstance(value, bool):
        raise DbtRuntimeError(
            "enable_experimental_unstable must be a boolean in profiles.yml; "
            "use true or false, not a quoted string or a number."
        )


def _validate_stream_stop_timeout_seconds(value: Any) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or value <= 0
        or value > threading.TIMEOUT_MAX
        or not math.isfinite(value)
    ):
        raise DbtRuntimeError(
            "stream_stop_timeout_seconds must be a finite int or float greater than 0 "
            f"and no greater than threading.TIMEOUT_MAX ({threading.TIMEOUT_MAX})."
        )


def _validate_catalog_resilience(creds: Any) -> None:
    for name in ("analysis_retry", "namespace_cache", "catalog_backpressure"):
        if not isinstance(getattr(creds, name), bool):
            raise DbtRuntimeError(f"{name} must be true or false in profiles.yml")
    for name in ("analysis_retry_max_attempts", "catalog_backpressure_min_concurrency"):
        value = getattr(creds, name)
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise DbtRuntimeError(f"{name} must be an integer >= 1; got {value!r}")
    for name in ("analysis_retry_window_seconds", "catalog_backpressure_restore_seconds"):
        value = getattr(creds, name)
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            or value <= 0
            or value > threading.TIMEOUT_MAX
        ):
            raise DbtRuntimeError(f"{name} must be a finite number > 0; got {value!r}")


@dataclass
class FabricSparkCredentials(Credentials):
    # schema: user-provided from profiles.yml. Defaults to lakehouse name.
    # For schema-enabled lakehouses, user can set this to a specific schema name.
    schema: Optional[str] = None  # type: ignore
    method: str = "livy"
    livy_mode: LivyMode = "fabric"  # "fabric" or "local"
    workspaceid: Optional[str] = None
    # database is internal — always derived from lakehouse name.
    # Not a user input. init=False excludes it from deserialization.
    database: Optional[str] = field(default=None, init=False)  # type: ignore
    lakehouse: Optional[str] = None
    lakehouseid: Optional[str] = None
    endpoint: Optional[str] = "https://api.fabric.microsoft.com/v1"
    livy_url: str = "http://localhost:8998"  # Local Livy URL
    client_id: Optional[str] = None
    client_secret: Optional[str] = None
    tenant_id: Optional[str] = None
    authentication: str = "CLI"
    # Dotted path to a TokenCredential implementation loaded via importlib
    # when authentication='token_credential'.
    credential_class: Optional[str] = None
    credential_kwargs: Dict[str, Any] = field(default_factory=dict)
    connect_retries: int = 1
    connect_timeout: int = 10
    create_shortcuts: Optional[bool] = False
    prune_shortcuts: bool = False
    retry_all: bool = False
    enable_job_retry: bool = True
    job_retry_on_messages: list[str] = field(default_factory=list)
    job_retry_max_attempts: int = 3
    job_retry_initial_wait_seconds: float = 30.0
    job_retry_max_wait_seconds: float = 300.0
    analysis_retry: bool = True
    analysis_retry_max_attempts: int = 8
    analysis_retry_window_seconds: float = 3600.0
    namespace_cache: bool = True
    catalog_backpressure: bool = True
    catalog_backpressure_min_concurrency: int = 16
    catalog_backpressure_restore_seconds: float = 120.0
    shortcuts_json_str: Optional[str] = None
    shortcuts_json_file: Optional[str] = None
    # Auto-detected at connection time via Fabric REST API; not user-configurable.
    # init=False ensures this is never populated from profile YAML.
    lakehouse_schemas_enabled: bool = field(default=False, init=False)
    identifier_prefix: Optional[str] = ""
    accessToken: Optional[str] = None
    spark_config: Dict[str, Any] = field(default_factory=dict)
    stream_stop_timeout_seconds: float = DEFAULT_STREAM_STOP_TIMEOUT_SECONDS
    environmentId: Optional[str] = None
    session_id_file: Optional[str] = None
    reuse_session: bool = False  # When True, Fabric sessions are kept alive and reused across runs
    # Profile-level default workspace for cross-workspace 4-part naming.
    # When set and the target lakehouse is schema-enabled, any relation that
    # does not set ``config(workspace_name=...)`` will be rendered with this
    # workspace as a prefix, producing 4-part names automatically.
    # Ignored (with a warning) when the lakehouse is not schema-enabled.
    # Precedence: model config(workspace_name=...) > profile workspace_name > none.
    workspace_name: Optional[str] = None

    # Opt-in identifier quoting for case-sensitive table names. When True, the
    # adapter backtick-quotes the identifier segment of every relation so Fabric
    # Spark preserves the original casing instead of folding it to lowercase.
    # Requires ``spark.sql.caseSensitive: "true"`` in ``spark_config.conf`` for
    # Spark to resolve the mixed-case identifiers; the connection manager warns
    # when the pairing is missing. Defaults to False (unquoted, lowercase-folded)
    # so existing projects render byte-identical SQL.
    quote_identifiers: bool = False
    # Default ``None`` so the adapter does NOT send
    # ``spark.livy.session.idle.timeout`` in the session ``conf``. Fabric
    # treats that key as session-immutable, so its presence (even when the
    # value matches the pool default) disqualifies starter-pool matching and
    # forces on-demand cold start. Set explicitly (e.g. ``"30m"``) only when
    # the trade-off is acceptable.
    session_idle_timeout: Optional[str] = None

    # High-concurrency Livy. When True (default), each dbt thread acquires
    # its own REPL inside a single underlying Livy session shared via a
    # deterministic sessionTag. Statements from different REPLs execute in
    # parallel inside the Spark application. When False, falls back to the
    # legacy single-session-per-process behaviour where statements queue
    # FIFO inside the default Spark scheduling pool.
    # Has no effect in local mode (livy_mode=local).
    high_concurrency: bool = True

    # Livy session stability settings
    http_timeout: int = 120  # seconds for each HTTP request to Fabric API
    session_start_timeout: int = 600  # max seconds to wait for session start (10 min)
    statement_timeout: int = (
        43200  # max seconds to wait for a statement result (12 hours); 0 = no timeout
    )
    poll_wait: int = 10  # seconds between polls for session start
    poll_statement_wait: float = 0.5  # seconds between polls for statement result

    # Subprocess timeout (seconds) passed to azure-identity's AzureCliCredential
    # when acquiring/refreshing tokens under authentication='CLI'. Defaults to
    # azure-identity's own default (10s). Raise it when high-concurrency builds
    # trigger token-refresh storms that push an `az account get-access-token`
    # invocation past 10s (which otherwise fails with "Failed to invoke the
    # Azure CLI"). No effect for other authentication methods.
    azure_cli_process_timeout: int = 10

    # Run ``OPTIMIZE`` on Delta relations after every ``table``, ``incremental``
    # and ``snapshot`` build. Compacting the small files each write leaves behind
    # is what makes downstream joins fast, and ``OPTIMIZE`` is a cheap no-op when
    # there is nothing to compact. Set to False to disable it project-wide;
    # individual models can override with ``config(auto_optimize=...)`` and the
    # ``DBT_FABRICSPARK_SKIP_OPTIMIZE`` environment variable disables it outright.
    auto_optimize: bool = True
    enable_experimental_unstable: bool = False
    session_statement_retries: bool = True

    def __repr__(self) -> str:
        """Mask sensitive fields in repr to prevent credential leakage in logs/tracebacks."""
        return (
            f"FabricSparkCredentials("
            f"workspaceid={self.workspaceid!r}, "
            f"lakehouseid={self.lakehouseid!r}, "
            f"endpoint={self.endpoint!r}, "
            f"authentication={self.authentication!r}, "
            f"client_id={self.client_id!r}, "
            f"client_secret='***', "
            f"credential_class={self.credential_class!r}, "
            f"credential_kwargs_keys={sorted(map(str, self.credential_kwargs.keys()))!r}, "
            f"workspace_name={self.workspace_name!r}, "
            f"accessToken='***')"
        )

    @classmethod
    def __pre_deserialize__(cls, data: Any) -> Any:
        _validate_experimental_flag(data.get("enable_experimental_unstable", False))
        _validate_session_statement_retries(data.get("session_statement_retries", True))
        _validate_stream_stop_timeout_seconds(
            data.get("stream_stop_timeout_seconds", DEFAULT_STREAM_STOP_TIMEOUT_SECONDS)
        )
        data = super().__pre_deserialize__(data)
        if "lakehouse" not in data:
            data["lakehouse"] = None
        # database is init=False (derived from lakehouse) — strip if someone passes it.
        if "database" in data:
            del data["database"]
        # lakehouse_schemas_enabled is init=False — strip if someone passes it.
        if "lakehouse_schemas_enabled" in data:
            del data["lakehouse_schemas_enabled"]
        return data

    @property
    def is_local_mode(self) -> bool:
        return self.method == "session" or self.livy_mode == "local"

    @property
    def is_session_method(self) -> bool:
        return self.method == "session"

    @property
    def resolved_session_id_file(self) -> str:
        if self.session_id_file:
            return self.session_id_file
        return os.path.join(os.getcwd(), DEFAULT_SESSION_ID_FILENAME)

    @property
    def lakehouse_endpoint(self) -> str:
        if self.is_local_mode:
            return self.livy_url
        return f"{self.endpoint}/workspaces/{self.workspaceid}/lakehouses/{self.lakehouseid}/livyapi/versions/2023-12-01"

    def __post_init__(self) -> None:
        if (
            self.create_shortcuts
            and self.shortcuts_json_file is not None
            and self.shortcuts_json_str is not None
        ):
            raise DbtRuntimeError("Set only one of shortcuts_json_file and shortcuts_json_str")
        _validate_experimental_flag(self.enable_experimental_unstable)
        _validate_session_statement_retries(self.session_statement_retries)
        _validate_stream_stop_timeout_seconds(self.stream_stop_timeout_seconds)
        if self.method is None:
            raise DbtRuntimeError("Must specify `method` in profile")
        if not self.session_statement_retries and not self.is_session_method:
            raise DbtRuntimeError("session_statement_retries: false requires method: session")

        # Fabric-specific validations
        if not self.is_local_mode:
            if self.endpoint is None:
                raise DbtRuntimeError("Must specify `endpoint` in profile for Fabric mode")
            if self.workspaceid is None:
                raise DbtRuntimeError("Must specify `workspaceid` in profile for Fabric mode")
            if self.lakehouseid is None:
                raise DbtRuntimeError("Must specify `lakehouseid` in profile for Fabric mode")
            if self.lakehouse is None:
                raise DbtRuntimeError("Must specify `lakehouse` in profile for Fabric mode")

        # schema defaults to lakehouse name if not provided by user.
        # For schema-enabled lakehouses, user can override this in profiles.yml.
        # For local mode without lakehouse, defaults to "default" (Spark's default database).
        if self.schema is None:
            if self.lakehouse is not None:
                self.schema = self.lakehouse
            elif self.is_local_mode:
                self.schema = "default"

        # database is always set to lakehouse name for relation rendering.
        # In non-schema mode, include_policy.database=False excludes it from SQL.
        # In schema-enabled mode, include_policy.database=True renders three-part names.
        # For local mode without lakehouse, defaults to "default".
        if self.lakehouse is not None:
            self.database = self.lakehouse
        elif self.is_local_mode:
            self.database = "default"

        # Runtime Spark sessions cannot use the Fabric API for schema discovery.
        if self.is_session_method and self.lakehouse:
            self.lakehouse_schemas_enabled = bool(self.schema and self.schema != self.lakehouse)

        # Security validations (Fabric mode only)
        if not self.is_local_mode:
            self._validate_uuid(self.workspaceid, "workspaceid")
            self._validate_uuid(self.lakehouseid, "lakehouseid")
            self._validate_endpoint()

        if not isinstance(self.spark_config, dict):
            raise ValueError("spark_config must be a mapping")

        required_keys = ["name"]
        for key in required_keys:
            if key not in self.spark_config:
                raise ValueError(f"Missing required key: {key}")

        if self.is_session_method:
            conf = self.spark_config.get("conf", {})
            if not isinstance(conf, dict):
                raise ValueError("spark_config.conf must be a mapping for method 'session'")
            self.spark_config = {
                **self.spark_config,
                "conf": {str(key): str(value) for key, value in conf.items()},
            }
            self.spark_config["conf"]["spark.sql.ansi.enabled"] = "false"
            try:
                import_module("pyspark")
            except ImportError as exc:
                raise DbtRuntimeError(
                    "The session connection method requires PySpark. "
                    "Install it with `pip install dbt-fabricspark[spark]` "
                    "or use a runtime that already provides PySpark."
                ) from exc

        # token_credential auth requires a dotted-path credential_class.
        # Conversely, credential_class/credential_kwargs are only valid with
        # authentication=token_credential — fail fast on mis-wired profiles.
        is_token_credential_auth = (
            isinstance(self.authentication, str)
            and self.authentication.lower() == "token_credential"
        )
        if is_token_credential_auth and not self.credential_class:
            raise DbtRuntimeError(
                "authentication='token_credential' requires `credential_class` "
                "(dotted path to an azure.core.credentials.TokenCredential)."
            )
        if not is_token_credential_auth and (self.credential_class or self.credential_kwargs):
            raise DbtRuntimeError(
                "`credential_class` and `credential_kwargs` are only valid when "
                "authentication='token_credential'."
            )

        if self.job_retry_max_attempts < 1:
            raise DbtRuntimeError(
                f"job_retry_max_attempts must be >= 1; got {self.job_retry_max_attempts}"
            )
        if (
            not math.isfinite(self.job_retry_initial_wait_seconds)
            or self.job_retry_initial_wait_seconds <= 0
        ):
            raise DbtRuntimeError(
                "job_retry_initial_wait_seconds must be finite and > 0; "
                f"got {self.job_retry_initial_wait_seconds}"
            )
        if (
            not math.isfinite(self.job_retry_max_wait_seconds)
            or self.job_retry_max_wait_seconds <= 0
        ):
            raise DbtRuntimeError(
                "job_retry_max_wait_seconds must be finite and > 0; "
                f"got {self.job_retry_max_wait_seconds}"
            )
        if self.job_retry_initial_wait_seconds > self.job_retry_max_wait_seconds:
            raise DbtRuntimeError(
                "job_retry_initial_wait_seconds must be <= "
                "job_retry_max_wait_seconds; "
                f"got {self.job_retry_initial_wait_seconds} > "
                f"{self.job_retry_max_wait_seconds}"
            )
        for entry in self.job_retry_on_messages:
            if not isinstance(entry, str) or not entry:
                raise DbtRuntimeError(
                    f"job_retry_on_messages entries must be non-empty strings; got {entry!r}"
                )
            if entry.startswith("re:"):
                try:
                    re.compile(entry[3:])
                except re.error as exc:
                    raise DbtRuntimeError(
                        f"Invalid job_retry_on_messages regex {entry!r}: {exc}"
                    ) from exc
        _validate_catalog_resilience(self)

    def apply_lakehouse_properties(self, lakehouse_properties: dict) -> None:
        """Apply lakehouse properties after fetching them from the Fabric REST API.

        Detects whether the lakehouse has schemas enabled by checking for the
        ``defaultSchema`` property in the API response.

        For schema-enabled lakehouses:
          - schema can differ from lakehouse (user picks a custom schema name)
        For non-schema lakehouses:
          - schema must equal lakehouse name
        """
        self.lakehouse_schemas_enabled = "defaultSchema" in lakehouse_properties
        logger.debug(f"Lakehouse schemas enabled: {self.lakehouse_schemas_enabled}")

        if not self.lakehouse_schemas_enabled and self.workspace_name:
            logger.warning(
                f"profile workspace_name={self.workspace_name!r} is set but the lakehouse "
                f"'{self.lakehouse}' does not have schemas enabled — workspace_name will be "
                f"ignored. Enable schemas on the lakehouse or remove workspace_name from the "
                f"profile to suppress this warning."
            )

        if self.lakehouse_schemas_enabled:
            if (
                self.schema is not None
                and self.lakehouse is not None
                and self.schema == self.lakehouse
            ):
                raise DbtRuntimeError(
                    f"Lakehouse '{self.lakehouse}' has schemas enabled. "
                    f"Please set `schema` in profiles.yml to a schema name other than "
                    f"the lakehouse name (e.g. 'dbo')."
                )
        else:
            if (
                self.schema is not None
                and self.lakehouse is not None
                and self.schema != self.lakehouse
            ):
                logger.debug(
                    f"Non-schema lakehouse: overriding schema '{self.schema}' "
                    f"to lakehouse name '{self.lakehouse}'"
                )
                self.schema = self.lakehouse

    @property
    def type(self) -> str:
        return "fabricspark"

    @property
    def unique_field(self) -> str:
        if self.is_session_method:
            return f"session:{self.spark_config['name']}"
        if self.is_local_mode:
            return self.livy_url
        return self.lakehouseid

    def _validate_endpoint(self) -> None:
        """Validate the endpoint uses HTTPS and points to a known Fabric domain."""
        if not self.endpoint:
            raise DbtRuntimeError("Must specify `endpoint` in profile")

        parsed = urlparse(self.endpoint)
        if parsed.scheme != "https":
            raise DbtRuntimeError(f"endpoint must use HTTPS, got: {self.endpoint}")

        hostname = parsed.hostname or ""
        is_known_domain = any(re.search(pattern, hostname) for pattern in _ALLOWED_FABRIC_DOMAINS)
        if not is_known_domain:
            logger.warning(
                f"Security warning: endpoint '{self.endpoint}' does not match any known "
                f"Microsoft Fabric domain ({', '.join(_ALLOWED_FABRIC_DOMAINS)}). "
                f"Bearer tokens will be sent to this host. "
                f"Ensure this is a trusted endpoint."
            )

    def _validate_uuid(self, value: Optional[str], field_name: str) -> None:
        """Validate that a field value is a proper UUID to prevent path traversal."""
        if value is not None and value != "" and not _UUID_PATTERN.match(value):
            raise DbtRuntimeError(
                f"{field_name} must be a valid UUID (got: {value!r}). "
                f"Check your profiles.yml configuration."
            )

    def _connection_keys(self) -> Tuple[str, ...]:
        # Intentionally excludes client_secret, accessToken, tenant_id
        return (
            "workspaceid",
            "lakehouseid",
            "lakehouse",
            "endpoint",
            "schema",
            "workspace_name",
            "quote_identifiers",
            "auto_optimize",
            "session_statement_retries",
            "enable_job_retry",
            "job_retry_on_messages",
            "job_retry_max_attempts",
            "job_retry_initial_wait_seconds",
            "job_retry_max_wait_seconds",
            "analysis_retry",
            "analysis_retry_max_attempts",
            "analysis_retry_window_seconds",
            "namespace_cache",
            "catalog_backpressure",
            "catalog_backpressure_min_concurrency",
            "catalog_backpressure_restore_seconds",
            "enable_experimental_unstable",
            "high_concurrency",
            "spark_config",
            "stream_stop_timeout_seconds",
        )
