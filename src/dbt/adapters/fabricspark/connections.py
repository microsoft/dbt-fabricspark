import os
import threading
import time
from abc import ABC, abstractmethod
from contextlib import contextmanager, nullcontext
from typing import (
    Any,
    Generator,
    Iterable,
    List,
    Optional,
    Sequence,
    Tuple,
    Type,
    Union,
)

from dbt_common.dataclass_schema import StrEnum
from dbt_common.events.functions import fire_event
from dbt_common.exceptions import DbtConfigError, DbtRuntimeError
from dbt_common.utils.encoding import DECIMALS

from dbt.adapters.contracts.connection import (
    AdapterResponse,
    Connection,
    ConnectionState,
)
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.events.types import AdapterEventDebug, ConnectionUsed, SQLQuery, SQLQueryStatus
from dbt.adapters.exceptions import FailedToConnectError
from dbt.adapters.fabricspark.catalog_pressure import (
    CatalogBackpressure,
    NamespaceCache,
    is_namespace_ensure,
)
from dbt.adapters.fabricspark.concurrent_livy import (
    HighConcurrencyConnectionWrapper,
    HighConcurrencyReplPool,
    HighConcurrencySessionManager,
)
from dbt.adapters.fabricspark.delta_receipt import RECEIPT_OPTION, DeltaReceipt
from dbt.adapters.fabricspark.livysession import (
    LivySessionConnectionWrapper,
    LivySessionManager,
    get_lakehouse_properties,
)
from dbt.adapters.fabricspark.message_retry import MessageRetryPolicy
from dbt.adapters.fabricspark.relation import FabricSparkRelation
from dbt.adapters.fabricspark.session_retry import SessionCancelled, initial_catalog_lookup
from dbt.adapters.fabricspark.telemetry import adapter_span, measure_adapter_phase
from dbt.adapters.sql import SQLConnectionManager

logger = AdapterLogger("Microsoft Fabric-Spark")
for logger_name in [
    "fabricspark.connector",
    "Microsoft Fabric-Spark.connector",
]:
    logger.debug(f"Setting {logger_name} to DEBUG")
    logger.set_adapter_dependency_log_level(logger_name, "DEBUG")

NUMBERS = DECIMALS + (int, float)


def warn_if_quote_identifiers_without_case_sensitivity(creds) -> None:
    """Warn when ``quote_identifiers`` is on but Spark case sensitivity is off.

    Backtick-quoting preserves identifier casing in the emitted SQL, but Fabric
    Spark still folds identifiers to lowercase at resolution time unless
    ``spark.sql.caseSensitive`` is ``"true"`` in the session ``conf``. Both are
    required together for case-sensitive table names to round-trip.
    """
    if not creds.quote_identifiers:
        return
    case_sensitive = str(creds.spark_config.get("conf", {}).get("spark.sql.caseSensitive"))
    if case_sensitive.lower() != "true":
        logger.warning(
            "quote_identifiers is enabled but spark_config.conf['spark.sql.caseSensitive'] "
            "is not 'true'. Backtick-quoted identifiers preserve casing in the emitted SQL, "
            "but Spark will still fold them unless case-sensitive resolution is enabled. Set "
            'spark_config.conf: { "spark.sql.caseSensitive": "true" } in your profile.'
        )


def render_spark_type(type_code: Any) -> str:
    """Render a Spark JSON schema type as its SQL DDL string.

    Livy reports primitive column types as plain strings (``"string"``,
    ``"decimal(10,2)"``) but complex ones as nested dicts, e.g.
    ``{"type": "array", "elementType": "string", "containsNull": True}``.
    Rendering the whole structure rather than just the top-level kind keeps
    model contracts honest — ``array<string>`` and ``array<int>`` must not
    compare equal.
    """
    if isinstance(type_code, str):
        return type_code
    if not isinstance(type_code, dict):
        return str(type_code)

    kind = type_code.get("type")
    if kind == "array":
        return f"array<{render_spark_type(type_code.get('elementType'))}>"
    if kind == "map":
        key = render_spark_type(type_code.get("keyType"))
        value = render_spark_type(type_code.get("valueType"))
        return f"map<{key},{value}>"
    if kind == "struct":
        fields = type_code.get("fields") or []
        rendered = ",".join(
            f"{field.get('name')}:{render_spark_type(field.get('type'))}"
            for field in fields
            if isinstance(field, dict)
        )
        return f"struct<{rendered}>"
    if isinstance(kind, str):
        return kind
    return str(type_code)


class FabricSparkConnectionMethod(StrEnum):
    LIVY = "livy"
    SESSION = "session"


class FabricSparkConnectionWrapper(ABC):
    @abstractmethod
    def cursor(self) -> "FabricSparkConnectionWrapper":
        pass

    @abstractmethod
    def cancel(self) -> None:
        pass

    @abstractmethod
    def close(self) -> None:
        pass

    @abstractmethod
    def rollback(self) -> None:
        pass

    @abstractmethod
    def fetchall(self) -> Optional[List]:
        pass

    @abstractmethod
    def execute(self, sql: str, bindings: Optional[List[Any]] = None) -> None:
        pass

    @property
    @abstractmethod
    def description(
        self,
    ) -> Sequence[
        Tuple[str, Any, Optional[int], Optional[int], Optional[int], Optional[int], bool]
    ]:
        pass


class FabricSparkConnectionManager(SQLConnectionManager):
    TYPE = "fabricspark"

    connection_managers = {}
    _hc_pools = {}
    _manager_lock = threading.RLock()
    spark_version = None
    mlv_prereq_error: Optional[str] = None

    # Best-effort maintenance statements must never enter the retry loop: with
    # ``retry_all`` a single failure would otherwise stall the run for
    # ``connect_retries`` × 60 s before the caller can decide to ignore it.
    _no_retry_state = threading.local()

    def __init__(self, profile, mp_context) -> None:
        super().__init__(profile, mp_context)
        self._credentials_key = id(profile.credentials)
        self._hc_pool: Optional[HighConcurrencyReplPool] = None

        creds = profile.credentials
        self._job_retry_policy = MessageRetryPolicy.for_job_retry(creds)
        self._namespace_cache = NamespaceCache() if creds.namespace_cache else None
        self._backpressure = (
            CatalogBackpressure(
                profile.threads,
                creds.catalog_backpressure_min_concurrency,
                creds.catalog_backpressure_restore_seconds,
            )
            if creds.catalog_backpressure
            else None
        )
        if (
            creds.method == FabricSparkConnectionMethod.LIVY
            and creds.high_concurrency
            and not creds.is_local_mode
        ):
            with self._manager_lock:
                entry = self._hc_pools.get(self._credentials_key)
                if entry is None:
                    pool = HighConcurrencyReplPool(max_size=profile.threads)
                    self._hc_pools[self._credentials_key] = (creds, pool)
                else:
                    registered_credentials, pool = entry
                    if registered_credentials is not creds:
                        raise DbtRuntimeError("HC REPL pool credentials identity collision")
                    if pool.max_size != profile.threads:
                        raise DbtRuntimeError(
                            "Cannot change the HC REPL pool size for an active adapter profile"
                        )
                self._hc_pool = pool

    @classmethod
    @contextmanager
    def no_retry(cls) -> Generator[None, None, None]:
        previous = getattr(cls._no_retry_state, "enabled", False)
        cls._no_retry_state.enabled = True
        try:
            yield
        finally:
            cls._no_retry_state.enabled = previous

    @classmethod
    def retries_disabled(cls) -> bool:
        return getattr(cls._no_retry_state, "enabled", False)

    @contextmanager
    def exception_handler(self, sql: str) -> Generator[None, None, None]:
        try:
            yield
        except SessionCancelled:
            raise
        except Exception as exc:
            logger.debug("Error while running:\n{}".format(sql))
            logger.debug(exc)
            if len(exc.args) == 0:
                raise

            raise DbtRuntimeError(str(exc))

    def cancel(self, connection: Connection) -> None:
        connection.handle.cancel()

    @classmethod
    def get_response(cls, cursor: Any) -> AdapterResponse:
        # https://github.com/dbt-labs/dbt-spark/issues/142
        message = "OK"
        return AdapterResponse(_message=message)

    # No transactions on Spark....
    def add_begin_query(self, *args: Any, **kwargs: Any) -> None:
        logger.debug("NotImplemented: add_begin_query")

    def add_commit_query(self, *args: Any, **kwargs: Any) -> None:
        logger.debug("NotImplemented: add_commit_query")

    def commit(self, *args: Any, **kwargs: Any) -> None:
        logger.debug("NotImplemented: commit")

    def rollback(self, *args: Any, **kwargs: Any) -> None:
        logger.debug("NotImplemented: rollback")

    @classmethod
    def validate_creds(cls, creds: Any, required: Iterable[str]) -> None:
        method = creds.method

        for key in required:
            if not hasattr(creds, key):
                raise DbtConfigError(
                    "The config '{}' is required when using the {} method"
                    " to connect to Spark".format(key, method)
                )

    @classmethod
    @measure_adapter_phase("adapter.connection", work_class="lifecycle")
    def open(cls, connection: Connection) -> Connection:
        if connection.state == ConnectionState.OPEN:
            logger.debug("Connection is already open, skipping open.")
            return connection

        creds = connection.credentials
        exc = None
        handle: FabricSparkConnectionWrapper = None

        # Fetch lakehouse properties and detect schema support (Fabric mode only).
        if not creds.is_local_mode:
            lakehouse_props = get_lakehouse_properties(creds)
            creds.apply_lakehouse_properties(lakehouse_props)

        # Set the adapter-wide naming mode: all relations render uniformly as
        # either two-part (schema.table) or three-part (lakehouse.schema.table).
        FabricSparkRelation._schemas_enabled = creds.lakehouse_schemas_enabled
        FabricSparkRelation._identifier_prefix = (
            creds.identifier_prefix if not creds.lakehouse_schemas_enabled else ""
        )
        FabricSparkRelation._quote_identifiers = creds.quote_identifiers
        warn_if_quote_identifiers_without_case_sensitivity(creds)

        for i in range(1 + creds.connect_retries):
            try:
                if creds.method == FabricSparkConnectionMethod.LIVY:
                    thread_id = cls.get_thread_identifier()
                    use_hc = creds.high_concurrency and not creds.is_local_mode
                    manager_key = (id(creds), thread_id)
                    with cls._manager_lock:
                        if manager_key not in cls.connection_managers:
                            if use_hc:
                                pool_entry = cls._hc_pools.get(id(creds))
                                if pool_entry is None or pool_entry[0] is not creds:
                                    raise DbtRuntimeError(
                                        "HC REPL pool was not configured by the connection manager"
                                    )
                                manager = HighConcurrencySessionManager(pool_entry[1])
                            else:
                                manager = LivySessionManager()
                            cls.connection_managers[manager_key] = manager
                        manager = cls.connection_managers[manager_key]

                    raw_handle = manager.connect(creds)
                    handle = (
                        HighConcurrencyConnectionWrapper(raw_handle)
                        if use_hc
                        else LivySessionConnectionWrapper(raw_handle)
                    )
                    connection.state = ConnectionState.OPEN

                elif creds.method == FabricSparkConnectionMethod.SESSION:
                    from dbt.adapters.fabricspark.session import (
                        SessionConnection,
                        SessionConnectionWrapper,
                    )

                    handle = SessionConnectionWrapper(
                        SessionConnection(spark_config=creds.spark_config),
                        stream_stop_timeout_seconds=creds.stream_stop_timeout_seconds,
                    )
                    connection.state = ConnectionState.OPEN

                else:
                    raise DbtConfigError(f"invalid credential method: {creds.method}")
                break
            except Exception as e:
                exc = e
                if isinstance(e, EOFError):
                    # The user almost certainly has invalid credentials.
                    # Perhaps a token expired, or something
                    msg = "Failed to connect"
                    if creds.token is not None:
                        msg += ", is your token valid?"
                    raise FailedToConnectError(msg) from e
                retryable_message = _is_retryable_error(e)
                if retryable_message and creds.connect_retries > 0:
                    msg = (
                        f"Warning: {retryable_message}\n\tRetrying in "
                        f"{creds.connect_timeout} seconds "
                        f"({i} of {creds.connect_retries})"
                    )
                    logger.warning(msg)
                    with adapter_span("adapter.retry_wait", work_class="wait"):
                        time.sleep(creds.connect_timeout)
                elif creds.retry_all and creds.connect_retries > 0:
                    msg = (
                        f"Warning: {str(exc) or 'No message'}, "
                        f"retrying due to 'retry_all' configuration "
                        f"set to true.\n\tRetrying in "
                        f"{creds.connect_timeout} seconds "
                        f"({i} of {creds.connect_retries})"
                    )
                    logger.warning(msg)
                    with adapter_span("adapter.retry_wait", work_class="wait"):
                        time.sleep(creds.connect_timeout)
                else:
                    if creds.method == FabricSparkConnectionMethod.SESSION:
                        raise FailedToConnectError(
                            f"failed to create local Spark session: {e}"
                        ) from e
                    raise FailedToConnectError(
                        f"failed to connect: {str(e)}. If the error did not help, common reasons for errors: \n1. Invalid/expired credentials (if using CLI authentication, re-run `az login` in your terminal) \n2. Invalid endpoint \n3. Invalid workspaceid or lakehouseid (do you have the correct permissions?) \n4. Invalid or non-existent shortcuts json path, or improperly formatted shortcuts"
                    ) from e
        else:
            raise exc  # type: ignore

        connection.handle = handle
        connection.state = ConnectionState.OPEN

        # Cache the Spark version for downstream checks (e.g. MLV runtime requirement).
        cls.fetch_spark_version(connection)

        # Eagerly validate MLV prerequisites and cache the result.
        # Logs a warning immediately so it's visible before any model runs.
        cls.check_mlv_prerequisites(connection)

        return connection

    def release(self) -> None:
        connection = self.get_if_exists()
        if connection is None:
            return
        creds = connection.credentials
        if (
            creds.method == FabricSparkConnectionMethod.LIVY
            and creds.high_concurrency
            and not creds.is_local_mode
        ):
            super().release()

    def cleanup_all(self) -> None:
        """Clean up connection manager references only.

        Does NOT call super().cleanup_all() because that clears
        thread_connections, which breaks subsequent dbt invocations
        within the same process (e.g. seed → run → show in tests).
        Connections must persist because the Livy session is shared.
        Sessions are deleted on process exit via an atexit handler
        registered in LivySessionManager.

        HC connections return their REPL leases when dbt releases each
        connection. Cleanup closes any outstanding HC handles, disconnects
        their managers, and then either deletes or retains the pool's idle
        sessions according to ``reuse_session``.
        """
        creds = self.profile.credentials
        use_hc = (
            creds.method == FabricSparkConnectionMethod.LIVY
            and creds.high_concurrency
            and not creds.is_local_mode
        )

        if use_hc:
            for connection in self.thread_connections.values():
                if connection.credentials is creds and connection.state == ConnectionState.OPEN:
                    self.close(connection)
        elif creds.method == FabricSparkConnectionMethod.SESSION:
            from dbt.adapters.fabricspark.session import SessionConnectionWrapper

            for connection in self.thread_connections.values():
                if connection.credentials is creds and connection.state == ConnectionState.OPEN:
                    wrapper = connection.handle
                    if (
                        isinstance(wrapper, SessionConnectionWrapper)
                        and wrapper.handle.is_cancelled
                    ):
                        self.close(connection)

        with self._manager_lock:
            managers = [
                manager
                for key, manager in list(self.connection_managers.items())
                if key[0] == self._credentials_key
            ]
            for key in [
                key for key in self.connection_managers if key[0] == self._credentials_key
            ]:
                del self.connection_managers[key]

        for manager in managers:
            try:
                manager.disconnect()
            except Exception as ex:
                logger.debug(f"connection manager disconnect raised: {ex}")

        if self._hc_pool is not None:
            self._hc_pool.cleanup(delete_sessions=not creds.reuse_session)

    @classmethod
    def close(cls, connection) -> None:
        try:
            # if the connection is in closed or init, there's nothing to do
            if connection.state in {ConnectionState.CLOSED, ConnectionState.INIT}:
                return connection

            connection = super().close(connection)
            return connection
        except Exception as err:
            logger.debug(f"Error closing connection {err}")

    @classmethod
    def data_type_code_to_name(cls, type_code: Union[type, str, dict]) -> str:  # type: ignore
        """
        :param Union[type, str, dict] type_code: The sql to execute.
            * type_code is a python type (!) in pyodbc https://github.com/mkleehammer/pyodbc/wiki/Cursor#description, a string for primitive spark types, and a nested dict for complex spark types (array/map/struct).
            * ignoring the type annotation on the signature for this adapter instead of updating the base class because this feels like a really special case.
        :return: stringified the cursor type_code
        :rtype: str
        """
        if isinstance(type_code, str):
            return type_code
        if isinstance(type_code, dict):
            return render_spark_type(type_code)
        return type_code.__name__.upper()

    @classmethod
    def fetch_spark_version(cls, connection) -> None:
        if FabricSparkConnectionManager.spark_version:
            return FabricSparkConnectionManager.spark_version

        # Fast path: honor a pre-populated DBT_SPARK_VERSION (set by the test
        # orchestrator or CI). This avoids a 10–20 s probe round-trip per process.
        env_version = os.environ.get("DBT_SPARK_VERSION")
        if env_version:
            FabricSparkConnectionManager.spark_version = env_version
            logger.debug(f"Using pre-populated Spark version: {env_version}")
            return

        try:
            sql = "SELECT split(version(), ' ')[0] as version"
            cursor = connection.handle.cursor()
            cursor.execute(sql)
            res = cursor.fetchall()
            FabricSparkConnectionManager.spark_version = res[0][0]

        except Exception as ex:
            # we couldn't get the spark warehouse version, default to version 2
            logger.debug(f"Cannot get spark version, defaulting to version 2. Error: {ex}")
            FabricSparkConnectionManager.spark_version = "2"

        os.environ["DBT_SPARK_VERSION"] = FabricSparkConnectionManager.spark_version
        logger.debug(f"SPARK VERSION {os.getenv('DBT_SPARK_VERSION')}")

    MLV_MIN_SPARK_VERSION = "3.5"

    @classmethod
    def check_mlv_prerequisites(cls, connection) -> None:
        """Validate MLV prerequisites at connection open time and cache the result.

        If prerequisites are not met, stores the error message in
        ``cls.mlv_prereq_error`` and logs a warning. Does NOT raise —
        non-MLV models should not be affected. The MLV materialization
        reads the cached error and fails instantly.
        """
        creds = connection.credentials

        # 1. Local mode
        if creds.is_local_mode:
            cls.mlv_prereq_error = (
                "Materialized Lake Views require Fabric Runtime 1.3+. "
                "Local mode (Docker Spark) does not support MLV."
            )
            logger.debug(f"MLV prerequisite not met: {cls.mlv_prereq_error}")
            return

        # 2. Spark version
        spark_version = cls.spark_version or ""
        if spark_version:
            try:
                major_minor = ".".join(spark_version.split(".")[:2])
                if tuple(int(x) for x in major_minor.split(".")) < tuple(
                    int(x) for x in cls.MLV_MIN_SPARK_VERSION.split(".")
                ):
                    cls.mlv_prereq_error = (
                        f"Materialized Lake Views require Fabric Runtime 1.3+ "
                        f"(Apache Spark >= {cls.MLV_MIN_SPARK_VERSION}). "
                        f"Detected Spark version: {spark_version}."
                    )
                    logger.warning(f"MLV prerequisite not met: {cls.mlv_prereq_error}")
                    return
            except Exception:
                logger.warning(
                    f"Could not parse Spark version '{spark_version}' for MLV check. "
                    f"MLV models may fail at runtime."
                )

        # 3. Schema-enabled lakehouse
        if not creds.lakehouse_schemas_enabled:
            cls.mlv_prereq_error = (
                "Materialized Lake Views require a schema-enabled lakehouse. "
                "The target lakehouse does not have schemas enabled."
            )
            logger.debug(f"MLV prerequisite not met: {cls.mlv_prereq_error}")
            return

        # All checks passed
        cls.mlv_prereq_error = None
        logger.debug("MLV prerequisites validated successfully at connection open.")

    def add_query(
        self,
        sql: str,
        auto_begin: bool = True,
        bindings: Optional[Any] = None,
        abridge_sql_log: bool = False,
        retryable_exceptions: Tuple[Type[Exception], ...] = tuple(),
        retry_limit: int = 2,
    ) -> Tuple[Connection, Any]:
        """
        Retry function encapsulated here to avoid commitment to some
        user-facing interface.
        """

        def _execute_query_with_retry(
            cursor: Any,
            sql: str,
            bindings: Optional[Any],
            retryable_exceptions: Tuple[Type[Exception], ...],
        ):
            attempt = 1
            generic_attempt_limit = (connection.credentials.connect_retries or 2) + 1
            is_session = connection.credentials.method == FabricSparkConnectionMethod.SESSION
            backpressure = getattr(self, "_backpressure", None)
            deadline = None
            receipt = None
            last_error = None
            receipt_requested = is_session and RECEIPT_OPTION in sql
            if receipt_requested:
                if bindings:
                    raise DbtRuntimeError(
                        "Cannot prepare a Delta replacement receipt with bindings"
                    )
                sql, receipt = DeltaReceipt.prepare(cursor.handle._spark_session, sql)

            def submit(statement: str, statement_bindings: Optional[Any]) -> bool:
                with backpressure.permit() if backpressure else nullcontext():
                    if deadline is not None and time.monotonic() > deadline:
                        return False
                    cursor.execute(statement, statement_bindings)
                    if backpressure:
                        backpressure.succeeded()
                return True

            while True:
                try:
                    if not submit(sql, bindings):
                        break
                    return
                except Exception as e:
                    last_error = e
                    if isinstance(e, SessionCancelled) or self.retries_disabled():
                        raise

                    message = str(e).lower()
                    is_statement_timeout = (
                        "increase `statement_timeout` in profiles.yml" in message
                    )
                    is_permanent = _is_permanent_error(e)
                    job_retry_match = (
                        None if is_statement_timeout or is_permanent else retry_policy.matches(e)
                    )

                    is_type_retryable = (
                        isinstance(e, retryable_exceptions) if retryable_exceptions else False
                    )
                    retryable_message = _is_retryable_error(e)
                    is_retry_all_fallback = (
                        job_retry_match is None
                        and not is_type_retryable
                        and not retryable_message
                        and getattr(connection.credentials, "retry_all", False)
                        and not is_statement_timeout
                        and not is_permanent
                    )

                    if job_retry_match is not None:
                        attempt_limit = retry_policy.max_retries + 1
                        backoff = retry_policy.delay_for_attempt
                        retry_reason = f"job_retry:{job_retry_match}"
                    elif is_type_retryable or retryable_message or is_retry_all_fallback:
                        attempt_limit = generic_attempt_limit
                        backoff = _generic_backoff
                        retry_reason = (
                            "retry_all"
                            if is_retry_all_fallback
                            else ("retryable_type" if is_type_retryable else "retryable_message")
                        )
                    else:
                        raise

                    pre_write = is_namespace_ensure(sql) or (
                        is_session and initial_catalog_lookup(e)
                    )
                    pre_write_budget = pre_write and not is_retry_all_fallback
                    if pre_write_budget and backpressure:
                        backpressure.signal()
                    if not getattr(connection.credentials, "session_statement_retries", True):
                        raise
                    if pre_write_budget and retry_policy.pre_write_enabled:
                        attempt_limit = retry_policy.pre_write_max_attempts
                        backoff = retry_policy.jittered_delay_for_attempt
                        retry_reason = f"pre-write {retry_reason}"
                        if deadline is None:
                            deadline = time.monotonic() + retry_policy.pre_write_window_seconds

                    if (
                        receipt_requested
                        and not pre_write
                        and cursor.recover_delta_replace(
                            receipt,
                            e,
                            attempt_limit,
                            backoff,
                            lambda statement: submit(statement, None),
                        )
                    ):
                        return
                    if attempt >= attempt_limit:
                        raise

                    delay = backoff(attempt)
                    if deadline is not None and time.monotonic() + delay > deadline:
                        raise
                    fire_event(
                        AdapterEventDebug(
                            name="FabricSpark",
                            base_msg=(
                                f"Got a retryable error ({retry_reason}) {type(e)}. "
                                f"{attempt_limit - attempt} retries left. "
                                f"Retrying in {delay} seconds.\nError:\n{e}"
                            ),
                            args=[],
                        )
                    )
                    if is_session:
                        cursor.handle.wait_for_retry(delay)
                    else:
                        with adapter_span("adapter.retry_wait", work_class="wait"):
                            time.sleep(delay)
                    attempt += 1
            raise last_error

        connection = self.get_thread_connection()
        if auto_begin and connection.transaction_open is False:
            self.begin()
        fire_event(ConnectionUsed(conn_type=self.TYPE, conn_name=connection.name))

        with self.exception_handler(sql):
            if abridge_sql_log:
                log_sql = "{}...".format(sql[:512])
            else:
                log_sql = sql

            fire_event(SQLQuery(conn_name=connection.name, sql=log_sql))
            pre = time.time()
            query_exception = None
            cursor = connection.handle.cursor()
            namespaces = getattr(self, "_namespace_cache", None)

            try:
                retry_policy = getattr(
                    self,
                    "_job_retry_policy",
                    MessageRetryPolicy.disabled(),
                )
                cached = namespaces is not None and not bindings
                with namespaces.ensure(sql) if cached else nullcontext(False) as known:
                    if known:
                        cursor = _EmptyResult()
                    else:
                        _execute_query_with_retry(
                            cursor=cursor,
                            sql=sql,
                            bindings=bindings,
                            retryable_exceptions=retryable_exceptions,
                        )
            except Exception as ex:
                query_exception = ex
            if namespaces:
                namespaces.observe(sql, query_exception)

            elapsed_time = time.time() - pre

            # re-raise query exception so that it propogates to dbt
            if query_exception:
                raise query_exception

            fire_event(
                SQLQueryStatus(
                    status=str(self.get_response(cursor)),
                    elapsed=round(elapsed_time, 2),
                )
            )

            return connection, cursor


def _generic_backoff(attempt: int) -> float:
    return min(5 * (2 ** (attempt - 1)), 60)


class _EmptyResult:
    """Result of a namespace statement that was skipped because it already succeeded."""

    description = None

    def fetchall(self) -> list:
        return []

    def fetchmany(self, size: Optional[int] = None) -> list:
        return []

    def fetchone(self) -> None:
        return None


def _is_retryable_error(exc: Exception) -> str:
    message = str(exc).lower()

    # Client-side statement polling timeouts should NOT be retried — retrying
    # re-submits the SQL while the original statement may still be running on
    # the Spark cluster, causing overlapping statements that exhaust resources.
    if "increase `statement_timeout` in profiles.yml" in message:
        return ""

    retryable_keywords = [
        "pending",
        "temporary",
        "retry",
        "timeout",
        "unavailable",
        "transient",
        "throttling",
        "rate limit",
        "connection reset",
        "service busy",
        "unable to fetch mwc token",
        "failed to get database metadata",
        "session not found",
        "entitynotfound",
        "connection aborted",
        "broken pipe",
        "bad gateway",
        "service unavailable",
        "gateway timeout",
    ]
    for keyword in retryable_keywords:
        if keyword in message:
            return str(exc)
    return ""


# Spark structured error codes (Spark 3.3+) that signal a permanent,
# deterministic failure.  Retrying these under ``retry_all`` is pointless and
# causes multi-minute stalls (e.g. 24 retries × 5 s each) with screenfuls of
# log noise.  ``dbt docs generate`` triggers this when it fans out catalog
# queries to source schemas that live in foreign lakehouses / catalogs.
_PERMANENT_SPARK_ERROR_CODES = (
    "[schema_not_found]",
    "[table_or_view_not_found]",
)


def _is_permanent_error(exc: Exception) -> bool:
    """Return True if *exc* carries a known-permanent Spark structured error code.

    Permanent errors will never succeed on retry regardless of the ``retry_all``
    setting, so they must be excluded from the retry loop immediately.
    """
    msg = str(exc).lower()
    return any(code in msg for code in _PERMANENT_SPARK_ERROR_CODES)
