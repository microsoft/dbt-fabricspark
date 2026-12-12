from __future__ import annotations

import re
import threading
import time
from contextlib import contextmanager
from typing import Callable, Iterator

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("Microsoft Fabric-Spark")

_ENSURE = re.compile(
    r"^\s*create\s+(?:database|schema|namespace)\s+if\s+not\s+exists\s+\S", re.IGNORECASE
)
_DROP = re.compile(r"^\s*drop\s+(?:database|schema|namespace)\s", re.IGNORECASE)
_MISSING = ("[schema_not_found]", "nosuchnamespaceexception", "nosuchdatabaseexception")


def is_namespace_ensure(sql: str) -> bool:
    return _ENSURE.match(sql) is not None


def _statement_key(sql: str) -> str:
    return " ".join(sql.strip().rstrip(";").split())


class _Flight:
    def __init__(self, generation: int) -> None:
        self.generation = generation
        self.done = threading.Event()
        self.error: BaseException | None = None


class NamespaceCache:
    """Namespaces this dbt invocation has already created or confirmed.

    Only successful ``CREATE ... IF NOT EXISTS`` statements are remembered. Callers that
    arrive while the same statement is running share its outcome instead of repeating it.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._flights: dict[str, _Flight] = {}
        self._known: set[str] = set()
        self._generation = 0

    @contextmanager
    def ensure(self, sql: str) -> Iterator[bool]:
        if not is_namespace_ensure(sql):
            yield False
            return
        key = _statement_key(sql)
        with self._lock:
            known = key in self._known
            flight = None if known else self._flights.get(key)
            leader = not known and flight is None
            if leader:
                flight = self._flights[key] = _Flight(self._generation)
        if known:
            logger.debug(f"Namespace already ensured in this invocation: {key}")
            yield True
            return
        assert flight is not None
        if not leader:
            flight.done.wait()
            if flight.error is not None:
                raise DbtRuntimeError(f"Concurrent `{key}` failed: {flight.error}")
            yield True
            return
        try:
            yield False
        except BaseException as error:
            flight.error = error
            raise
        else:
            with self._lock:
                if flight.generation == self._generation:
                    self._known.add(key)
        finally:
            with self._lock:
                self._flights.pop(key, None)
            flight.done.set()

    def observe(self, sql: str, error: BaseException | None) -> None:
        missing = error is not None and any(marker in str(error).lower() for marker in _MISSING)
        if missing or _DROP.match(sql):
            with self._lock:
                self._known.clear()
                self._generation += 1


class CatalogBackpressure:
    """Limits concurrently submitted statements after catalog-pressure failures.

    Each signal halves the limit down to ``floor``; every ``restore_seconds`` without a
    signal doubles it until it reaches ``ceiling`` again.
    """

    def __init__(
        self,
        ceiling: int,
        floor: int,
        restore_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._ceiling = max(ceiling, 1)
        self._floor = min(max(floor, 1), self._ceiling)
        self._restore_seconds = restore_seconds
        self._clock = clock
        self._condition = threading.Condition()
        self._limit = self._ceiling
        self._running = 0
        self._waiting = 0
        self._changed_at = 0.0

    @property
    def limit(self) -> int:
        with self._condition:
            self._restore()
            return self._limit

    @contextmanager
    def permit(self) -> Iterator[None]:
        with self._condition:
            self._waiting += 1
            try:
                while self._running >= self._restore():
                    self._condition.wait(self._until_restore())
            finally:
                self._waiting -= 1
            self._running += 1
        try:
            yield
        finally:
            with self._condition:
                self._running -= 1
                self._condition.notify_all()

    def signal(self) -> None:
        with self._condition:
            self._changed_at = self._clock()
            self._set(max(self._floor, self._limit // 2))

    def _restore(self) -> int:
        if self._limit < self._ceiling:
            now = self._clock()
            if now - self._changed_at >= self._restore_seconds:
                self._changed_at = now
                self._set(min(self._ceiling, self._limit * 2))
                self._condition.notify_all()
        return self._limit

    def _until_restore(self) -> float | None:
        if self._limit >= self._ceiling:
            return None
        return max(0.05, self._changed_at + self._restore_seconds - self._clock())

    def _set(self, limit: int) -> None:
        if limit == self._limit:
            return
        logger.info(
            f"Catalog backpressure: statement limit {self._limit} -> {limit} "
            f"({self._running} running, {self._waiting} waiting)"
        )
        self._limit = limit
