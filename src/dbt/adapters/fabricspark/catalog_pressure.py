from __future__ import annotations

import re
import threading
import time
from contextlib import contextmanager
from typing import Callable, Iterator

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.fabricspark._sql_utils import (
    _block_comment_end,
    _quoted_end,
    strip_block_comments,
)
from dbt.adapters.fabricspark.session_retry import SessionCancelled

logger = AdapterLogger("Microsoft Fabric-Spark")

_IDENTIFIER = r"(?:[A-Za-z0-9_]+|`(?:[^`]|``)+`)"
_ENSURE = re.compile(
    rf"create\s+(?:database|schema|namespace)\s+if\s+not\s+exists\s+"
    rf"({_IDENTIFIER}(?:\s*\.\s*{_IDENTIFIER})*)\s*;?",
    re.IGNORECASE,
)
_DROP = re.compile(r"drop\s+(?:database|schema|namespace)\b", re.IGNORECASE)
_CONTEXT = re.compile(
    r"(?:use|set\s+(?:catalog|schema|database|namespace)|set\s+spark\.sql\.defaultcatalog)\b",
    re.IGNORECASE,
)
_MISSING = ("[schema_not_found]", "nosuchnamespaceexception", "nosuchdatabaseexception")


def namespace_key(sql: str) -> tuple[str, ...] | None:
    """Return the namespace of a complete ``CREATE ... IF NOT EXISTS`` statement.

    dbt query comments are ignored; any other statement shape returns ``None``.
    """
    match = _ENSURE.fullmatch(strip_block_comments(sql))
    if match is None:
        return None
    return tuple(
        part[1:-1].replace("``", "`") if part.startswith("`") else part
        for part in re.findall(_IDENTIFIER, match[1])
    )


def is_namespace_ensure(sql: str) -> bool:
    return namespace_key(sql) is not None


def _without_comments(sql: str) -> str:
    """Return ``sql`` without block or line comments, keeping quoted text and hints."""
    text = strip_block_comments(sql)
    parts: list[str] = []
    start = index = 0
    while index < len(text):
        if text[index] in "'\"`":
            index = _quoted_end(text, index)
        elif text.startswith("/*", index):
            end = _block_comment_end(text, index)
            index = len(text) if end is None else end
        elif text.startswith("--", index):
            parts.append(text[start:index])
            while index < len(text) and text[index] not in "\r\n":
                index += 1
            start = index
        else:
            index += 1
    parts.append(text[start:])
    return "".join(parts).strip()


class _Flight:
    def __init__(self, generation: int) -> None:
        self.generation = generation
        self.done = threading.Event()
        self.error: BaseException | None = None


class NamespaceCache:
    """Namespaces this dbt invocation has already created or confirmed.

    Only successful ``CREATE ... IF NOT EXISTS`` statements are remembered. Callers that
    arrive while the same namespace is being ensured share its outcome instead of repeating
    it. A statement that may change how names resolve turns the cache off.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._flights: dict[tuple[str, ...], _Flight] = {}
        self._known: set[tuple[str, ...]] = set()
        self._generation = 0
        self._disabled = False

    @contextmanager
    def ensure(
        self, sql: str, check_cancelled: Callable[[], None] | None = None
    ) -> Iterator[bool]:
        if check_cancelled is not None:
            check_cancelled()
        key = namespace_key(sql)
        if key is None or self._disabled:
            yield False
            return
        name = ".".join(key)
        with self._lock:
            known = key in self._known
            flight = None if known else self._flights.get(key)
            leader = not known and flight is None
            if leader:
                flight = self._flights[key] = _Flight(self._generation)
        if known:
            logger.debug(f"Namespace already ensured in this invocation: {name}")
            if check_cancelled is not None:
                check_cancelled()
            yield True
            return
        assert flight is not None
        if not leader:
            if check_cancelled is None:
                flight.done.wait()
            else:
                while not flight.done.wait(0.1):
                    check_cancelled()
                check_cancelled()
            with self._lock:
                current = flight.generation == self._generation and not self._disabled
            if not current:
                yield False
                return
            if isinstance(flight.error, SessionCancelled):
                raise SessionCancelled(flight.error.msg) from flight.error
            if flight.error is not None:
                raise DbtRuntimeError(
                    f"Concurrent ensure of namespace {name} failed: {flight.error}"
                )
            yield True
            return
        try:
            yield False
        except BaseException as error:
            flight.error = error
            raise
        else:
            with self._lock:
                if flight.generation == self._generation and not self._disabled:
                    self._known.add(key)
        finally:
            with self._lock:
                if self._flights.get(key) is flight:
                    del self._flights[key]
            flight.done.set()

    def observe(self, sql: str, error: BaseException | None) -> None:
        missing = error is not None and any(marker in str(error).lower() for marker in _MISSING)
        statement = _without_comments(sql)
        context = _CONTEXT.match(statement) is not None
        if missing or context or _DROP.match(statement):
            with self._lock:
                self._known.clear()
                self._flights.clear()
                self._generation += 1
                self._disabled = self._disabled or context


class CatalogBackpressure:
    """Limits concurrently submitted statements after catalog-pressure failures.

    Each signal halves the limit down to ``floor``. The limit doubles again, up to
    ``ceiling``, only after ``restore_seconds`` without a signal and at least as many
    statements reported through ``succeeded`` as the current limit.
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
        self._successes = 0
        self._changed_at = 0.0

    @property
    def limit(self) -> int:
        with self._condition:
            self._restore()
            return self._limit

    @contextmanager
    def permit(self, check_cancelled: Callable[[], None] | None = None) -> Iterator[None]:
        with self._condition:
            self._waiting += 1
            try:
                while self._running >= self._restore():
                    timeout = self._until_restore()
                    if check_cancelled is not None:
                        check_cancelled()
                        timeout = 0.1 if timeout is None else min(timeout, 0.1)
                    self._condition.wait(timeout)
                if check_cancelled is not None:
                    check_cancelled()
            finally:
                self._waiting -= 1
            self._running += 1
        try:
            yield
        finally:
            with self._condition:
                self._running -= 1
                self._restore()
                self._condition.notify_all()

    def succeeded(self) -> None:
        with self._condition:
            self._successes += 1

    def signal(self) -> None:
        with self._condition:
            self._changed_at = self._clock()
            self._successes = 0
            self._set(max(self._floor, self._limit // 2))

    def _restore(self) -> int:
        if self._limit < self._ceiling and self._successes >= self._limit:
            now = self._clock()
            if now - self._changed_at >= self._restore_seconds:
                self._changed_at = now
                self._successes = 0
                self._set(min(self._ceiling, self._limit * 2))
                self._condition.notify_all()
        return self._limit

    def _until_restore(self) -> float | None:
        if self._limit >= self._ceiling or self._successes < self._limit:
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
