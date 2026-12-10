import json
from unittest.mock import Mock

import pytest

from dbt.adapters.fabricspark import concurrent_livy, singleton_livy
from dbt.adapters.fabricspark.credentials import FabricSparkCredentials


@pytest.fixture(params=[singleton_livy, concurrent_livy], ids=["singleton", "high_concurrency"])
def livy_cursor(request, monkeypatch):
    module = request.param
    credentials = FabricSparkCredentials(
        method="livy",
        authentication="CLI",
        workspaceid="1de8390c-9aca-4790-bee8-72049109c0f4",
        lakehouseid="8c5bc260-bc3a-4898-9ada-01e433d461ba",
        lakehouse="tests",
        spark_config={"name": "test-session"},
    )
    monkeypatch.setattr(module, "_get_headers", lambda *args: {})
    if module is singleton_livy:
        session = singleton_livy.LivySession(credentials)
        session.session_id = "session"
        session.is_new_session_required = False
        return singleton_livy.LivyCursor(credentials, session)
    session = concurrent_livy.HighConcurrencySession(credentials, credentials.spark_config)
    session.session_id = "session"
    session.repl_id = "repl"
    session.is_dead = False
    session.is_new_session_required = False
    return concurrent_livy.HighConcurrencyCursor(credentials, session)


@pytest.mark.parametrize(
    "sql,expected",
    [
        pytest.param(
            f"/* query comment */ select {hint}\n    f.id from f join g on f.id = g.id /* end */",
            f"select {hint}\n    f.id from f join g on f.id = g.id",
            id=name,
        )
        for name, hint in [
            ("broadcast", "/*+ BROADCAST(g) */"),
            ("merge", "/*+ MERGE(f, g) */"),
            ("shuffle_hash", "/*+ SHUFFLE_HASH(g) */"),
            ("repartition", "/*+ REPARTITION(10) */"),
            ("multiline", "/*+\n BROADCAST(g)\n */"),
            ("adjacent", "/*+ BROADCAST(g) *//*+ REPARTITION(10) */"),
            ("multiple", "/*+ BROADCAST(g), REPARTITION(10) */"),
        ]
    ]
    + [
        pytest.param(
            "select /*+ BROADCAST(g) */ /* ordinary */ /*+ REPARTITION(10) */ f.id from f",
            "select /*+ BROADCAST(g) */\n/*+ REPARTITION(10) */ f.id from f",
            id="interleaved",
        ),
        pytest.param(
            ("/* ordinary\ncomment */\n" * 20) + "select /*+ BROADCAST(g) */ f.id from f",
            "select /*+ BROADCAST(g) */ f.id from f",
            id="more_than_16_comments",
        ),
        pytest.param("select/* ordinary */1", "select\n1", id="ordinary"),
        pytest.param("select /* + not a hint */ 1", "select\n1", id="not_a_hint"),
        pytest.param("  select 1  ", "select 1", id="no_comments"),
    ],
)
def test_execute_submits_sql_with_hints_intact(livy_cursor, monkeypatch, sql, expected):
    submitted = Mock(status_code=200)
    submitted.json.return_value = {"id": 1}
    available = Mock(status_code=200)
    available.json.return_value = {
        "state": "available",
        "output": {
            "status": "ok",
            "data": {"application/json": {"data": [], "schema": {"fields": []}}},
        },
    }
    post = Mock(return_value=submitted)
    monkeypatch.setattr("requests.post", post)
    monkeypatch.setattr("requests.get", Mock(return_value=available))

    livy_cursor.execute(sql)

    post.assert_called_once()
    assert json.loads(post.call_args.kwargs["data"]) == {"code": expected, "kind": "sql"}
