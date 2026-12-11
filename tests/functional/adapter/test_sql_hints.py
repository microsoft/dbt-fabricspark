import pytest


class TestSqlHints:
    @pytest.mark.parametrize("alias", ["g", "`g/*v2`"])
    def test_broadcast_hint_reaches_spark(self, project, alias):
        rows = project.run_sql(
            f"""
            EXPLAIN EXTENDED
            SELECT /*+ BROADCAST({alias}) */ f.id
            FROM range(100000) AS f
            INNER JOIN range(5) AS {alias} ON f.id = {alias}.id
            """,
            fetch="all",
        )
        plan = "\n".join(str(row[0]) for row in rows)

        assert "ResolvedHint (strategy=broadcast)" in plan, plan
