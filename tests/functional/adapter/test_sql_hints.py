class TestSqlHints:
    def test_broadcast_hint_reaches_spark(self, project):
        rows = project.run_sql(
            """
            EXPLAIN EXTENDED
            SELECT /*+ BROADCAST(g) */ f.id
            FROM range(100000) AS f
            INNER JOIN range(5) AS g ON f.id = g.id
            """,
            fetch="all",
        )
        plan = "\n".join(str(row[0]) for row in rows)

        assert "ResolvedHint (strategy=broadcast)" in plan, plan
