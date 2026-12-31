import pytest

from dbt.tests.util import relation_from_name, run_dbt, write_file

_SEED_V1 = """id,name
1,alpha
2,beta
3,gamma
"""

_SEED_V2 = """id,name
2,O'Brien
3,end\\
4,"mixed\\\\'text
second line"
"""

_PROPERTIES = """
version: 2
seeds:
  - name: reload_seed
    description: {description}
"""

_RETYPED_PROPERTIES = """
version: 2
seeds:
  - name: reload_seed
    description: Second load
    config:
      column_types:
        id: string
"""

# Positional layouts of ``describe detail`` and ``describe history``.
_DETAIL_ID, _DETAIL_DESCRIPTION = 1, 3
_HISTORY_VERSION, _HISTORY_OPERATION = 0, 4


class TestSeedReloadInPlace:
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "reload_seed.csv": _SEED_V1,
            "schema.yml": _PROPERTIES.format(description="First load"),
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"seeds": {"test": {"+persist_docs": {"relation": True}}}}

    def test_reload_keeps_table_identity(self, project):
        relation = relation_from_name(project.adapter, "reload_seed")

        def detail():
            return project.run_sql(f"describe detail {relation}", fetch="one")

        def history():
            rows = project.run_sql(f"describe history {relation}", fetch="all")
            return {(int(row[_HISTORY_VERSION]), row[_HISTORY_OPERATION]) for row in rows}

        run_dbt(["seed"])
        table_id = detail()[_DETAIL_ID]
        project.run_sql(
            f"alter table {relation} set tblproperties (delta.enableChangeDataFeed = true)"
        )
        loaded = history()
        cdf_start = max(version for version, _ in loaded) + 1

        write_file(_SEED_V2, project.project_root, "seeds", "reload_seed.csv")
        write_file(
            _PROPERTIES.format(description="Second load"),
            project.project_root,
            "seeds",
            "schema.yml",
        )
        run_dbt(["seed"])

        reloaded = detail()
        assert reloaded[_DETAIL_ID] == table_id
        assert reloaded[_DETAIL_DESCRIPTION] == "Second load"
        assert loaded < history()
        assert {"DELETE", "WRITE"} <= {operation for _, operation in history() - loaded}
        rows = project.run_sql(f"select id, name from {relation} order by id", fetch="all")
        assert [(int(id_), name) for id_, name in rows] == [
            (2, "O'Brien"),
            (3, "end\\"),
            (4, "mixed\\\\'text\nsecond line"),
        ]
        changes = project.run_sql(
            f"select _change_type, id from table_changes('{relation}', {cdf_start})",
            fetch="all",
        )
        assert sorted((change, int(id_)) for change, id_ in changes) == [
            ("delete", 1),
            ("delete", 2),
            ("delete", 3),
            ("insert", 2),
            ("insert", 3),
            ("insert", 4),
        ]

        write_file(_RETYPED_PROPERTIES, project.project_root, "seeds", "schema.yml")
        run_dbt(["seed"])
        retyped_id = detail()[_DETAIL_ID]
        assert retyped_id != table_id
        assert project.run_sql(f"describe {relation}", fetch="one")[:2] == ["id", "string"]

        run_dbt(["seed", "--full-refresh"])
        assert detail()[_DETAIL_ID] != retyped_id
