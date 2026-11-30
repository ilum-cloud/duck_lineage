"""
Column lineage of table functions that don't read a dataset (range, duckdb_extensions, ...).

They have no input dataset, so columnLineage must not point at one either. It used to point at a made-up dataset
named after the function, in the "file" namespace.
"""

import pytest


def _column_lineage(event):
    outputs = event["outputs"]
    assert len(outputs) == 1
    fields = outputs[0]["facets"].get("columnLineage", {}).get("fields", {})
    return {name: {(f["name"], f["field"]) for f in field["inputFields"]} for name, field in fields.items()}


@pytest.mark.integration
@pytest.mark.parametrize(
    "select",
    [
        "SELECT range + 1 AS x FROM range(3)",
        "SELECT generate_series AS x FROM generate_series(1, 3)",
        "SELECT extension_name AS x FROM duckdb_extensions()",
        "SELECT count(*) AS x FROM range(3)",
    ],
)
def test_no_made_up_dataset(file_lineage, select):
    sql = f"CREATE TABLE tf_out AS {select}"
    file_lineage.conn.execute(sql).fetchall()

    start = file_lineage.event(sql, "START")
    assert start.get("inputs", []) == []
    assert _column_lineage(start) == {}


@pytest.mark.integration
def test_real_sources_are_kept(file_lineage):
    """Columns that also come from a table or file keep that source."""
    file_lineage.conn.execute("CREATE TABLE tf_src AS SELECT 1 AS id, 'a' AS name")
    path = file_lineage.dir / "tf.csv"
    path.write_text("k\n1\n")
    sql = (
        "CREATE TABLE tf_out AS SELECT name, range AS r, id + range AS mixed, k "
        f"FROM tf_src, range(2), read_csv('{path}')"
    )
    file_lineage.conn.execute(sql).fetchall()

    assert _column_lineage(file_lineage.event(sql, "START")) == {
        "name": {("memory.main.tf_src", "name")},
        "mixed": {("memory.main.tf_src", "id")},
        "k": {(str(path), "k")},
    }
