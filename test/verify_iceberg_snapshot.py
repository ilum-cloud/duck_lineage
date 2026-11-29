"""Check versioned Iceberg lineage using DuckDB's documented local fixture.

Download and unpack https://duckdb.org/data/iceberg_data.zip, then run:
    python test/verify_iceberg_snapshot.py --table /abs/data/iceberg/lineitem_iceberg \
        --avro /abs/avro.duckdb_extension --iceberg /abs/iceberg.duckdb_extension \
        -- build/release/duckdb -unsigned -bail
The executable may already have DuckLineage linked statically. Otherwise pass
--lineage /abs/duck_lineage.duckdb_extension before the command separator.
"""

import argparse
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory


def quote(path):
    return "'" + str(path).replace("'", "''") + "'"


def check(command, table, avro, iceberg, lineage):
    parquet = sorted((table / "data").glob("*.parquet"))[0]
    snapshots = {
        "old_snapshot": ("3776207205136740581", 60175),
        "new_snapshot": ("7635660646343998149", 51793),
    }
    combined_reads = {
        "mixed_old_first": ("old_snapshot", "new_snapshot"),
        "mixed_new_first": ("new_snapshot", "old_snapshot"),
        "mixed_old_again": ("old_snapshot", "new_snapshot", "old_snapshot"),
        "same_snapshot_twice": ("old_snapshot", "old_snapshot"),
    }
    with TemporaryDirectory() as directory:
        directory = Path(directory)
        events_file = directory / "events.jsonl"
        empty_table = directory / "empty"
        metadata_dir = empty_table / "metadata"
        metadata_dir.mkdir(parents=True)
        metadata = json.loads((table / "metadata/v2.metadata.json").read_text())
        metadata.update(
            {
                "location": str(empty_table),
                "current-snapshot-id": -1,
                "snapshots": [],
                "snapshot-log": [],
                "refs": {},
            }
        )
        (metadata_dir / "v1.metadata.json").write_text(json.dumps(metadata))
        (metadata_dir / "version-hint.text").write_text("1")
        queries = [
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            f"LOAD {quote(avro)}",
            f"LOAD {quote(iceberg)}",
        ]
        if lineage is not None:
            queries.append(f"LOAD {quote(lineage)}")
        queries.extend(
            [
                "SET duck_lineage_transport = 'file'",
                f"SET duck_lineage_file_path = {quote(events_file)}",
                "SET duck_lineage_namespace = 'iceberg_snapshot_test'",
            ]
        )
        for name, (snapshot, _) in snapshots.items():
            selection = f", snapshot_from_id = {snapshot}" if name == "old_snapshot" else ""
            queries.append(
                f"CREATE TABLE {name} AS SELECT l_orderkey FROM iceberg_scan("
                f"{quote(table)}, allow_moved_paths = true{selection})"
            )
            queries.append(
                f"COPY (SELECT count(*) AS rows FROM {name}) "
                f"TO {quote(directory / (name + '.json'))} (FORMAT JSON)"
            )
        for name, scans in combined_reads.items():
            projections = ", ".join(f"scan{i}.order_key AS key{i}" for i in range(len(scans)))
            sources = []
            for i, scan in enumerate(scans):
                snapshot, _ = snapshots[scan]
                sources.append(
                    f"(SELECT l_orderkey AS order_key FROM iceberg_scan("
                    f"{quote(table)}, allow_moved_paths = true, snapshot_from_id = {snapshot}) "
                    f"LIMIT 1) AS scan{i}"
                )
            queries.append(f"CREATE TABLE {name} AS SELECT {projections} FROM " + " CROSS JOIN ".join(sources))

        queries.extend(
            [
                f"CREATE TABLE plain AS SELECT l_orderkey FROM read_parquet({quote(parquet)})",
                f"CREATE TABLE empty_scan AS SELECT l_orderkey FROM iceberg_scan({quote(empty_table)})",
                f"COPY (SELECT count(*) AS rows FROM empty_scan) "
                f"TO {quote(directory / 'empty.json')} (FORMAT JSON)",
            ]
        )
        subprocess.run(command, input=";\n".join(queries) + ";\n", text=True, check=True)
        events = [json.loads(line) for line in events_file.read_text().splitlines()]
        complete_ids = {e["run"]["runId"] for e in events if e["eventType"] == "COMPLETE"}

        def start(name):
            [event] = [
                e
                for e in events
                if e["eventType"] == "START"
                and any(output["name"].endswith(f".{name}") for output in e.get("outputs", []))
            ]
            assert event["run"]["runId"] in complete_ids, name
            return event

        for name, (snapshot, expected_count) in snapshots.items():
            rows = json.loads((directory / (name + ".json")).read_text())
            assert rows == {"rows": expected_count}, rows
            event = start(name)
            logical_inputs = [d for d in event["inputs"] if d["name"] == str(table)]
            assert len(logical_inputs) == 1, f"{name}: logical Iceberg input missing or duplicated"
            dataset = logical_inputs[0]
            assert dataset["namespace"] == "file", dataset
            assert dataset["facets"]["version"]["datasetVersion"] == snapshot, dataset
            assert any(d["name"].endswith(".parquet") for d in event["inputs"]), event
            [output] = event["outputs"]
            sources = output["facets"]["columnLineage"]["fields"]["l_orderkey"]["inputFields"]
            assert {
                (source["namespace"], source["name"], source["field"]) for source in sources
            } == {("file", str(table), "l_orderkey")}, sources
        for name, scans in combined_reads.items():
            event = start(name)
            [logical_input] = [d for d in event["inputs"] if d["name"] == str(table)]
            assert logical_input["namespace"] == "file", logical_input
            version = logical_input.get("facets", {}).get("version")
            if len(set(scans)) == 1:
                assert version["datasetVersion"] == snapshots[scans[0]][0], (name, version)
            else:
                assert version is None, (name, version)
                physical_files = {d["name"] for d in event["inputs"] if d["name"].endswith(".parquet")}
                assert len(physical_files) >= 2, (name, physical_files)
            [output] = event["outputs"]
            fields = output["facets"]["columnLineage"]["fields"]
            for i in range(len(scans)):
                assert {
                    (source["namespace"], source["name"], source["field"])
                    for source in fields[f"key{i}"]["inputFields"]
                } == {("file", str(table), "l_orderkey")}, (name, fields)

        [plain] = start("plain")["inputs"]
        assert plain["name"] == str(parquet), plain
        assert "version" not in plain.get("facets", {}), plain

        [empty] = [d for d in start("empty_scan")["inputs"] if d["name"] == str(empty_table)]
        assert "version" not in empty.get("facets", {}), empty
        assert json.loads((directory / "empty.json").read_text()) == {"rows": 0}
    print("Iceberg single, mixed, and repeated snapshots plus empty and Parquet controls passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", type=Path, required=True)
    parser.add_argument("--avro", type=Path, required=True)
    parser.add_argument("--iceberg", type=Path, required=True)
    parser.add_argument("--lineage", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("provide a DuckDB command after --")
    check(command, args.table.resolve(), args.avro.resolve(), args.iceberg.resolve(), args.lineage)
