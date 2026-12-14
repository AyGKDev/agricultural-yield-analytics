"""Check deterministic results from the small end-to-end Spark run."""

import csv
import json
import sys
from pathlib import Path


def csv_rows(directory):
    paths = sorted(directory.glob("part-*.csv"))
    assert paths, f"Missing CSV output: {directory}"
    rows = []
    for path in paths:
        with path.open(newline="", encoding="utf-8") as file:
            rows.extend(csv.DictReader(file))
    return rows


def main(work):
    event_files = sorted((work / "data/events").glob("events-*.json"))
    modification_times = [file.stat().st_mtime_ns for file in event_files]
    assert len(modification_times) == 4
    assert all(second - first == 1_000_000_000
               for first, second in zip(modification_times, modification_times[1:]))
    assert modification_times == [
        (work / "replay/events" / file.name).stat().st_mtime_ns for file in event_files
    ]

    quality = {row["quality"]: int(row["count"]) for row in csv_rows(work / "batch/quality")}
    assert quality == {"valid": 380, "invalid_yield": 11, "unknown_soil": 9}
    for directory in ("yield_by_crop", "yield_by_month", "yield_by_practice"):
        rows = csv_rows(work / "batch" / directory)
        assert sum(int(row["observations"]) for row in rows) == quality["valid"]
        assert all(float(row["mean_yield_tonnes_per_hectare"]) > 0 for row in rows)
    assert len(csv_rows(work / "batch/yield_by_practice")) == 4

    rejected = [
        json.loads(line)
        for file in (work / "stream/rejected").glob("part-*.json")
        for line in file.read_text(encoding="utf-8").splitlines()
    ]
    assert len(rejected) == 3 and all(event["yield_tons_per_hectare"] == -1 for event in rejected)
    log = (work / "stream.log").read_text(encoding="utf-8")
    assert "Accepted events: 38" in log and "Rejected events: 3" in log
    windows = csv_rows(work / "stream/windows")
    # Each accepted event appears in two overlapping windows.
    assert len(windows) > 1 and sum(int(row["events"]) for row in windows) == 76
    assert all(row["start_utc"] < row["end_utc"] for row in windows)

    graph = (work / "graphx.log").read_text(encoding="utf-8")
    assert "Synthetic graph: 249 vertices, 381 edges" in graph
    assert "Largest connected components:" in graph and "Top PageRank vertices:" in graph
    assert "error:" not in graph.lower()
    print("Verified deterministic inputs, batch totals, deduplication, sliding windows and GraphX output.")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
