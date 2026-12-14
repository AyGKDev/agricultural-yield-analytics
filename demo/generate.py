"""Create independent synthetic inputs for the Spark and Elastic demos."""

import argparse
import csv
import json
import os
import random
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

COLUMNS = (
    "Region", "Soil_Type", "Crop", "Rainfall_mm", "Temperature_Celsius",
    "Fertilizer_Used", "Irrigation_Used", "Weather_Condition",
    "Days_to_Harvest", "Yield_tons_per_hectare", "record_id", "observation_date",
)
REGIONS = ("Foothills", "Lowplain", "Northbank", "Southridge")
CROPS = ("Barley", "Lentil", "Maize", "Wheat")
SOILS = ("Clay", "Loam", "Sandy")


def write_csv(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file, lineterminator="\n")
        writer.writerow(fields)
        writer.writerows(rows)


def synthetic_rows(rng, count):
    first_day = date(2024, 1, 1)
    for index in range(count):
        region = rng.choice(REGIONS)
        soil = rng.choice(SOILS)
        crop = rng.choice(CROPS)
        fertilizer = rng.choice(("yes", "no"))
        irrigation = rng.choice(("yes", "no"))
        rain = round(rng.uniform(100, 650), 1)
        temp = round(rng.uniform(12, 33), 1)
        base = {"Barley": 3.1, "Lentil": 2.0, "Maize": 5.2, "Wheat": 3.7}[crop]
        simulated_yield = max(
            0.2,
            base + rain / 500 + 0.45 * (fertilizer == "yes")
            + 0.35 * (irrigation == "yes") + rng.gauss(0, 0.35),
        )
        if index % 37 == 0:
            simulated_yield = -1.0
        if index % 41 == 0:
            soil = "Unknown"
        yield (
            region, soil, crop, rain, temp, fertilizer, irrigation,
            rng.choice(("Clear", "Overcast", "Rain")), rng.randint(85, 160),
            round(simulated_yield, 3), f"SYN-{index:06d}",
            first_day + timedelta(days=rng.randrange(180)),
        )


def write_graph(root, rows):
    groups = defaultdict(list)
    for region, soil, crop, _, _, _, _, _, _, value, _, day in rows:
        if value > 0 and soil != "Unknown":
            year, week, _ = day.isocalendar()
            groups[region, crop, year, week].append(value)

    by_series = defaultdict(list)
    by_week = defaultdict(list)
    vertices = []
    for vertex_id, (key, values) in enumerate(sorted(groups.items()), 1):
        region, crop, year, week = key
        vertices.append((vertex_id, *key, round(sum(values) / len(values), 3), len(values)))
        by_series[region, crop].append(vertex_id)
        by_week[crop, year, week].append(vertex_id)

    edges = []
    for kind, index in (("next_observed_week", by_series), ("same_crop_week", by_week)):
        for members in index.values():
            edges.extend((src, dst, kind) for src, dst in zip(members, members[1:]))
    write_csv(root / "vertices.csv", (
        "id", "region", "crop", "year", "week", "avg_yield", "observations",
    ), vertices)
    write_csv(root / "edges.csv", ("src", "dst", "relation_type"), edges)
    return len(vertices), len(edges)


def write_events(root, rows, count, batch_size):
    root.mkdir()
    eligible = [row for row in rows if row[9] > 0 and row[1] != "Unknown"]
    if not eligible:
        raise ValueError("Cannot create events without valid synthetic rows")
    start = datetime(2024, 7, 1, tzinfo=UTC)
    previous_clean = None
    for offset in range(0, count, batch_size):
        batch_number = offset // batch_size
        target = root / f"events-{batch_number:04d}.json"
        temporary = target.with_suffix(".tmp")
        with temporary.open("w", encoding="utf-8") as file:
            for index in range(offset, min(count, offset + batch_size)):
                region, soil, crop, rain, temp, *_, value, _, _ = eligible[index % len(eligible)]
                event = {
                    "event_id": f"EVT-{index:06d}",
                    "event_time": (start + timedelta(seconds=index * 15)).isoformat(),
                    "region": region,
                    "crop": crop,
                    "soil_type": soil,
                    "rainfall_mm": rain,
                    "temperature_celsius": temp,
                    "yield_tons_per_hectare": value,
                }
                if index > 0 and index % 13 == 0:
                    event["yield_tons_per_hectare"] = -1.0
                elif index > 0 and index % 11 == 0:
                    event = previous_clean.copy()
                else:
                    previous_clean = event
                file.write(json.dumps(event, separators=(",", ":")) + "\n")
        # Spark orders file replay by mtime, whose millisecond precision can tie.
        replay_time = int(start.timestamp()) + batch_number
        os.utime(temporary, (replay_time, replay_time))
        temporary.rename(target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=2400)
    parser.add_argument("--events", type=int, default=240)
    parser.add_argument("--batch-size", type=int, default=40)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.rows < 2 or args.events < 1 or args.batch_size < 1:
        parser.error("Provide at least two rows and positive event and batch counts")

    args.output.mkdir(parents=True)
    rows = list(synthetic_rows(random.Random(args.seed), args.rows))
    write_csv(args.output / "observations.csv", COLUMNS, rows)
    vertices, edges = write_graph(args.output, rows)
    write_events(args.output / "events", rows, args.events, args.batch_size)
    print(f"Synthetic inputs: {len(rows)} observations, {args.events} events, {vertices} vertices, {edges} edges")


if __name__ == "__main__":
    main()
