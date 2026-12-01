#!/usr/bin/env python3
"""Hadoop Streaming reducer for MBG batch aggregation."""

import json
import sys
from collections import defaultdict


def emit_record(key: str, count: int, sums: list[float], protein_mix: dict[str, int]):
    """Emit key \\t json summary."""
    payload = {
        "kitchen_count": count,
        "avg_capacity_portions": round(sums[0] / count, 2),
        "avg_cost_per_portion_idr": round(sums[1] / count, 2),
        "avg_transit_minutes": round(sums[2] / count, 2),
        "avg_distance_km": round(sums[3] / count, 2),
        "protein_mix": dict(protein_mix),
    }
    print(f"{key}\t{json.dumps(payload, separators=(',', ':'))}")


def main():
    current_key = None
    count = 0
    sums = [0.0, 0.0, 0.0, 0.0]
    protein_mix: dict[str, int] = defaultdict(int)

    for raw_line in sys.stdin:
        line = raw_line.rstrip("\n")
        if not line:
            continue
        parts = line.split("\t")
        if len(parts) != 7:
            print(f"Skipping malformed reducer input: {line}", file=sys.stderr)
            continue

        key, cnt_s, cap_s, cost_s, transit_s, dist_s, protein = parts
        if current_key is not None and key != current_key:
            emit_record(current_key, count, sums, protein_mix)
            count = 0
            sums = [0.0, 0.0, 0.0, 0.0]
            protein_mix = defaultdict(int)

        current_key = key
        count += int(cnt_s)
        sums[0] += float(cap_s)
        sums[1] += float(cost_s)
        sums[2] += float(transit_s)
        sums[3] += float(dist_s)
        protein_mix[protein] += 1

    if current_key is not None and count > 0:
        emit_record(current_key, count, sums, protein_mix)


if __name__ == "__main__":
    main()
