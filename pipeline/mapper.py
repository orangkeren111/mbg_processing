#!/usr/bin/env python3
"""Hadoop Streaming mapper for MBG batch aggregation."""

import sys


def main():
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        fields = line.split(",")
        if len(fields) != 8:
            print(f"Skipping malformed line (expected 8 fields, got {len(fields)}): {line}", file=sys.stderr)
            continue

        _, province, distance_bin, capacity, cost, transit, distance, protein_type = fields
        try:
            float(capacity)
            float(cost)
            float(transit)
            float(distance)
        except ValueError as exc:
            print(f"Skipping malformed numeric fields ({exc}): {line}", file=sys.stderr)
            continue

        key = f"{province}|{distance_bin}"
        value = f"1\t{capacity}\t{cost}\t{transit}\t{distance}\t{protein_type}"
        print(f"{key}\t{value}")


if __name__ == "__main__":
    main()
