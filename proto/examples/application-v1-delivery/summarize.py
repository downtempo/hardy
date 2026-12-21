"""Validate replay logs and summarize client-side Application v1 measurements."""

import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

SLOTS = {
    "shared_serial": 1,
    "separate_serial": 1,
    "shared_two_lanes": 2,
    "separate_two_bulk_lanes": 2,
}
TIMES = (
    "status_announcement_ms",
    "status_first_payload_ms",
    "status_ready_ms",
    "status_rpc_closed_ms",
)
GOODPUT = "bulk_goodput_mb_per_s"


def load(path, lab):
    lines = path.read_text().splitlines()
    if "test grpc_application_contention ... ok" not in lines:
        raise ValueError(f"Replay did not pass: {path}")
    header = next(line for line in lines if line.startswith("trial,phase,"))
    rows = csv.DictReader([header, *[line for line in lines if line and line[0].isdigit()]])
    groups = defaultdict(dict)
    for row in rows:
        phase, arm = row["phase"], row["configuration"]
        ahead, trial = int(row["bulk_ahead"]), int(row["trial"])
        status = [float(row[name]) for name in TIMES]
        expected_gate = {"idle": 0, "start": 1_000_000, "midway": 10_000_000}[phase]
        if not all(map(math.isfinite, status)) or status != sorted(status) or status[0] < 0:
            raise ValueError(f"Invalid client event order: {row}")
        announcements = int(row["bulk_announcements_at_status"])
        if (
            int(row["bulk_received_at_gate_bytes"]) != expected_gate
            or not int(ahead > 0) <= announcements <= min(ahead, SLOTS[arm])
        ):
            raise ValueError(f"The requested backlog was not visible: {row}")
        size, ready, closed, goodput = (
            float(row[name]) for name in
            ("bulk_payload_bytes", "bulk_ready_ms", "bulk_rpc_closed_ms", GOODPUT)
        )
        if ahead and (
            size != 60_000_000 or not 0 < ready <= closed
            or not math.isclose(goodput, size / ready / 1000, abs_tol=0.003)
        ):
            raise ValueError(f"Invalid archive result: {row}")
        if not ahead and (size != 0 or not math.isnan(ready)):
            raise ValueError(f"Unexpected archive in idle control: {row}")
        group = groups[phase, ahead, arm]
        if trial in group:
            raise ValueError(f"Duplicate observation: {row}")
        group[trial] = row

    arms = SLOTS if lab else ("shared_serial", "separate_serial")
    expected = {
        (phase, ahead, arm)
        for phase in ("start", "midway")
        for ahead in (1, 3)
        for arm in arms
    }
    expected.add(("idle", 0, "shared_serial"))
    if set(groups) != expected or any(set(group) != set(range(1, 9)) for group in groups.values()):
        raise ValueError("Incomplete measurement matrix")
    return groups


def summarize(values):
    return f"{median(values):.3f} [{min(values):.3f}, {max(values):.3f}]"


def comparison(groups, before, after):
    print(f"Paired {after} minus {before}")
    for phase in ("start", "midway"):
        for ahead in (1, 3):
            baseline = groups[phase, ahead, before]
            alternative = groups[phase, ahead, after]
            ready = [float(alternative[i]["status_ready_ms"]) - float(baseline[i]["status_ready_ms"])
                     for i in baseline]
            goodput = [float(alternative[i][GOODPUT]) - float(baseline[i][GOODPUT]) for i in baseline]
            print(f"  {phase}, {ahead} ahead: complete status {summarize(ready)} ms, "
                  f"archive goodput {summarize(goodput)} MB/s")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stock", type=Path)
    parser.add_argument("--lab", type=Path)
    args = parser.parse_args()
    inputs = [("stock", args.stock)]
    if args.lab:
        inputs.append(("lab", args.lab))
    for label, path in inputs:
        groups = load(path, lab=label == "lab")
        print(f"{label}: {sum(len(group) for group in groups.values())} completed observations")
        print("phase | bulk ahead | configuration | announcement ms | verified status ms | "
              "status RPC close ms | bulk MB/s")
        for (phase, ahead, arm), group in sorted(groups.items()):
            fields = [TIMES[0], TIMES[2], TIMES[3]] + ([GOODPUT] if ahead else [])
            values = [summarize([float(row[field]) for row in group.values()]) for field in fields]
            print(f"{phase} | {ahead} | {arm} | " + " | ".join(values))
        comparison(groups, "shared_serial", "separate_serial")
        if label == "lab":
            comparison(groups, "shared_two_lanes", "separate_serial")
        print()


if __name__ == "__main__":
    main()
