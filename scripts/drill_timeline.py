"""Build a drill timeline from a series of `uv run snapshot` directories, so `uv run console --fake DIR` can play a
recorded drill forward instead of showing one moment.

Run (the committed data/drill-timeline was built from the 2026-12-12 cloud drill's snapshots this way):

    uv run python -m scripts.drill_timeline SNAPSHOTS data/drill-timeline --date 2026-12-12 --utc-offset -8 \
        --first 124454 --last 132055 --every 2 --keep 124526,124733,124836,125221,125743,125951 \
        --decisions SNAPSHOTS/final/decisions.jsonl

SNAPSHOTS holds one directory per snapshot, named by local wall time HHMMSS. The output has one JSONL file per
table and a `timeline.json` listing the frames' times. A row line carries the frames it was served in,
{"from": i, "to": j, "key": ..., "value": ...}: a row identical in consecutive frames is stored once, which keeps
an hour of snapshots to a few hundred kilobytes, and frame i serves exactly the rows with from <= i <= to, so a
key that drops out of a snapshot drops out of the replay too. Decisions come from one file and appear from the
first frame at or after their decided_at.

The console needs only the output; this script is for rebuilding it.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

STAMP = "%Y-%m-%d %H:%M:%S"  # the Lightning timestamp shape, minus the fraction


def parse_stamp(text: str) -> datetime:
    """A UTC Lightning timestamp ("2026-12-12 20:45:04.000000", or ISO with T/Z) as an aware datetime."""
    s = str(text).replace("T", " ").removesuffix("Z").split("+")[0].split(".")[0]
    return datetime.strptime(s, STAMP).replace(tzinfo=timezone.utc)


def frame_time(name: str, date: str, utc_offset_h: float) -> datetime:
    """A snapshot directory named by local wall time HHMMSS on `date`, in UTC."""
    local = datetime.strptime(f"{date} {name}", "%Y-%m-%d %H%M%S")
    return (local - timedelta(hours=utc_offset_h)).replace(tzinfo=timezone.utc)


def select_frames(names: list[str], first: str, last: str, every: int, keep: list[str] = ()) -> list[str]:
    """Every `every`-th snapshot from `first` to `last`, plus the `keep` ones (the drill's beats) and `last` itself."""
    inside = sorted(n for n in names if n.isdigit() and first <= n <= last)
    chosen = set(inside[::every]) | {n for n in keep if n in inside} | ({last} & set(inside))
    return sorted(chosen)


def read_rows(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8") as handle:
        return [json.loads(line) for line in handle if line.strip()]


def spans(frames: list[list[dict]]) -> list[dict]:
    """Collapse per-frame row lists into {"from", "to", "key", "value"} lines, one per unbroken run of a row.

    A row is matched on its whole content, not its key, so a key whose value changes starts a new line, and the
    trail tables (several rows per key) need no special case.
    """
    out: list[dict] = []
    running: dict[str, dict] = {}  # row content -> its line, while it was in the previous frame
    for i, rows in enumerate(frames):
        now: dict[str, dict] = {}
        for row in rows:
            ident = json.dumps(row, sort_keys=True)
            if ident in now:
                continue  # an exact repeat within one snapshot adds nothing to what the console shows
            line = running.get(ident)
            if line is None:
                line = {"from": i, "to": i, "key": row["key"], "value": row.get("value")}
                out.append(line)
            line["to"] = i
            now[ident] = line
        running = now
    return out


def decision_lines(rows: list[dict], times: list[datetime]) -> list[dict]:
    """Each decision from the first frame at or after its decided_at to the last frame; later ones are dropped."""
    out = []
    for row in rows:
        at = parse_stamp(row["value"]["decided_at"])
        first = next((i for i, t in enumerate(times) if t >= at), None)
        if first is not None:
            out.append({"from": first, "to": len(times) - 1, "key": row["key"], "value": row["value"]})
    return sorted(out, key=lambda r: r["from"])


def drill_start(frames_by_table: dict[str, list[list[dict]]]) -> str | None:
    """The first drill hazard's occurred_at: T+0 of the replay's clock."""
    found = [
        r["value"]["occurred_at"]
        for rows in frames_by_table.get("hazard_events", [])
        for r in rows
        if r.get("value") and r["value"].get("is_drill") and r["value"].get("occurred_at")
    ]
    return min(found, key=parse_stamp) if found else None


def build(
    snapshots: Path,
    out: Path,
    names: list[str],
    *,
    date: str,
    utc_offset_h: float,
    decisions: Path | None = None,
) -> dict:
    times = [frame_time(n, date, utc_offset_h) for n in names]
    tables = sorted({p.stem for n in names for p in (snapshots / n).glob("*.jsonl")} - {"decisions"})
    frames_by_table = {t: [read_rows(snapshots / n / f"{t}.jsonl") for n in names] for t in tables}
    lines = {t: spans(frames) for t, frames in frames_by_table.items()}
    if decisions:
        lines["decisions"] = decision_lines(read_rows(decisions), times)
    start = drill_start(frames_by_table)
    manifest = {
        "about": "Offline replay of a recorded drill (DRILL data, fictional facilities), by scripts/drill_timeline.py",
        "drill_start": start and parse_stamp(start).strftime(STAMP),
        "frames": [t.strftime(STAMP) for t in times],
        "snapshots": names,
    }
    out.mkdir(parents=True, exist_ok=True)
    for table, rows in lines.items():
        text = "".join(json.dumps(r) + "\n" for r in rows)
        (out / f"{table}.jsonl").write_text(text, encoding="utf-8", newline="\n")
    (out / "timeline.json").write_text(json.dumps(manifest, indent=1) + "\n", encoding="utf-8", newline="\n")
    return {"frames": len(names), "lines": {t: len(r) for t, r in lines.items()}}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m scripts.drill_timeline", description=__doc__.splitlines()[0])
    p.add_argument("snapshots", type=Path, help="directory of snapshot directories named HHMMSS (local time)")
    p.add_argument("out", type=Path, help="timeline directory to write")
    p.add_argument("--date", required=True, help="the snapshots' local date, YYYY-MM-DD")
    p.add_argument("--utc-offset", type=float, required=True, help="the snapshots' local UTC offset in hours, e.g. -8")
    p.add_argument("--first", required=True, help="first snapshot to include (HHMMSS)")
    p.add_argument("--last", required=True, help="last snapshot to include (HHMMSS)")
    p.add_argument("--every", type=int, default=1, help="keep every Nth snapshot between them")
    p.add_argument("--keep", default="", help="comma-separated snapshots always included (the drill's beats)")
    p.add_argument("--decisions", type=Path, help="decisions.jsonl to spread over the frames by decided_at")
    args = p.parse_args(argv)
    names = select_frames(
        [d.name for d in args.snapshots.iterdir() if d.is_dir()],
        args.first,
        args.last,
        args.every,
        [k for k in args.keep.split(",") if k],
    )
    if not names:
        sys.exit(f"no snapshot directories between {args.first} and {args.last} in {args.snapshots}")
    summary = build(
        args.snapshots, args.out, names, date=args.date, utc_offset_h=args.utc_offset, decisions=args.decisions
    )
    print(f"{summary['frames']} frames -> {args.out}: {summary['lines']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
