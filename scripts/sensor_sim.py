"""Local simulator of the sensor-anomaly detector, to check detection parameters in seconds before a paid cloud session.

SIMULATED: runs the drill's own generator in-process (`drill.build_events`, sensor telemetry only) and replays each
bridge's readings through a local copy of the two Flink statements' logic:

1. Scoring per bridge in timestamp order: `by_rule = accel_g > rule`; `by_ml` = the model flags the reading AND
   accel_g is above its upper bound (upward only, so a drop never opens an episode).
2. Episode START: the first flagged reading (by_ml or by_rule) of a bridge that has no other flag in the previous
   two minutes.

The model mirrors ML_DETECT_ANOMALIES_ROBUST (Open Preview) in scalar mode as its documentation describes it:
forecast_value is the median of the last `window` points, lower/upper are forecast_value -/+ threshold * robust sigma,
and is_anomaly is NULL until `window` points have been seen. Defaults are window 20 and threshold 3.0.
Assumptions, because the documentation does not say:
* robust sigma = 1.4826 * MAD (the normal-consistency constant), taken from the usual definition.
* the window holds the points before the current one, so a reading is never part of its own bound.
* imputeOutliers=TRUE replaces a flagged point by the window median in the history used for later points
  (the documentation names the option but not its scalar semantics or its default).
* a zero MAD yields zero-width bounds, so any deviation flags.

It does NOT mirror ML_DETECT_ANOMALIES (the GA ARIMA function): its behaviour on these series is settled only in the
cloud, and a pass here says nothing about it.
"""

import argparse
import statistics
from dataclasses import dataclass
from datetime import datetime, timezone

from scripts import drill

MAD_TO_SIGMA = 1.4826
DEFAULT_WINDOW = 20
DEFAULT_THRESHOLD = 3.0
QUIET_S = 120  # a flag opens a new episode only when the bridge's previous flag is at least this far back
BANNER = "SIMULATED: local detector simulation, not Flink output."


@dataclass(frozen=True)
class Scored:
    t_s: int
    accel_g: float
    upper: float | None  # None during warm-up
    by_rule: bool
    by_ml: bool

    @property
    def flagged(self) -> bool:
        return self.by_rule or self.by_ml


def score_series(
    readings: list[tuple[int, float]],
    window: int = DEFAULT_WINDOW,
    threshold: float = DEFAULT_THRESHOLD,
    impute: bool = False,
    rule: float = drill.RULE_ACCEL_G,
) -> list[Scored]:
    """Score one bridge's (t_s, accel_g) readings, which must be ordered by time."""
    history: list[float] = []
    out = []
    for t_s, value in readings:
        upper = None
        by_ml = False
        centre = None
        outlier = False
        if len(history) >= window:
            recent = history[-window:]
            centre = statistics.median(recent)
            band = threshold * MAD_TO_SIGMA * statistics.median(abs(x - centre) for x in recent)
            upper = centre + band
            outlier = value > upper or value < centre - band
            by_ml = value > upper  # upward only: a drop is the model's anomaly but never the statement's flag
        out.append(Scored(t_s, value, upper, value > rule, by_ml))
        history.append(centre if impute and outlier else value)
    return out


def find_starts(scored: list[Scored], quiet_s: int = QUIET_S) -> list[Scored]:
    starts = []
    last_flag: int | None = None
    for s in scored:
        if not s.flagged:
            continue
        if last_flag is None or s.t_s - last_flag >= quiet_s:
            starts.append(s)
        last_flag = s.t_s
    return starts


def bridge_readings(seed: int, start: datetime | None = None) -> dict[str, list[tuple[int, float]]]:
    """Per-bridge (t_s, accel_g) from the drill generator, sensor telemetry only."""
    start = start or datetime(2026, 1, 1, tzinfo=timezone.utc)
    events = drill.build_events(start, seed=seed, sensor_only=True)
    series: dict[str, list[tuple[int, float]]] = {}
    for at, topic, key, value in events:
        if topic == "structure_telemetry":
            series.setdefault(key, []).append((int((at - start).total_seconds()), value["accel_g"]))
    return series


def simulate(seed: int, window: int, threshold: float, impute: bool, rule: float) -> dict[str, dict]:
    """Per bridge: max accel, first flag (time, by), START count and flags outside the spike window."""
    result = {}
    for fid, readings in sorted(bridge_readings(seed).items()):
        scored = score_series(readings, window, threshold, impute, rule)
        flagged = [s for s in scored if s.flagged]
        first = flagged[0] if flagged else None
        result[fid] = dict(
            max_accel=max(v for _, v in readings),
            first_flag_s=first.t_s if first else None,
            by="/".join(n for n, on in (("model", first.by_ml), ("threshold", first.by_rule)) if on) if first else "",
            starts=len(find_starts(scored)),
            outside=sum(1 for s in flagged if not drill.SPIKE_START_S <= s.t_s <= drill.SPIKE_END_S),
            rule_flags=sum(1 for s in flagged if s.by_rule),
            ml_flags=sum(1 for s in flagged if s.by_ml),
        )
    return result


def checks(result: dict[str, dict]) -> dict[str, bool]:
    """The four expectations of the scripted drill; F-097 is the one bridge only the model can catch."""

    def get(fid):
        return result.get(fid, dict(first_flag_s=None, rule_flags=0, ml_flags=0, starts=0, outside=0))

    rule_bridges = ["F-065", "F-070", "F-071"]
    quiet = ["F-041", "F-025", "F-109", "F-009"]
    spiked = [*rule_bridges, "F-097"]
    return {
        "F-097 by model only": get("F-097")["ml_flags"] > 0 and get("F-097")["rule_flags"] == 0,
        "rule bridges flagged": all(get(f)["rule_flags"] > 0 for f in rule_bridges),
        "quiet bridges never flagged": all(get(f)["first_flag_s"] is None for f in quiet),
        "one START per spiked bridge": all(get(f)["starts"] == 1 for f in spiked),
        "nothing outside spike window": all(r["outside"] == 0 for r in result.values()),
    }


def clock(t_s: int | None) -> str:
    return "-" if t_s is None else f"T+{t_s // 60:02d}:{t_s % 60:02d}"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="sensor-sim", description="Simulate sensor anomaly detection locally. " + BANNER)
    p.add_argument("--seed", type=int, default=drill.DEFAULT_SEED)
    p.add_argument("--window", type=int, default=DEFAULT_WINDOW)
    p.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD)
    p.add_argument("--impute", action=argparse.BooleanOptionalAction, default=False, help="imputeOutliers")
    p.add_argument("--rule", type=float, default=drill.RULE_ACCEL_G, help="accel_g threshold rule")
    args = p.parse_args(argv)
    print(BANNER)
    print(f"seed={args.seed} window={args.window} threshold={args.threshold} impute={args.impute} rule={args.rule}")
    result = simulate(args.seed, args.window, args.threshold, args.impute, args.rule)
    print(f"{'bridge':8} {'max g':>6} {'first flag':>10} {'by':>16} {'STARTs':>6} {'outside window':>14}")
    for fid, r in result.items():
        print(
            f"{fid:8} {r['max_accel']:6.3f} {clock(r['first_flag_s']):>10} {r['by'] or '-':>16} "
            f"{r['starts']:6d} {'YES' if r['outside'] else 'no':>14}"
        )
    for name, ok in checks(result).items():
        print(f"{'PASS' if ok else 'FAIL'}  {name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
