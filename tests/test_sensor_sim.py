"""The detector simulator on the drill's own seed-42 telemetry (SIMULATED data only)."""

import pytest

from scripts import sensor_sim

# Passing parameters found by sweeping seeds 1-5: the documented defaults (window 20, threshold 3.0) flag a quiet
# bridge: the MAD of 20 points of 0.01-0.03 g uniform noise is occasionally tiny, so the upper bound dips under 0.03.
TUNED = dict(window=40, threshold=4.0, impute=False, rule=0.2)
DEFAULTS = dict(window=sensor_sim.DEFAULT_WINDOW, threshold=sensor_sim.DEFAULT_THRESHOLD, impute=False, rule=0.2)


@pytest.fixture(scope="module")
def tuned():
    return sensor_sim.simulate(42, **TUNED)


def test_tuned_parameters_pass_every_check(tuned):
    assert all(sensor_sim.checks(tuned).values()), sensor_sim.checks(tuned)


@pytest.mark.parametrize("seed", [1, 2, 3, 4, 5, 42])
def test_tuned_parameters_pass_across_seeds(seed):
    assert all(sensor_sim.checks(sensor_sim.simulate(seed, **TUNED)).values())


def test_f097_is_caught_by_the_model_never_the_rule(tuned):
    r = tuned["F-097"]
    assert r["ml_flags"] > 0 and r["rule_flags"] == 0
    assert r["by"] == "model"


def test_rule_bridges_flag_at_the_quake(tuned):
    for fid in ("F-065", "F-070", "F-071"):
        assert tuned[fid]["rule_flags"] > 0
        assert tuned[fid]["first_flag_s"] == 180
        assert tuned[fid]["starts"] == 1


def test_quiet_bridges_never_flag(tuned):
    for fid in ("F-041", "F-025", "F-109", "F-009"):
        assert tuned[fid]["first_flag_s"] is None


def test_defaults_still_catch_the_spikes_even_where_they_overflag():
    r = sensor_sim.simulate(42, **DEFAULTS)
    assert r["F-097"]["rule_flags"] == 0 and r["F-097"]["ml_flags"] > 0
    assert all(r[f]["starts"] == 1 for f in ("F-065", "F-070", "F-071", "F-097"))


def test_warm_up_never_flags_by_model():
    scored = sensor_sim.score_series([(i * 5, 0.02 if i < 19 else 5.0) for i in range(20)], window=20)
    assert not scored[-1].by_ml and scored[-1].upper is None
    assert scored[-1].by_rule


def test_model_flags_upward_only():
    series = [(i * 5, 0.02 + 0.001 * (i % 3)) for i in range(30)]
    assert sensor_sim.score_series([*series, (150, 0.0)], window=20)[-1].by_ml is False
    assert sensor_sim.score_series([*series, (150, 0.1)], window=20)[-1].by_ml is True


def test_start_needs_two_quiet_minutes():
    def s(t, flag):
        return sensor_sim.Scored(t, 0.0, None, flag, False)

    scored = [s(0, True), s(60, True), s(120, False), s(179, True), s(300, True)]
    assert [x.t_s for x in sensor_sim.find_starts(scored)] == [0, 300]


def test_imputation_keeps_the_median_in_history():
    base = [(i * 5, 0.02) for i in range(20)]
    spike = [(100 + i * 5, 1.0) for i in range(10)]
    plain = sensor_sim.score_series(base + spike, window=20, impute=False)
    imputed = sensor_sim.score_series(base + spike, window=20, impute=True)
    assert imputed[-1].upper <= plain[-1].upper
