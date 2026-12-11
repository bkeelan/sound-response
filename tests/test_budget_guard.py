"""Budget guardrails: no accidental second environment, and a cost reminder before Terraform."""

import argparse

import pytest

from scripts import deploy, existing_env

ENVS = [{"id": "env-aaa11", "name": "Other"}, {"id": "env-bbb22", "name": "SOUND-RESPONSE-ENV"}]


@pytest.fixture
def listed(monkeypatch):
    monkeypatch.setattr(existing_env, "list_environments", lambda: ENVS)


def _check(**kw):
    args = {"env_id": "", "has_state": False, "allow": False, **kw}
    existing_env.check_no_second_environment({}, deploy.DEFAULT_PREFIX, **args)


def test_a_create_is_refused_when_an_environment_exists(listed):
    with pytest.raises(SystemExit) as e:
        _check()
    message = str(e.value)
    assert "env-bbb22" in message and "SOUND-RESPONSE-ENV" in message
    assert "--environment env-bbb22" in message and "--allow-second-environment" in message


def test_the_default_random_suffix_name_matches(monkeypatch):
    monkeypatch.setattr(
        existing_env, "list_environments", lambda: [{"id": "env-c", "name": "sound-response-ab12cd34-env"}]
    )
    with pytest.raises(SystemExit):
        _check()


def test_an_unrelated_environment_is_fine(monkeypatch):
    monkeypatch.setattr(existing_env, "list_environments", lambda: [{"id": "env-c", "name": "staging"}])
    _check()


def test_an_update_of_this_checkouts_state_is_not_refused(listed):
    _check(has_state=True)


def test_environment_flag_and_allow_flag_skip_the_check(monkeypatch):
    def boom():
        raise AssertionError("must not list")

    monkeypatch.setattr(existing_env, "list_environments", boom)
    _check(env_id="env-bbb22")
    _check(allow=True)


def test_an_unlistable_account_does_not_block(monkeypatch):
    monkeypatch.setattr(existing_env, "list_environments", lambda: None)
    _check()


def test_list_environments_parses_cli_json(monkeypatch):
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: [{"id": "env-1", "name": "x"}, {"name": "no id"}, "junk"])
    assert existing_env.list_environments() == [{"id": "env-1", "name": "x"}]
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: None)
    assert existing_env.list_environments() is None


def test_guard_prints_reminder_without_a_dollar_figure(listed, tmp_path, capsys):
    args = argparse.Namespace(allow_second_environment=True)
    deploy._guard_second_environment(args, {}, "", tmp_path)
    out = capsys.readouterr().out
    assert "CFU-hour" in out and "max_cfu 10" in out and "uv run stop" in out and "price list" in out
    assert "$" not in out


def test_guard_refuses_without_state_but_not_with_it(listed, tmp_path):
    args = argparse.Namespace(allow_second_environment=False)
    with pytest.raises(SystemExit):
        deploy._guard_second_environment(args, {}, "", tmp_path)
    state = tmp_path / "terraform" / "core" / "terraform.tfstate"
    state.parent.mkdir(parents=True)
    state.write_text('{"resources":[{"mode":"managed","instances":[{}]}]}', encoding="utf-8")
    deploy._guard_second_environment(args, {}, "", tmp_path)


def test_allow_flag_parses():
    assert deploy._parse_args(["--allow-second-environment"]).allow_second_environment is True
