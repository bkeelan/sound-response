"""The CREATE TOOL statement needs `rtce-connection`, so deploy creates it between core and sound-response."""

from scripts import deploy


def test_connection_is_prepared_after_core_and_before_the_lab(monkeypatch, tmp_path):
    for name in ("core", "sound-response"):
        (tmp_path / "terraform" / name).mkdir(parents=True)
    events = []
    monkeypatch.setattr(deploy, "run_terraform", lambda path: events.append(f"apply {path.name}") or True)
    monkeypatch.setattr(deploy, "_prepare_agent_connection", lambda root: events.append("connection"))
    deploy._deploy(tmp_path, ["core", "sound-response"])
    assert events == ["apply core", "connection", "apply sound-response"]
