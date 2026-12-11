"""Files that hold secrets stay owner-only, and the Cloud API key is not copied into terraform.tfvars."""

import stat
import sys

import pytest

from scripts import credentials, processes, tfvars

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="owner_only is a no-op on Windows")


def _mode(path):
    return stat.S_IMODE(path.stat().st_mode)


@posix_only
def test_owner_only_sets_0600_and_skips_missing(tmp_path):
    secret = tmp_path / "secret"
    secret.write_text("x", encoding="utf-8")
    secret.chmod(0o644)
    processes.owner_only(secret, tmp_path / "missing")
    assert _mode(secret) == 0o600


@posix_only
@pytest.mark.parametrize("exists", [True, False])
def test_credentials_file_is_owner_only(tmp_path, exists):
    creds = tmp_path / "credentials.env"
    if exists:
        creds.write_text("TF_VAR_cloud_region=us-east-1\n", encoding="utf-8")
        creds.chmod(0o644)
    path, _ = credentials.load_or_create_credentials_file(tmp_path)
    assert _mode(path) == 0o600


@posix_only
def test_tfvars_and_backup_are_owner_only(tmp_path):
    path = tmp_path / "terraform.tfvars"
    assert tfvars.write_tfvars_file(path, 'cloud_region = "us-east-1"\n')
    assert tfvars.write_tfvars_file(path, 'cloud_region = "us-east-2"\n')
    assert _mode(path) == 0o600
    assert _mode(path.with_suffix(".tfvars.backup")) == 0o600


def test_core_tfvars_carry_no_api_key(tmp_path):
    (tmp_path / "terraform" / "core").mkdir(parents=True)
    creds = {"TF_VAR_confluent_cloud_api_key": "KEY1", "TF_VAR_confluent_cloud_api_secret": "SECRET1"}
    tfvars.write_tfvars_for_deployment(tmp_path, "us-east-1", creds, resource_prefix="sound-response")
    content = (tmp_path / "terraform" / "core" / "terraform.tfvars").read_text(encoding="utf-8")
    assert "KEY1" not in content and "SECRET1" not in content
    assert "confluent_cloud_api" not in content
    assert 'cloud_region = "us-east-1"' in content
