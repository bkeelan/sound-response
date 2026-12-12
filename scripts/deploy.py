#!/usr/bin/env python3
"""
Deploy Sound Response to Confluent Cloud.

Runs, in order:
  1. terraform/core           - environment, cluster, Flink pool, service accounts, API keys, RTCE reader.
  2. terraform/sound-response - the Sound Response pipeline: source tables, Flink SQL statements, Lightning Tables.
  3. The Global API key for Lightning/RTCE reads, then the Flink connection ('rtce-connection') that the
     streaming agents' tools use to reach the Real-Time Context Engine.

AWS-only by design (RTCE + Flink Native Inference are AWS-only), so there is no cloud or region choice.
Resource names use TF_VAR_resource_prefix from credentials.env, or DEFAULT_PREFIX when unset (saved on first run
so later runs keep the same names), plus a random suffix. Set TF_VAR_deployment_name for fixed names such as
SOUND-RESPONSE-ENV and SOUND-RESPONSE-CLUSTER.

Usage:
  uv run deploy               # interactive; the only command a person needs
  uv run deploy --environment env-xxxxx   # deploy into an existing environment
  uv run deploy --allow-second-environment   # create a new one although a Sound Response one exists
  uv run deploy --automated   # bots: non-interactive from credentials.env, registers Claude Code
  uv run deploy --testing     # bots: non-interactive from credentials.env, no MCP registration
  uv run destroy --testing    # the matching teardown with no prompts; keeps credentials.env
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

from dotenv import dotenv_values, set_key

from scripts import existing_env, processes, setup_rtce
from scripts.credentials import (
    generate_confluent_api_keys,
    load_or_create_credentials_file,
)
from scripts.login_checks import check_confluent_login, ensure_confluent_login, prompt_and_save_login
from scripts.terraform import get_project_root, run_terraform_output
from scripts.terraform_runner import run_terraform
from scripts.tfvars import write_tfvars_for_deployment
from scripts.ui import prompt_with_default, prompt_yes_no

DEFAULT_REGION = "us-east-1"  # RTCE-supported; Confluent-hosted Claude available here
DEFAULT_PREFIX = "sound-response"
LAB = "sound-response"  # the pipeline's Terraform root is terraform/sound-response, built on terraform/core
LAB_NAME = "Sound Response"
LAB_ROOT = "sound-response"
TARGETS = ["core", LAB_ROOT]  # Terraform roots, applied in order; destroy reverses them
DEPLOYED_AS = "CONFLUENT_DEPLOYED_AS"  # credentials.env: the email the last deploy ran as
DEPLOYED_ORG = "CONFLUENT_DEPLOYED_ORG"  # and its organization: one email can be in several

# Module-level buffer for Plan B fallback when set_key() fails (e.g. Windows locks).
_pending_writes: dict = {}
_write_failed: bool = False


def _save_env_safe(creds_file, key: str, value: str) -> None:
    """Write a key to credentials.env with retry + in-memory fallback."""
    global _write_failed
    if _write_failed:
        _pending_writes[key] = value
        return
    for attempt in range(3):
        try:
            result = set_key(str(creds_file), key, value)
        except OSError:  # Windows: antivirus or a sync client holding credentials.env open for a moment
            result = (None, key, value)
        if result[0] is not None:
            check = dotenv_values(str(creds_file))
            if check.get(key) == value:
                return
        if attempt < 2:
            time.sleep(0.3 * (attempt + 1))
    _write_failed = True
    _pending_writes[key] = value


def _flush_pending_writes(creds_file, required: bool = True) -> None:
    """Bulk-write any buffered credentials (Plan B), retrying a file another program holds open.

    required=False (after Ready): this run already holds the values, so a still-locked file only warns.
    """
    global _write_failed
    if not _pending_writes:
        return
    error, existing = None, None
    for attempt in range(3):
        try:
            if existing is None:  # read once: a failed attempt may have truncated the file
                existing = dotenv_values(str(creds_file)) if creds_file.exists() else {}
            _write_pending(creds_file, existing)
            error = None
            break
        except Exception as exc:  # Windows: OneDrive or antivirus holding credentials.env open
            error = exc
            time.sleep(0.5 * (attempt + 1))
    if error is not None:
        if required:
            print(f"\n✗ Could not write credentials.env: {error}", file=sys.stderr)
            sys.exit(1)
        print(
            f"⚠ credentials.env is busy, so these settings weren't saved: {', '.join(_pending_writes)}. "
            "This deploy still uses them; rerun `uv run deploy` later to save them."
        )
        return
    _pending_writes.clear()
    _write_failed = False  # the file is writable again: later saves go straight to it


def _post_ready_flush_required() -> bool:
    """After Ready, only the deploying account's email and org may go unsaved (destroy then just asks to delete
    the key by hand). Anything else, like the environment ID, must reach credentials.env
    before Terraform runs: without it the next deploy would build a second environment."""
    return bool(set(_pending_writes) - {DEPLOYED_AS, DEPLOYED_ORG})


def _write_pending(creds_file, existing: dict) -> None:
    existing = {**existing, **_pending_writes}
    with open(creds_file, "w", encoding="utf-8", newline="\n") as f:
        for k, v in existing.items():  # double-quoted with escapes, so a ' or " in a password survives
            escaped = (v or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
            f.write(f'{k}="{escaped}"\n')
    check = dotenv_values(str(creds_file))
    for k, v in _pending_writes.items():
        if check.get(k) != v:
            raise ValueError(f"Read-back verification failed for {k}")


def _check_writable(root) -> None:
    """Stop before any prompt or Terraform run if the checkout can't be written to.

    Without this, a read-only folder lets deploy run on in memory, then Terraform can't save its
    state and later commands fail with "state not found".
    """
    problems = []
    creds_file = root / "credentials.env"
    if creds_file.exists() and not os.access(creds_file, os.W_OK):
        problems.append(f"  - {creds_file}: not writable")
    for folder in (root, *(root / "terraform" / name for name in ("core", LAB_ROOT))):
        if not folder.exists():
            continue
        probe = folder / ".write-check"
        try:
            probe.write_text("", encoding="utf-8")
            probe.unlink()
        except OSError as e:
            problems.append(f"  - {folder}: {e.strerror or e}")
    if problems:
        print("✗ Deploy needs to write credentials.env and Terraform state, but cannot write to:")
        print("\n".join(problems))
        if sys.platform == "win32":
            print(
                "\nClone the repo into a folder you own, such as your user folder (cd $HOME), and deploy from there."
                "\nIf the folder is in OneDrive or held open by another program, close that program or move the clone."
            )
            sys.exit(1)
        quoted = shlex.quote(str(root))
        print("\nTry this, then run `uv run deploy` again:")
        print(f"  chmod -R u+w {quoted}")
        print(
            "If that says 'Operation not permitted' or the folder belongs to another user "
            "(for example it was cloned with sudo), take ownership instead:"
        )
        print(f'  sudo chown -R "$(whoami)" {quoted}')
        print("Or clone the repo into a folder you own, such as your home folder, and deploy from there.")
        sys.exit(1)


def _deploy(root, targets) -> None:
    print("\n=== Starting Deployment ===")
    for env in targets:
        env_path = root / "terraform" / env
        if not env_path.exists():
            print(f"Warning: {env_path} does not exist, skipping.")
            continue
        if not run_terraform(env_path):
            print(f"\nDeployment failed at {env}. Stopping.")
            sys.exit(1)
        if env == "core":
            # The pipeline's CREATE TOOL statement names `rtce-connection` and fails if it is missing, so the
            # connection must exist before the sound-response root is applied, not after (_finish repeats it).
            _prepare_agent_connection(root)
    print("\n✓ All deployments completed successfully!")


def _existing_environment(args, creds_file, creds: dict, *, interactive: bool, save: bool = True) -> str:
    """Choose the existing environment to deploy into ("" for a new one) and check it before Terraform runs."""
    outputs = setup_rtce._read_core_tf_outputs(creds_file)
    # A redeploy of a new-environment checkout keeps today's flow: no question (a saved ID still gets checked).
    ask = interactive and not (outputs and not outputs.get("existing_environment"))
    env_id = existing_env.choose(args.environment, creds_file, creds, interactive=ask, full=False, save=False)
    existing_env.check_flow_switch(env_id, outputs)
    if env_id:
        user_id = existing_env.preflight(env_id)
        if save:  # only an ID that passed the checks is remembered; people's once they confirm Ready
            existing_env.save(creds_file, creds, env_id)
        os.environ["TF_VAR_user_id"] = user_id  # never saved: core needs it each run to own the keys
        os.environ[existing_env.ENV_KEY] = env_id
        print(f"✓ Deploying into your existing environment {env_id}")
    return env_id


COST_REMINDER = (
    "Cost reminder: Flink compute is billed per CFU-hour while statements run, and the compute pool is capped "
    "at max_cfu 10. See the Confluent console price list. Run `uv run destroy` (or `uv run stop`) when you "
    "are not working."
)


def _guard_second_environment(args, creds: dict, env_id: str, root) -> None:
    """Refuse to create a second Sound Response environment; print the cost reminder before Terraform."""
    state = root / "terraform" / "core" / "terraform.tfstate"
    existing_env.check_no_second_environment(
        creds, DEFAULT_PREFIX, env_id=env_id, has_state=_has_resources(state), allow=args.allow_second_environment
    )
    print(f"\n{COST_REMINDER}")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=f"Deploy {LAB_NAME}")
    parser.add_argument(
        "--automated",
        action="store_true",
        help="Bots: load credentials.env, skip prompts, register the RTCE MCP server with Claude Code",
    )
    parser.add_argument(
        "--testing",
        action="store_true",
        help="Bots: load credentials.env, skip prompts, no MCP registration",
    )
    parser.add_argument(
        "--environment",
        metavar="ENV_ID",
        help="Deploy into this existing environment (saved for later runs)",
    )
    parser.add_argument(
        "--allow-second-environment",
        action="store_true",
        help="Create a new environment even though this account already has a Sound Response one",
    )
    args = parser.parse_args(argv)
    if args.automated and args.testing:
        parser.error("--automated and --testing are mutually exclusive")
    return args


def main():
    args = _parse_args()

    print(f"=== {LAB_NAME} - Deploy ===")
    root = get_project_root()
    _check_writable(root)

    # ---- Non-interactive -------------------------------------------------
    if args.automated or args.testing:
        creds_file = root / "credentials.env"
        if not creds_file.exists():
            print("Error: credentials.env not found. Run `uv run deploy` interactively first.")
            sys.exit(1)
        creds = dotenv_values(str(creds_file))

        missing = [
            label
            for key, label in {
                "TF_VAR_confluent_cloud_api_key": "Confluent Cloud API Key",
                "TF_VAR_confluent_cloud_api_secret": "Confluent Cloud API Secret",
            }.items()
            if not (creds.get(key) or "").strip()
        ]
        if missing:
            print("Error: credentials.env is missing:")
            for m in missing:
                print(f"  - {m}")
            sys.exit(1)

        region = creds.get("TF_VAR_cloud_region", DEFAULT_REGION) or DEFAULT_REGION
        prefix = creds.get("TF_VAR_resource_prefix", "") or ""
        _flush_pending_writes(creds_file)
        ensure_confluent_login(creds)
        env_id = _existing_environment(args, creds_file, creds, interactive=False)
        _guard_second_environment(args, creds, env_id, root)
        print(f"✓ Credentials loaded. Region: {region}. Deploying: {', '.join(TARGETS)}\n")
        write_tfvars_for_deployment(root, region, creds, resource_prefix=prefix)
        for key, value in creds.items():
            if value:
                os.environ[key] = value
        _deploy(root, TARGETS)
        _finish(root)
        return

    # ---- Interactive -----------------------------------------------------
    creds_file, creds = load_or_create_credentials_file(root)

    _sign_in(creds_file, creds)
    email = _signed_in_email()
    print(f"\n✓ Signed in as {email}" if email else "\n✓ Signed in to Confluent Cloud")
    org = existing_env.signed_in_org_id()
    _check_deploying_account(creds_file, creds, email, org)
    env_id = _existing_environment(args, creds_file, creds, interactive=True, save=False)
    _guard_second_environment(args, creds, env_id, root)

    # No prompt: us-east-1 unless the user set TF_VAR_cloud_region in credentials.env.
    region = creds.get("TF_VAR_cloud_region") or DEFAULT_REGION

    # No prompt: reuse the saved prefix, else the default. Persisting it keeps
    # resource names stable if DEFAULT_PREFIX changes later.
    prefix = creds.get("TF_VAR_resource_prefix", "") or DEFAULT_PREFIX
    _save_env_safe(creds_file, "TF_VAR_resource_prefix", prefix)

    deployed = _has_resources(creds_file.parent / "terraform" / "core" / "terraform.tfstate")
    api_key, api_secret = _cloud_api_key(creds, prefix, env_id, deployed=deployed, email=email, org=org)
    _save_env_safe(creds_file, "TF_VAR_confluent_cloud_api_key", api_key)
    _save_env_safe(creds_file, "TF_VAR_confluent_cloud_api_secret", api_secret)

    _flush_pending_writes(creds_file)

    final_creds = dotenv_values(creds_file)

    print()
    if not prompt_yes_no(_ready_question(env_id, region, final_creds, deployed)):
        print("Deployment cancelled.")
        sys.exit(0)
    # Saved only now, so answering "n" leaves nothing behind for the next run to reuse without asking.
    if env_id:
        _save_env_safe(creds_file, existing_env.ENV_KEY, env_id)
        final_creds[existing_env.ENV_KEY] = env_id
    if email:  # names the account if a later deploy is signed in to another one (see _check_deploying_account)
        _save_env_safe(creds_file, DEPLOYED_AS, email)
    if org:
        _save_env_safe(creds_file, DEPLOYED_ORG, org)
    # Windows: saves held back by a locked credentials.env
    _flush_pending_writes(creds_file, required=_post_ready_flush_required())

    write_tfvars_for_deployment(root, region, final_creds, resource_prefix=prefix)
    for key, value in final_creds.items():
        if value:
            os.environ[key] = value
    _deploy(root, TARGETS)
    _finish(root)


def _ready_question(env_id: str, region: str, creds: dict, deployed: bool = False) -> str:
    """The one-line summary people confirm: any fixed name, where, and region.

    deployed: core already has an environment here, so the pipeline goes into it."""
    fixed = (creds.get("TF_VAR_deployment_name") or "").strip()
    named = f" as {fixed.upper()}" if fixed else ""
    where = f"environment {env_id}" if env_id else "your current environment" if deployed else "a new environment"
    return f"Ready to deploy {LAB_NAME}{named} into {where} in {region}?"


def _finish(root) -> None:
    """Save the Global API key for Lightning/RTCE reads and create the Flink connection the agents' tools use.

    E0-2 adds the data feeds, Lightning Tables and RTCE topic enablement, and agent statements after this.
    """
    print("\n=== Saving the Lightning and RTCE API key ===")
    creds_file = root / "credentials.env"
    creds = dotenv_values(str(creds_file))
    if not setup_rtce.ensure_global_key(creds_file, creds):
        print("⚠ No Global API key yet. Rerun `uv run deploy` to try again.")
    _create_agent_connection(root)
    _print_env_name(root)


def _prepare_agent_connection(root) -> None:
    """Global API key and `rtce-connection` right after core exists, ahead of the pipeline's agent statements."""
    print("\n=== Preparing the RTCE connection for the agents ===")
    creds_file = root / "credentials.env"
    creds = dotenv_values(str(creds_file))
    if not setup_rtce.ensure_global_key(creds_file, creds):
        print("⚠ No Global API key yet; the agent tool statement will fail until the connection exists.")
        return
    _create_agent_connection(root)


def _create_agent_connection(root) -> bool:
    """Create the Flink connection to RTCE ('rtce-connection') that the streaming agents' tools use."""
    creds_file = root / "credentials.env"
    creds = dotenv_values(str(creds_file))
    infra = setup_rtce.core_infra(creds_file)
    key, secret = creds.get("CONFLUENT_RTCE_API_KEY") or "", creds.get("CONFLUENT_RTCE_API_SECRET") or ""
    if infra and key and secret and setup_rtce.create_agent_connection(infra, key, secret):
        print(f"✓ Flink connection '{setup_rtce.AGENT_CONNECTION}' reaches RTCE")
        return True
    print("⚠ The Flink connection to RTCE was not created. Rerun `uv run deploy` to try again.")
    return False


def _has_resources(state: Path) -> bool:
    """Whether a Terraform state holds real resources. A failed first apply can leave a state with none."""
    try:
        data = json.loads(state.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return any(r.get("mode") == "managed" and r.get("instances") for r in data.get("resources") or [])


def _sign_in(creds_file, creds: dict) -> None:
    """Ask for the Confluent login only when the CLI isn't signed in and none is saved in credentials.env.

    A saved login that stopped working (a changed password) is asked for again by ensure_confluent_login.
    """
    prompted = False
    if not (creds.get("CONFLUENT_EMAIL") and creds.get("CONFLUENT_PASSWORD")) and not check_confluent_login():
        prompt_and_save_login(creds_file, creds)
        prompted = True
    ensure_confluent_login(creds, creds_file, interactive=not prompted)


def _signed_in_email() -> str:
    """The email the Confluent CLI is signed in with, or ""."""
    return existing_env.signed_in_email()


def _key_in_signed_in_account(key: str) -> bool:
    """Whether the Confluent CLI's signed-in account can see this API key.

    Only "forbidden" or "not found" means it can't. Any other failure (a network blip, a timeout) stops deploy:
    replacing the key then would leave the old one behind, where destroy can no longer delete it.
    """
    try:
        result = subprocess.run(
            [processes.exe("confluent"), "api-key", "describe", key, "-o", "json"],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
    except (OSError, subprocess.SubprocessError) as exc:
        sys.exit(f"Couldn't check your saved API key ({exc}). Check your connection and rerun `uv run deploy`.")
    if result.returncode == 0:
        return True
    error = (result.stderr or "").strip()
    if any(word in error.lower() for word in ("forbidden", "not found", "does not exist")):
        return False
    first_line = error.splitlines()[0] if error else f"exit code {result.returncode}"
    sys.exit(f"Couldn't check your saved API key ({first_line}). Check your connection and rerun `uv run deploy`.")


def _check_deploying_account(creds_file, creds: dict, email: str, org: str = "") -> None:
    """Stop early when this folder's deployment came from another account or organization, before the environment
    check, whose "Can't find env-x" wouldn't say which account to sign in to."""
    why = existing_env.account_mismatch(creds, email, org)
    if why and _has_resources(Path(creds_file).parent / "terraform" / "core" / "terraform.tfstate"):
        sys.exit(f"{why}, or run `uv run destroy` first.")


def _cloud_api_key(
    creds: dict, prefix: str, env_id: str, deployed: bool = False, email: str = "", org: str = ""
) -> tuple[str, str]:
    """The saved Cloud API key, or a new one owned by the signed-in user. Asks only when creating one fails.

    Reusing it keeps keys from piling up (Confluent allows 10 per user; a full destroy deletes it). A saved key
    the signed-in account can't see (another Confluent account, or deleted) is replaced: Terraform would build
    with the wrong account.
    Unless this folder has a deployment from another account: it needs its own key, so deploy stops instead.
    Signed in as the account that deployed (the saved email), the key was deleted: a new one is safe.
    """
    key = (creds.get("TF_VAR_confluent_cloud_api_key") or "").strip()
    secret = (creds.get("TF_VAR_confluent_cloud_api_secret") or "").strip()
    if key and secret:
        if _key_in_signed_in_account(key):
            print("✓ Using your saved API key")
            return key, secret
        owner = (creds.get(DEPLOYED_AS) or "").strip()
        why = existing_env.account_mismatch(creds, email, org)
        same_account = bool(owner and email and not why)
        if deployed and not same_account:
            if why:
                sys.exit(f"{why}, or run `uv run destroy` first.")
            sys.exit(
                "This folder has a deployment, and its saved API key no longer works. Sign in to the Confluent "
                "account that deployed it (`confluent login`), or run `uv run destroy` first. If you are signed in "
                "to that account and the key was deleted, delete the TF_VAR_confluent_cloud_api_key and "
                "TF_VAR_confluent_cloud_api_secret lines in credentials.env and rerun."
            )
        print(
            "Your saved API key no longer exists; creating a new one."
            if same_account
            else f"Your saved API key {key} belongs to another Confluent account; creating a new one. "
            f"To remove it, sign in to that account and run `confluent api-key delete {key}`."
        )
    key, secret = generate_confluent_api_keys(prefix)
    if key and secret:
        return key, secret
    role = "EnvironmentAdmin" if env_id else "OrganizationAdmin"
    print(f"✗ Could not create an API key; enter an existing {role} key.")
    return (
        prompt_with_default("Confluent Cloud API Key", ""),
        prompt_with_default("Confluent Cloud API Secret", "", secret=True),
    )


def _env_hint(name: str) -> str:
    """How to set an environment variable in this computer's usual shell, for messages."""
    return f"`$env:{name} = '...'`" if sys.platform == "win32" else f"`export {name}=...`"


def _print_env_name(root) -> None:
    core_state = root / "terraform" / "core" / "terraform.tfstate"
    if not core_state.exists():
        return
    try:
        outputs = run_terraform_output(core_state)
        if "confluent_environment_display_name" in outputs:
            print(f"\nEnvironment name: {outputs['confluent_environment_display_name']}")
        if "confluent_kafka_cluster_display_name" in outputs:
            print(f"Cluster name: {outputs['confluent_kafka_cluster_display_name']}")
    except Exception as e:
        print(f"\n⚠ Could not read Terraform outputs: {e}")


if __name__ == "__main__":
    main()


if __name__ == "__main__":
    main()
