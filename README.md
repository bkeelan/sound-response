# Sound Response

*A Streamhouse for regional emergency operations in the Puget Sound area.*

Sound Response is a hackathon demo of a [Confluent Streamhouse](https://www.confluent.io): one place where real hazards and a simulated world are captured, processed, governed, and served as current state to people and AI agents.

- **Real hazards:** USGS earthquake GeoJSON and National Weather Service alerts for Washington flow into Kafka.
- **A simulated world:** fictional facilities, crews, shelters, and bridge sensors, plus a scripted earthquake drill.
- **Flink SQL** computes facility exposure and risk. **Lightning Tables** serve current state.
- **Streaming agents** (Claude via Flink Native Inference, with tools over the Real-Time Context Engine and MCP) dispatch crews, re-plan when conditions change, and write situation reports.
- A **FastAPI + Leaflet dispatch console** shows it all.

> [!IMPORTANT]
> **DRILL / SIMULATED.** The operator is a fictional regional emergency operations center. Every facility, crew, shelter, sensor, and the earthquake scenario are simulated and labeled DRILL or SIMULATED. No real agency, hospital, school, or company is named, and nothing here sends a real notification or dispatches a real resource. Real USGS and NWS data is shown as the hazard feed only; do not use this project for actual emergency decisions.

**Status: in progress.** Run end to end in Confluent Cloud: the hazard feeds, the scripted drill, the Flink SQL for exposure, facility state and zone impact, the Lightning Tables, and the console. The streaming agents are in progress: a managed Claude model with an MCP tool over `rtce-connection` and `CREATE AGENT` works in a spike, and the dispatch agent SQL is being written. [docs/runbook.md](./docs/runbook.md) walks through a full deploy, drill, verification and teardown.

## Prerequisites

1. A [Confluent Cloud](https://cnfl.io/learnwithcflt) account with a payment method, so deploy can create your cluster. Add one under **[Billing & payment](https://confluent.cloud/settings/billing/payment)** → **Payment details and contacts** → **Add credit card / bank account**. Free credit is used first. Don't create a cluster: deploy does.
2. [Git](https://git-scm.com), [uv](https://github.com/astral-sh/uv), [Terraform](https://github.com/hashicorp/terraform), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/overview.html).

    <details>
    <summary>for Mac</summary>

    No Homebrew yet? Install it from [brew.sh](https://brew.sh) first.

    ```bash
    brew install git uv
    brew tap hashicorp/tap
    brew install hashicorp/tap/terraform
    brew install --cask confluent-cli
    ```

    </details>

    <details>
    <summary>for Windows</summary>

    1. Open **PowerShell**: Start menu → type **PowerShell** → **Windows PowerShell**.
    2. Install the tools. If winget asks you to accept its terms, enter `Y`.

        ```powershell
        winget install --id Git.Git -e --scope user --source winget
        winget install --id astral-sh.uv -e --source winget
        winget install --id Hashicorp.Terraform -e --source winget
        winget install --id ConfluentInc.Confluent-CLI -e --source winget
        ```

    3. Close PowerShell and open a new window.
    4. When you clone the repo later, do it in your user folder (where PowerShell opens), not OneDrive or Documents. Long paths break the install.

    **Problems?**

    - **`winget` is not recognized:** install [App Installer](https://apps.microsoft.com/detail/9NBLGGH4NNS1) from the Microsoft Store, then open a new PowerShell window.
    - **winget fails with `0x8a15000f` (Data required by the source is missing):** run `Add-AppxPackage -Path https://cdn.winget.microsoft.com/cache/source.msix`, then run the installs again.
    - **winget is blocked on your laptop:** install [Git](https://git-scm.com/downloads/win), [uv](https://docs.astral.sh/uv/getting-started/installation/), [Terraform](https://developer.hashicorp.com/terraform/install), and the [Confluent CLI](https://docs.confluent.io/confluent-cli/current/install.html) from their download pages. Unzip Terraform and the Confluent CLI into one folder, move `confluent.exe` out of its `confluent` subfolder into that folder, add the folder to your `Path` (Start menu → **Edit environment variables for your account**), then open a new PowerShell window.
    - **Windows on Arm** (Surface Pro X, Copilot+ PCs): after you `cd sound-response`, run `uv venv --python cpython-3.12-windows-x86_64-none` once.

    </details>

## Quick start

```shell
git clone https://github.com/bkeelan/sound-response.git
cd sound-response
```

**Only if you signed up to Confluent Cloud with SSO:** sign in to the Confluent CLI first.

```shell
confluent login
```

Deploy:

```shell
uv run deploy
```

<details>
<summary>Deploy into an existing environment</summary>

```shell
uv run deploy --environment env-xxxxx
```

</details>

## Real hazard feeds

Poll the public USGS earthquake feed (past hour) and NWS active alerts for Washington into the `hazard_raw` topic:

```shell
uv run hazard-ingest
uv run hazard-ingest --once --dry-run tmp/hazard-dry-run
```

The second command makes one poll and writes `hazard_raw.jsonl` into that folder without producing anything. NWS requires a `User-Agent` header; the poller sends `sound-response-demo (contact: see repo)`, and you should put your own contact there (`USER_AGENT` in [`scripts/hazard_ingest.py`](./scripts/hazard_ingest.py)) if you run it for long. Please keep it to one poll per minute (the default; the poller refuses `--interval` below 30 seconds). Seen ids are remembered in `tmp/hazard_ingest.state.json`, so a restart does not re-emit them.

## Run the drill

The scripted earthquake drill seeds 120 fictional facilities, 20 crews and 4 shelters, then streams a 40-minute timeline (an M6.1 at T+3:00, an M5.4 at T+10:00, shelter S-02 full at T+15:30, expiry at T+40:00). Every hazard row is `SIMULATED` with `is_drill = true`. The timeline is in [docs/data-model.md](./docs/data-model.md).

```bash
uv run drill --drill --dry-run tmp/drill-out    # no Confluent Cloud needed: one JSONL file per topic
uv run drill --drill --speed 60 --auto-accept   # produce to your cluster, a minute per second
uv run drill --drill --reset                    # tombstone everything the drill wrote
```

The same commands work in Windows PowerShell. Without `--drill` the command prints a banner and exits. `--seed-only` writes just the facilities, crews and shelters, `--resume` continues on the original clock, and `--with-road` adds the T+25:00 road closure.

## Run the console

```bash
uv run drill --drill --dry-run tmp/drill-dry-run --speed 1000   # offline data, no Confluent Cloud
uv run console --fake tmp/drill-dry-run                         # http://127.0.0.1:8000
```

The same commands work in Windows PowerShell. Without `--fake`, `uv run console` reads the deployed Lightning Tables with the Global API key from `credentials.env` and writes operator ACCEPT/REJECT decisions to the `decisions` topic. It binds to 127.0.0.1 and has no login; keep it that way. Hazard attribution (USGS, NWS) appears only while a real hazard is on the map.

The dry run has no Flink, so every facility shows OK. To work on the console offline with real risk colors, zone counts and cards, save the deployed Lightning Tables during a cloud drill and replay them later:

```bash
uv run snapshot tmp/snap-t3m30           # Global API key + deployment ids, as uv run console
uv run console --fake tmp/snap-t3m30
```

The same commands work in Windows PowerShell. `snapshot` reads like `uv run console` does, with the Global API key from `credentials.env` and the deployment's ids from the Terraform state, and writes nothing to Kafka. It sends the same queries the console sends and writes one `<table>.jsonl` per table, so the replay shows what the live console showed at that moment. Use a new directory for each capture. Taking one at T+3:30, T+10:30, T+16 and T+40 of a drill covers the HIGH, re-plan and expiry states.

## Test the producers locally

A local Kafka broker and Schema Registry (Docker Compose) let you test the producers (`drill`, `hazard-ingest` and the console's decisions writer) for serialization, key-format and schema-registration bugs without spending Confluent Cloud credit.

```bash
docker compose up -d       # Kafka on localhost:9092, Schema Registry on localhost:8081
uv run local-topics        # create the 8 source topics, 1 partition each
uv run local-smoke         # produce with --local, read every topic back, print a table
docker compose down -v     # stop and delete the broker's data
```

The same commands work in Windows PowerShell. Add `--local` (or set `SOUND_RESPONSE_LOCAL=1`) to `uv run drill`, `uv run hazard-ingest` or `uv run console --fake DIR` to produce to the local broker. `uv run local-smoke` exits non-zero if a topic is empty or a record does not deserialize. Flink, Lightning Tables and the agents cannot run locally, and the local broker is never part of the demo data path. Locally the producers register their inline schemas; in the cloud the Flink tables own them, so a schema or key mismatch against the Flink DDL still only shows up on Confluent Cloud.

## Cost: running / paused / down

The whole budget is a signup credit, so know what is billing. Prices are on the Confluent console price list; none are quoted here.

| State | What is billed |
| --- | --- |
| Running | Flink statements and the compute pool (per CFU-hour while statements run; the pool is capped at 20 CFU), plus the Kafka cluster. |
| Paused (statements stopped, e.g. `uv run stop`) | The Kafka cluster still bills; Flink statement compute does not. |
| Down (`uv run destroy`) | Nothing. |

`uv run deploy` prints this reminder before Terraform runs. It also refuses to create a second Sound Response environment in an account that already has one; pass `--environment env-xxxxx` to deploy into the existing one, or `--allow-second-environment` to create another on purpose. Re-running deploy from the checkout that made the environment is an update and is never refused.

## Run Flink SQL from the terminal

```shell
uv run flink-sql spike.sql          # SELECT/SHOW/DESCRIBE run; CREATE/DROP/INSERT/ALTER ask first (or pass --yes)
```

Statements end with `;`. A line like `SET 'sql.snapshot.mode' = 'now';` applies to the statements after it (there is no RESET). Results print as plain text you can paste into a chat. Statements run as the same service account and catalog as the Terraform-managed ones, are named `cli-<timestamp>-<n>`, and any that is still running when the command ends (every unbounded `SELECT`, every `INSERT`) is deleted, so it stops billing; a pipeline you want to keep belongs in Terraform.

## Clean up

Check on a deployment, or pause its pipeline:

```shell
uv run status    # ✓/✗ per component; read-only, changes nothing
uv run stop      # stops every RUNNING Flink statement in the environment; safe to repeat
```

`status` prints `? unknown` for a component the Confluent CLI cannot report on (currently the agents).

Tear everything down. Enter `y` to confirm:

```shell
uv run destroy
```

## Attribution

Built on the [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) skeleton (deploy and destroy tooling, `terraform/core`, RTCE setup), used under the [Apache License 2.0](./LICENSE).
