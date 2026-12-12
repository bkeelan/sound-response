# Runbook: deploy, run the drill, verify, tear down

One pass from an empty Confluent Cloud account to a verified 40-minute drill on the console, then back to nothing. Run every command from the repo root. The commands are written to work in Windows PowerShell too.

Everything here is DRILL / SIMULATED data except the two public hazard feeds: the U.S. Geological Survey (USGS) earthquake feed and National Weather Service (NWS) alerts. Drill times are written T+3:00, three minutes after the drill starts.

## 0. Before you start

- Prerequisites and SSO login: [README](../README.md#prerequisites).
- Billing: note your credit balance (Billing & payment in the Confluent console). A deployment bills while it exists; see the [cost table](../README.md#clean-up-and-cost). One deploy, a 40-minute drill and teardown (about 1.5 h) used about $12 of credit in the 2026-12-11 run.
- Delete any leftover Sound Response environment you don't want. Deploy refuses to create a second one (see [Deploy fails](#deploy-fails)).
- Make the Confluent CLI fast (WSL or any machine with a long `PATH`). The CLI scans every `PATH` directory for plugins on every call. With the Windows `PATH` mounted in WSL, that makes every call, and so `uv run status`, slow. Turn plugin discovery off once (reversible; it only disables CLI plugins):

  ```shell
  confluent configuration update disable_plugins true
  ```

## 1. Deploy

```shell
uv run deploy
```

Deploy prints the cost reminder and applies `terraform/core` (environment, Standard cluster, Flink compute pool capped at 20 CFU (a CFU is Confluent's unit of Flink compute), service accounts, keys). It saves the Global API key to `credentials.env` and creates the `rtce-connection` Flink connection to the Real-Time Context Engine (RTCE), which the agent's tool uses. Then it applies `terraform/sound-response` from [main.tf](../terraform/sound-response/main.tf):

- the eight source tables and the hazard normalizer (sql/20 to 30);
- facility exposure, facility state and zone impact (sql/31 to 33);
- nine Lightning Tables (the source topics except `hazard_raw` and `structure_telemetry`, plus `facility_state`, `zone_impact` and `dispatches`);
- the dispatch agent: model, MCP tool, agent log and `CREATE AGENT` (sql/40 to 42), the crew ranking and request tables (sql/43) and the statement that calls the agent (sql/44);
- the shelter-full re-plan (sql/45 to 47).

About 50 Terraform resources in all (52 in the 2026-12-11 run). The pool is capped at 20 CFU because at 10 the agent statement stayed PENDING on a fresh deploy.

Expect thirteen 60 s pauses in the Terraform output, one after each table-creating statement. A table-creating Flink statement reports success before the catalog or the Real-Time Context Engine can serve the table, so the waits are deliberate.

A good result is: `All deployments completed successfully` and `Flink connection 'rtce-connection' reaches RTCE`.

### Deploy fails

| What you see | Do this |
| --- | --- |
| A served table (`confluent_rtce_topic.served[...]`) fails with `provisioning status is FAILED: no error_message provided by the API` | Run `uv run deploy` again. Don't destroy first. The rerun replaces the failed resource and runs the 60 s wait before it again. |
| `Table (or view) ... does not exist` or `Internal error occurred` on a statement that reads a new table | Same: rerun `uv run deploy`. The table exists by then. If it fails twice in the same place, the 60 s wait before it is too short. |
| `The Flink connection to RTCE was not created` | Rerun `uv run deploy`, or `uv run setup-rtce` for only that step. |
| `This account already has a Sound Response environment: <name> (<env-id>)` | Delete the leftover in the console and rerun. To reuse it, run `uv run deploy --environment env-xxxxx`. |

Rerunning deploy from the checkout that made the environment is an update, never a second environment.

## 2. Check the deployment

```shell
uv run status
```

Each check prints as it finishes. A healthy deployment shows ✓ on every row except `agents`, which reads `? unknown` because the Confluent CLI cannot list Flink agents yet. That means the environment, cluster and compute pool are up, the source topics are 8/8, the `sound-*` Flink statements are RUNNING or COMPLETED with none FAILED, and the Lightning tables are 9/9 ACTIVE. After the 2026-12-11 drill it showed 8 running, 22 completed and 0 failed statements. Every row comes from a Confluent CLI call, so turn off CLI plugin discovery (section 0) first. The Lightning listing can take a minute.

## 3. Start the feeds

Start the real feeds before the drill, in a terminal of its own, and leave them running for the whole drill (one poll a minute). Without them nothing reaches `hazard_raw`, the console shows no real hazards, and Stream Lineage shows no real-feed producer:

```shell
uv run hazard-ingest
```

Optional: keep a log of each terminal. Create the folder once (Bash: `mkdir -p tmp/logs`; PowerShell: `New-Item -ItemType Directory -Force tmp\logs`), then append `2>&1 | tee tmp/logs/<name>.log` to a command (PowerShell: `2>&1 | Tee-Object tmp\logs\<name>.log`). `tmp/` is gitignored. The console prints a failed Lightning read or a failed decision (the HTTP 502 the browser shows) with its traceback, so its log is where to look when a click fails.

If an earlier drill ran against this deployment, run `uv run drill --drill --reset` first. Leftover drill rows change the counts. After a reset, the facilities are gone and `/api/state` returns nothing until the next seed.

The expected counts in section 5 assume no real alert or quake touches the fictional facilities. To check before T+0, seed the world without the drill, wait two minutes for Flink and Lightning, then start the console (section 4) and run the checks in section 6:

```shell
uv run drill --drill --seed-only   # facilities, crews and shelters only; the drill re-seeds them at T+0
```

You want 120 facilities OK and every zone at 0 / 0 / 0. If a real hazard is live, some counts are higher and the affected zones show `source` MIXED.

## 4. Run the drill at speed 1

Second terminal, the console. Leave it open at <http://127.0.0.1:8000>:

```shell
uv run console
```

Third terminal, the drill at real time (40 minutes):

```shell
uv run drill --drill --auto-accept
```

Start the drill only after the agents' `dispatches` Lightning Table is ACTIVE. At startup, `--auto-accept` checks once that it can read that table. If it can't, crews follow the nearest-crew rule for the whole run and ignore the agents' dispatch cards. So the startup output must not contain `cannot read dispatches`. If it does, press Ctrl-C, run `uv run drill --drill --reset`, and start again once the table is ACTIVE.

Use `--speed 1` (the default) for anything you measure. At `--speed 60` the whole drill runs in about 40 s, which is too fast for the once-a-minute commits to Lightning. If you stop the drill (Ctrl-C), continue it with `uv run drill --drill --resume`.

## 5. Expected state per checkpoint

Stored risk values are OK, WATCH and HIGH; the console shows them as Normal, Elevated and High ([data model](data-model.md#derived-tables-flink)).

These are facility risk counts from `facility_state` and the zone rows from `zone_impact`, for the default seed (42). The T+3, T+10 and T+40 risk counts were observed in the 2026-12-11 cloud drill and matched an offline computation exactly; the 0:00 to 3:00 and 15:30 rows are computed offline. Allow a minute or two after each beat for Flink's commit and Lightning to catch up.

The dispatch and re-plan rows are from the same cloud drill: a card was written 2 min 54 s to 5 min 35 s after its facility turned HIGH for the first quake (2 min 56 s to 3 min 26 s for the second), and the re-planned cards 48 to 67 s after S-02 filled. The console shows a card up to a minute later, at Lightning's next commit.

Which facilities a re-plan touches depends on which shelters the agent chose, so the 4 is what that run saw, not a fixed count.

| T+ | Beat | HIGH | WATCH | OK | Zones (HIGH / WATCH / people exposed) | Drill banner |
| --- | --- | --- | --- | --- | --- | --- |
| 0:00 to 3:00 | seeded, no quake yet (empty before T+0 unless you ran `--seed-only`) | 0 | 0 | 120 | all 0 / 0 / 0 | off |
| 3:00 | M6.1 near Tacoma | 23 | 37 | 60 | WAZ316 18 / 21 / 4574, WAZ309 4 / 9 / 2017, WAZ317 1 / 7 / 2586, other five 0 / 0 / 0 | on |
| about 6:00 to 9:00 | dispatch cards for the 23 T+3 facilities (46 crew options), each labelled DRILL | unchanged | | | | on |
| 10:00 | M5.4 near Olympia | 27 | 38 | 55 | WAZ317 5 / 8 / 3950, others as at 3:00 | on |
| about 13:00 to 13:30 | dispatch cards for 5 facilities whose top event is now the M5.4 (10 options; F-080 gets its second card) | unchanged | | | | on |
| 15:30 | shelter S-02 reaches 0 spaces | unchanged | | | WAZ316 `shelter_spaces` drops | on |
| about 16:30 | the cards that sent people to S-02 are re-planned: 4 facilities, 8 options SUPERSEDED, replaced by `#R1` cards on other shelters | unchanged | | | | on |
| 40:00 | both quakes expire | 0 | 0 | 120 | all 0 / 0 / 0 | off |

The counts include both risk rules. At T+3 there are 23 HIGH: 14 facilities have HIGH exposure (three of them bridges), and 9 criticality-1 facilities have only LOW exposure but are still HIGH. That rule lives in [`terraform/sound-response/sql/32-facility-state.sql`](../terraform/sound-response/sql/32-facility-state.sql). Exposure alone gives 14, which is what `tests/test_facilities.py` counts.

HIGH ids at T+3: F-036, F-039, F-043, F-051, F-055, F-057, F-058, F-060, F-061, F-062, F-063, F-064, F-065, F-068, F-069, F-070, F-071, F-072, F-077, F-080, F-088, F-092, F-093. At T+10 add F-078, F-079, F-082, F-083.

Eight facilities are exposed by both quakes: F-078, F-079, F-080, F-082, F-083, F-086, F-087 and F-096. At T+10 their `top_event_id` changes from `DRILL-QUAKE-1` to `DRILL-QUAKE-2`.

## 6. Verify

### From the console's API (what the 2026-12-11 checks used)

With `uv run console` running:

```shell
uv run python -c "import collections, requests; rows = requests.get('http://127.0.0.1:8000/api/state').json(); print(len(rows), collections.Counter(r['risk'] for r in rows))"
uv run python -c "import requests; [print(z['nws_zone'], z['facilities_high'], z['facilities_watch'], z['people_exposed']) for z in requests.get('http://127.0.0.1:8000/api/zones').json()]"
uv run python -c "import requests; print(sorted(r['facility_id'] for r in requests.get('http://127.0.0.1:8000/api/state').json() if r['risk'] == 'HIGH'))"
```

Compare the output with the table in section 5:

- The first command prints 120 and the count for each risk level.
- The second prints 8 lines, one per zone.
- The third prints the HIGH ids listed in section 5.

## 7. Reset, pause, tear down

Stop `hazard-ingest` and the console with Ctrl-C first.

```shell
uv run drill --drill --reset   # tombstone every record the drill wrote, ready for another run
uv run stop                    # pause: stop every RUNNING Flink statement (the cluster still bills)
uv run status                  # confirm nothing is RUNNING
uv run destroy                 # down: nothing bills afterwards
```

`destroy` asks twice. Answer `y` to "Are you sure you want to proceed?". Then it asks "Also delete saved credentials in credentials.env?". Answer `N` (the default) to keep the file for the next deploy, or `y` to delete it.

After `destroy`, check the Confluent console: no environment, cluster, compute pool, API keys or service accounts left. If you deployed with `--environment env-xxxxx`, destroy keeps that environment.
