# Runbook: deploy, run the drill, verify, tear down

One pass from an empty Confluent Cloud account to a verified 40-minute drill on the console, then back to nothing. Run every command from the repo root. The commands are written to work in Windows PowerShell too; the one-line Python checks in section 6 have been checked for PowerShell quoting by reading, not by running them there.

Everything here is DRILL / SIMULATED data except the two public hazard feeds (USGS, NWS).

## 0. Before you start

- Prerequisites and SSO login: [README](../README.md#prerequisites).
- Billing: note your credit balance (Billing & payment in the Confluent console). A deployment bills while it exists; see the [cost table](../README.md#cost-running--paused--down).
- Delete any leftover Sound Response environment you don't want. Deploy refuses to create a second one (see [Deploy fails](#deploy-fails)).
- Make the Confluent CLI fast (WSL or any machine with a long `PATH`). The CLI scans every `PATH` directory for plugins on every call. With the Windows `PATH` mounted in WSL, that took about 33 s per call against 0.08 s without it, and it is what makes `uv run status` slow. Turn plugin discovery off once (reversible; it only disables CLI plugins):

  ```shell
  confluent configuration update disable_plugins true
  ```

## 1. Deploy

```shell
uv run deploy
```

Deploy prints the cost reminder, applies `terraform/core` (environment, Standard cluster, Flink pool capped at 20 CFU, service accounts, keys), then `terraform/sound-response` (source tables, the Flink pipeline, Lightning Tables). It then saves the Global API key to `credentials.env` and creates the `rtce-connection` Flink connection.

Expect four pauses of 60 s in the Terraform output (`catalog_wait`, `facility_exposure_wait`, `facility_state_wait`, `zone_impact_wait`). A table-creating Flink statement reports success before the catalog or the Real-Time Context Engine can serve the table, and reading it too early fails. The waits are deliberate.

Good looks like: `All deployments completed successfully` and `Flink connection 'rtce-connection' reaches RTCE`.

### Deploy fails

| What you see | Do this |
| --- | --- |
| A served table (`confluent_rtce_topic.served[...]`) fails with `provisioning status is FAILED: no error_message provided by the API` | Run `uv run deploy` again. Don't destroy first. The rerun replaces the failed resource and runs the 60 s wait before it again (the 2026-12-11 rerun: 2 added, 1 destroyed). |
| `Table (or view) ... does not exist` or `Internal error occurred` on a statement that reads a new table | Same: rerun `uv run deploy`. The table exists by then. If it fails twice in the same place, the 60 s wait before it is too short. |
| `The Flink connection to RTCE was not created` | Rerun `uv run deploy`, or `uv run setup-rtce` for only that step. |
| `This account already has a Sound Response environment: <name> (<env-id>)` | Delete the leftover in the console and rerun. To reuse it, run `uv run deploy --environment env-xxxxx`. |

Rerunning deploy from the checkout that made the environment is an update, never a second environment.

## 2. Check the deployment

```shell
uv run status
```

Each check prints as it finishes. Good looks like ✓ on every row except `agents`, which always prints `? unknown`. That means the environment, cluster and compute pool are up, the source topics are 8/8, the Flink statements are RUNNING with none FAILED, and the Lightning tables are 8/8 ACTIVE. Every row comes from a Confluent CLI call, so turn off CLI plugin discovery (section 0) first. The Lightning listing can take a minute.

## 3. Start the feeds

In a terminal of its own, leave this running (one poll a minute):

```shell
uv run hazard-ingest
```

To keep a log of a terminal, pipe it through `tee` (`mkdir -p tmp/logs` first). `tmp/` is gitignored, so the logs stay out of commits:

```shell
uv run hazard-ingest 2>&1 | tee tmp/logs/hazard-ingest.log
```

In PowerShell: `New-Item -ItemType Directory -Force tmp\logs`, then `uv run hazard-ingest 2>&1 | Tee-Object -FilePath tmp\logs\hazard-ingest.log`. Do the same for the console and the drill below. The console prints a failed Lightning read or a failed decision (the HTTP 502 the browser shows) with its traceback, so the log is where to look when a click fails.

If an earlier drill ran against this deployment, run `uv run drill --drill --reset` first. Leftover drill rows change the counts. After a reset, the facilities are gone and `/api/state` returns nothing until the next seed.

The expected counts in section 5 assume no real alert or quake touches the fictional facilities. To check before T+0, seed the world without the drill, wait two minutes for Flink and Lightning, then start the console (step 4) and run the checks in section 6:

```shell
uv run drill --drill --seed-only   # facilities, crews and shelters only; the drill re-seeds them at T+0
```

You want 120 facilities OK and every zone at 0 / 0 / 0. If a real hazard is live, some counts are higher and the affected zones show `source` MIXED.

## 4. Run the drill at speed 1

Second terminal, the console. Leave it open at <http://127.0.0.1:8000>:

```shell
uv run console 2>&1 | tee tmp/logs/console.log
```

Third terminal, the drill at real time (40 minutes):

```shell
uv run drill --drill --auto-accept 2>&1 | tee tmp/logs/drill.log
```

Start the drill only after the agents' `dispatches` Lightning Table is ACTIVE. At startup, `--auto-accept` checks once that it can read that table. If it can't, crews follow the nearest-crew rule for the whole run and ignore the agents' dispatch cards. So the startup output must not contain `cannot read dispatches`. If it does, press Ctrl-C, run `uv run drill --drill --reset`, and start again once the table is ACTIVE.

Use `--speed 1` (the default) for anything you measure. At `--speed 60` the whole drill runs in about 40 s, which is too fast for the once-a-minute commits to Lightning. If you stop the drill (Ctrl-C), continue it with `uv run drill --drill --resume`.

## 5. Expected state per checkpoint

These are facility risk counts from `facility_state` and the zone rows from `zone_impact`, for the default seed (42). The T+3, T+10 and T+40 rows were observed in the 2026-12-11 cloud drill and matched an offline computation exactly. The 0:00 to 3:00 and 15:30 rows are computed offline only. Allow a minute or two after each beat for Flink's commit and Lightning to catch up. In that run, F-078 turned HIGH 66 s after T+10.

| T+ | Beat | HIGH | WATCH | OK | Zones (HIGH / WATCH / people exposed) | Drill banner |
| --- | --- | --- | --- | --- | --- | --- |
| 0:00 to 3:00 | seeded, no quake yet (empty before T+0 unless you ran `--seed-only`) | 0 | 0 | 120 | all 0 / 0 / 0 | off |
| 3:00 | M6.1 near Tacoma | 23 | 37 | 60 | WAZ316 18 / 21 / 4574, WAZ309 4 / 9 / 2017, WAZ317 1 / 7 / 2586, other five 0 / 0 / 0 | on |
| 10:00 | M5.4 near Olympia | 27 | 38 | 55 | WAZ317 5 / 8 / 3950, others as at 3:00 | on |
| 15:30 | shelter S-02 reaches 0 spaces | unchanged | | | WAZ316 `shelter_spaces` drops | on |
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

### From Flink SQL

Run `mkdir tmp` if the folder doesn't exist yet. Save this as `tmp/verify.sql` and run `uv run flink-sql tmp/verify.sql`:

```sql
SET 'sql.snapshot.mode' = 'now';
SELECT risk, COUNT(*) AS facilities FROM facility_state GROUP BY risk;
SELECT * FROM zone_impact;
```

This reads the Flink tables directly, without going through Lightning. This file has not been run in the cloud yet, and a snapshot-mode `GROUP BY` over `facility_state` in particular may be rejected. If it is, use the console checks above.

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
