# Sound Response

*When an earthquake hits the Puget Sound region, every High-risk facility gets a recommended crew within minutes. When a shelter fills, a Claude agent running inside Flink re-plans every card that sends people there, in under two minutes, without anyone asking.*

> [!IMPORTANT]
> **DRILL / SIMULATED.** Fictional operator, facilities, crews and shelters; only the USGS and NWS feeds are real. Nothing leaves the demo; not for real emergency decisions.

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/drill-dark.gif"><img src="docs/images/drill.gif" alt="Animation of the Sound Response console during a DRILL: a simulated earthquake turns facilities High and zone briefings appear, the dispatch agent posts cards, clicking a zone focuses the map and its cards, a card is re-planned after shelter S-02 fills, and accepted cards and the briefings' Needs attention lines end the loop."></picture>

What runs in Confluent Cloud, and what this project does with it:
- **A plan that fixes itself when the situation changes.** When a shelter fills, Flink finds every card that still sends people there ([sql/45](terraform/sound-response/sql/45-insert-stale-dispatches.sql)) and asks the dispatch agent again. The agent reads live shelter space from Lightning Tables through the Real-Time Context Engine (MCP) and writes a new card: under 2 minutes in the drill ([recording](#replan-recording)).
- **Two Streaming Agents with different jobs.** Both are created with `CREATE AGENT` in Flink SQL and run once per row with `AI_RUN_AGENT` ([the SQL](#the-agents-in-flink-sql)). The dispatch agent writes a crew-and-shelter card for every High-risk facility. The situation-report agent writes a zone's report when its High count first reaches 1, 2, 4, 8 or 16.
- **Flink does the arithmetic, the agent the judgment, a person the deciding.** Flink ranks the crews by distance and ETA (asked to rank them itself, the model took 26 seconds). The agent picks a shelter with room and writes the reason. Every Accept and Reject is recorded on the `decisions` topic.
- **Drill-safe from end to end.** Every row derived from a hazard carries `source` and `is_drill` through to the card and the report, and Flink drops a drill reply from either agent that does not start with `DRILL:`.
- **Measured, and replayable.** The numbers below come from a drill on Confluent Cloud, and that drill was recorded: `uv run console --fake data/drill-timeline` plays it in about 3.5 minutes with no cloud account ([details](#replay-a-recorded-drill-offline)).

**The problem.** The U.S. Geological Survey puts the chance of a deep magnitude 6.5+ earthquake under Puget Sound in the next 50 years at 85% ([USGS Fact Sheet 2025-3050](https://pubs.usgs.gov/publication/fs20253050/full)). After a major earthquake, the duty officer and dispatchers at a regional emergency operations center (EOC) have to decide which damaged facilities get a crew first and where displaced people should go, while the facts keep changing: a second quake, a shelter filling up, a crew already committed elsewhere.

**What Sound Response does.** It keeps one picture current for them. Real feeds from the U.S. Geological Survey (USGS) and the National Weather Service (NWS), plus a scripted earthquake drill, stream through Kafka and Flink SQL into Lightning Tables: Confluent's low-latency, SQL-queryable view of Kafka topics, which the console and the agents read. Two streaming agents (Claude, running inside Flink) do the writing. For every facility that turns High risk, Flink ranks the crews by distance and ETA, and the **dispatch agent** reads live shelter space, picks the shelter and writes the reason the duty officer reads: a **dispatch card** with a recommended and an alternate crew. When a shelter fills, the pipeline notices every card that sends people there and the dispatch agent re-plans it. For each affected NWS forecast zone (e.g. WAZ316), the **situation-report agent** writes the duty officer a two-sentence report. The dispatcher accepts or rejects each card on a map console.

**The outcome, measured.** In a 40-minute drill on Confluent Cloud, each affected zone had a situation report about a minute and a half after the quake, every High-risk facility had a recommended crew about 2.5 to 6 minutes after it, and when a shelter filled, the affected cards were replaced in under two minutes. [Measured results](#measured-results) has the numbers.

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/timeline-dark.png"><img src="docs/images/timeline.png" alt="DRILL timeline in minutes after the main simulated quake: Flink flags 23 facilities High in 1.8 s; three zone reports at 1:36 to 1:39; 23 dispatch cards 2:32 to 6:05 after High, median 4:44; an M5.4 aftershock at 7:00 flags 4 more (27 in all) in 2.8 s, the Olympia report is rewritten 2:41 later and 5 cards follow 3:36 to 4:07 after High; shelter S-02 fills at 12:30 and 3 replacement cards arrive 1:35 to 1:50 later; the first operator Accept is at 14:39. A separate box gives Alaska DOT&amp;PF 2018 times for context."></picture>

For context, not comparison: after the 2018 M7.0 Anchorage earthquake, Alaska's transportation department had its emergency operations center running 61 minutes after the quake and published its first situation report at 185 minutes ([Alaska DOT&PF briefing, 2019](https://dot.alaska.gov/comm/legislative/briefings/2019/DOTPF-Earthquake-Response-Brief-2019.PDF), slide 6).

## How the data flows

```mermaid
flowchart TB
  subgraph local["Runs on your machine"]
    direction LR
    feeds["USGS + NWS feeds<br/>(real)"]
    drill["Earthquake drill<br/>(SIMULATED)"]
    console["Dispatch console"]
  end
  subgraph cc["Confluent Cloud"]
    kafka[("Kafka topics")]
    flink["Flink SQL<br/>exposure → facility risk<br/>and zone counts"]
    req["Dispatch request<br/>5 crews ranked by Flink"]
    agent(("Dispatch agent<br/>Claude via AI_RUN_AGENT"))
    zonereq["Zone report request<br/>first High, then each doubling"]
    sitrep(("Situation-report agent<br/>Claude via AI_RUN_AGENT"))
    stale["Flink SQL: card sends<br/>people to a full shelter"]
    lt[("Lightning Tables")]
    rtce["Real-Time Context Engine<br/>MCP tool"]
  end
  feeds --> kafka
  drill --> kafka
  kafka --> flink
  flink -->|"facility High<br/>2–3 s after quake"| req
  req --> agent
  agent -->|"dispatch card<br/>2.5–6 min after quake"| kafka
  flink -->|"zone exposure"| zonereq
  zonereq --> sitrep
  sitrep -->|"zone report<br/>~1.5 min after quake"| kafka
  kafka --> stale
  stale -->|"re-plan request<br/>new card under 2 min after full"| agent
  lt -.-> rtce
  rtce -.->|"live shelter space"| agent
  kafka -->|"commits once a minute"| lt
  lt --> console
  console -->|"Accept / Reject<br/>(recorded)"| kafka
  classDef agentNode fill:#5b2a86,stroke:#5b2a86,color:#ffffff
  class agent,sitrep agentNode
```

The feed poller, the drill and the console run locally. Everything else is Kafka topics, Flink SQL statements and Lightning Tables in Confluent Cloud. Each agent is created in Flink SQL and called once per row with `AI_RUN_AGENT` ([below](#the-agents-in-flink-sql)). Flink does the arithmetic: exposure, risk, per-zone counts, and ranking crews by distance and ETA. The dispatch agent reads live shelter space from Lightning Tables through the Real-Time Context Engine (RTCE), which serves them over the Model Context Protocol (MCP), and writes the card. Flink, not the agent, notices when a card sends people to a full shelter and asks the agent again. The situation-report agent works beside it, on its own trigger: when a zone's first facility turns High and each time its High count doubles (2, 4, 8, 16), Flink hands it that zone's counts and it writes a two-sentence report, which the console shows above the cards. A quake can move a count past several levels at once, so in the drill each zone got one report per quake. Times on the arrows are from the measured drill ([Measured results](#measured-results)).

The same paths in Confluent Cloud's Stream Lineage, captured during the drill:

![Stream Lineage nodes in three groups: the situation-report agent from zone_impact through sitrep_triggers and sitrep_requests to sitreps, the dispatch agent from dispatch_candidates through dispatch_requests to dispatches, and the re-plan loop from dispatches through stale_dispatches and replan_requests back to dispatches.](docs/images/lineage-agent-path.png)

*Recomposed from Stream Lineage grabs taken in Confluent Cloud during the drill, not a raw screenshot: the node boxes are cut from the real grabs and the arrows are redrawn. The [whole pipeline](docs/images/lineage-full.png) is [described below](#whole-pipeline-lineage).*

### The agents, in Flink SQL

```sql
-- trimmed; full text in sql/40, sql/41, sql/42, sql/44, sql/48 and sql/49
CREATE MODEL IF NOT EXISTS dispatch_model ...
WITH ('provider' = 'confluent', 'confluent.model' = 'anthropic.claude-sonnet-4-6', ...);

CREATE TOOL IF NOT EXISTS rtce_context
USING CONNECTION `rtce-connection`
WITH ('type' = 'mcp', 'allowed_tools' = 'getMetadata,queryData', ...);

CREATE AGENT IF NOT EXISTS dispatch_agent
USING MODEL dispatch_model
USING PROMPT 'You are the dispatch agent of a FICTIONAL regional emergency operations center ...'
USING TOOLS rtce_context ...;

INSERT INTO dispatches ...
  FROM fresh AS f,
  LATERAL TABLE(AI_RUN_AGENT('dispatch_agent', CONCAT('facility_id=', f.facility_id, ...)))

CREATE AGENT IF NOT EXISTS sitrep_agent
USING MODEL dispatch_model
USING PROMPT 'You are the situation-report agent of a FICTIONAL regional emergency operations center for Puget Sound. ...'
WITH ('max_iterations' = '5', 'handle_exception' = 'continue');

INSERT INTO sitreps ...
  FROM fresh AS f,
  LATERAL TABLE(AI_RUN_AGENT('sitrep_agent', CONCAT('zone=', f.nws_zone, ...)))
```

Full statements: [sql/40 model](terraform/sound-response/sql/40-model-dispatch.sql), [sql/41 RTCE tool](terraform/sound-response/sql/41-tool-rtce.sql), [sql/42 dispatch agent](terraform/sound-response/sql/42-agent-dispatch.sql), [sql/44 agent call and reply parsing](terraform/sound-response/sql/44-insert-dispatches.sql). The re-plan ([sql/47](terraform/sound-response/sql/47-insert-replanned-dispatches.sql)) calls the same agent with the full shelter named in the task.

The situation-report agent ([sql/48 agent](terraform/sound-response/sql/48-agent-sitrep.sql), [sql/49 agent call and reply parsing](terraform/sound-response/sql/49-insert-sitreps.sql)) is a separate agent because it has a different reader and a different trigger: the duty officer's picture of a zone, not a crew choice for a facility. It has no tools: every fact it reports is a count Flink already computed and put in its task, so it has nothing to look up and nothing to invent from. It reuses the dispatch agent's model and its `DRILL:` rule.

## What happens in a drill

The scripted drill (seed 42, real time) seeds 120 fictional facilities, 20 crews and 4 shelters, then plays a 40-minute timeline. Times are drill time: T+3:00 means three minutes after the drill starts. The measurements are from the drill run on Confluent Cloud on 2026-12-12.

| Drill time | What happens |
| --- | --- |
| T+3:00 | A simulated M6.1 earthquake 12 km southwest of Tacoma. Within 2 seconds Flink marks **23 facilities High** risk, in three NWS zones. |
| about T+4:35 | The situation-report agent writes one report for each of the three zones (18, 4 and 1 High facilities), for example "DRILL: Zone WAZ316: 18 facilities at High risk; 4,574 occupants in High or Elevated facilities." The console shows them under Zone briefings, beside each zone's live counts and what still needs attention. |
| about T+5:30 to T+9 | The dispatch agent writes a dispatch card for each High facility, and the console shows it at the next once-a-minute Lightning commit: two crew options with ETAs, a shelter, and the agent's reason. Each agent's reply line starts with `DRILL:` (sql/44 and sql/49 drop a drill reply without it), and every card and report is labelled DRILL. |
| T+10:00 | An M5.4 aftershock 8 km northeast of Olympia. **4 more facilities turn High (27 in all)**. The zone it hit goes from 1 to 5 High facilities and gets a new report 2 min 41 s later; about 4 minutes after the aftershock the dispatch agent writes cards for the 5 facilities whose risk now comes from the aftershock (the 4 new ones and a clinic that was already High). |
| T+15:30 | Shelter S-02 runs out of space. Flink flags every open card that sends people there; under two minutes later the dispatch agent has re-planned **3 facilities** to other shelters, and their 6 old crew options are struck through as Withdrawn (status SUPERSEDED in the data). |
| T+17:30 to T+36 | The operator accepts 8 crew options in the console; each Accept is recorded on the `decisions` topic. |
| T+40:00 | Both quakes expire and every facility returns to Normal. |

<a id="replan-recording"></a>The re-plan, recorded from the [offline replay](#replay-a-recorded-drill-offline) of this drill:

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/replan-motion-dark.gif"><img src="docs/images/replan-motion.gif" alt="Offline replay of the DRILL: the pinned card for Rushing Hollow Substation sends its occupants to Umber Community Shelter (S-02); when S-02 fills the card gets a shelter full tag, then shows Re-planned with new utility crews, Spruce Community Shelter (S-01) and the agent&#39;s reason saying S-02 was excluded, with the two earlier options struck through as Withdrawn."></picture>

SQL for each step: [sql/31 facility exposure](terraform/sound-response/sql/31-facility-exposure.sql), [sql/32 facility state](terraform/sound-response/sql/32-facility-state.sql), [sql/33 zone impact](terraform/sound-response/sql/33-zone-impact.sql), [sql/48 zone report triggers](terraform/sound-response/sql/48-insert-sitrep-triggers.sql), [sql/49 situation reports](terraform/sound-response/sql/49-insert-sitreps.sql), [sql/43 dispatch requests](terraform/sound-response/sql/43-insert-dispatch-requests.sql), [sql/44 dispatches](terraform/sound-response/sql/44-insert-dispatches.sql), [sql/45 stale dispatches](terraform/sound-response/sql/45-insert-stale-dispatches.sql), [sql/46 re-plan requests](terraform/sound-response/sql/46-insert-replan-requests.sql), [sql/47 re-planned dispatches](terraform/sound-response/sql/47-insert-replanned-dispatches.sql).

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/console-overview-dark.png"><img src="docs/images/console-overview.png" alt="Dispatch console during an earthquake DRILL: map with large red High-risk markers inside two dashed DRILL quake circles, three zone briefings with Needs attention lines, and dispatch cards."></picture>

| Zone briefings | A dispatch card | After the shelter fills |
| --- | --- | --- |
| <picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/briefing-closeup-dark.png"><img src="docs/images/briefing-closeup.png" alt="Zone briefings: Tacoma, Olympia and other-area cards, each with live High/Elevated/occupant counts, open shelter spaces, an amber Needs attention line and the situation-report agent's DRILL report."></picture> | <picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/card-closeup-dark.png"><img src="docs/images/card-closeup.png" alt="Pinned dispatch card for Wagtail Ridge Health Clinic: DRILL, Critical, M6.1 quake tags, recommended and alternate crew in a label column, the agent's reason, and Accept recommended, Accept alternate and Reject buttons."></picture> | <picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/replan-dark.png"><img src="docs/images/replan.png" alt="Re-planned card for Plover Flats Clinic: crew C-04 en route, the agent's reason saying shelter S-02 was eliminated as full, and an open history of two struck-through withdrawn options linked &quot;Replaced by crew C-04 / C-01 (re-plan)&quot;."></picture> |
| Each zone's live counts, what still needs attention, and the situation-report agent's newest report. A report keeps the counts it was written from (its "report as of" time), while the "Now:" line above it is live, so the two can differ (shelter spaces, for example). | Two crew options, a shelter and the agent's reason. The same nearest crew can be recommended at several facilities; the card then says "Same crew also recommended at: …" and the operator's Accept decides. | After shelter S-02 filled, the re-plan request named it as full and the agent chose another shelter: the old options show as Withdrawn and the new ones send people to another shelter. |

## Measured results

Measured on Confluent Cloud in a full drill at real time (seed 42, 2026-12-12), from the timestamps the pipeline writes into its tables: `occurred_at` on each hazard event (the quake); `flagged_at`, when a facility turned High, and `recommended_at`, when its card was written, on each dispatch row; `written_at` on each situation report; `as_of` on each shelter. These are drill measurements, not a comparison with any real operations center.

| Step | Measured |
| --- | --- |
| Quake → facility marked High | 1.8 s (first quake, 23 facilities) and 2.8 s (aftershock, 5 facilities) |
| Quake → situation report written | 1 min 36 s, 1 min 38 s and 1 min 39 s for the three zones the first quake hit; 2 min 41 s after the aftershock for the new report on the zone it hit |
| Facility High → dispatch card written, first quake (23 facilities) | 2 min 32 s to 6 min 5 s, median 4 min 44 s |
| Facility High → dispatch card written, aftershock (5 facilities) | 3 min 36 s to 4 min 7 s, median 3 min 52 s |
| Dispatch cards written | 28 cards for 27 facilities (one facility had a card for each quake), 2 crew options each, all labelled DRILL; 27 facilities High at the peak |
| Situation reports written | 3 zones, plus 1 updated report after the aftershock, all labelled DRILL |
| Shelter full → replacement card | 1 min 35 s to 1 min 50 s, for 3 facilities (their 6 old crew options shown as Withdrawn). The full moment is the shelter's `as_of` on the first row showing 0 spaces (20:57:34 UTC), which is the drill's scripted fill (T+15:30). |
| Operator decisions | 8 Accepts recorded through the console |
| Pipeline health before the drill (`uv run status`) | 11 statements running, 26 completed, 0 failed; 10 of 10 Lightning Tables active; none pending at the pool's cap |
| Cloud cost of one session (2026-12-11, about 1.5 hours, one drill) | about $12 of Confluent Cloud credit |

Where the minutes go: flagging a facility High takes about 2 seconds. After that, a request passes through four Flink statements before the agent is called (impacted facilities, candidates, requests, then the agent call), and each one sees its input only when the statement before it commits, once a minute. Those waits probably account for about two of the minutes: the situation reports, which take three such steps and an agent with no tools, arrive at about 1.5 minutes. The rest is the agent at work: a call to Claude per facility, in which the agent reads shelter space through its tool. [sql/32](terraform/sound-response/sql/32-facility-state.sql) and [sql/33](terraform/sound-response/sql/33-zone-impact.sql) already read their input before the commit (`read-uncommitted`), which is why a facility turns High in 2 seconds; doing the same on the agent path is the next change, and needs a cloud drill to measure. The 23 cards for the first quake arrived spread out from 2 min 32 s to 6 min 5 s rather than all at once, which suggests the agent works through the requests one after another. The console reads through Lightning Tables, which take Flink's output at a once-a-minute commit, so a card or report can reach the console up to a minute after it is written.

Known limit: a zone is reported at the highest level its High count crossed in one update, and a single update can take a zone from 0 to 18 High, so in practice each zone gets one report per quake rather than one per doubling. Reporting each step of a jump is future work.

## Choose your path

| You want to | Start here |
| --- | --- |
| See it without installing anything | The images on this page and the Stream Lineage views: [the agent paths](docs/images/lineage-agent-path.png) and [the whole pipeline](docs/images/lineage-full.png) (Stream Lineage is Confluent Cloud's live graph of producers, topics, Flink statements and consumer groups) |
| Run the console on your machine, no cloud account | [Replay a recorded drill](#replay-a-recorded-drill-offline) (needs only uv) |
| Run a drill on Confluent Cloud | [Prerequisites](#prerequisites), [Quick start](#quick-start), then [docs/runbook.md](docs/runbook.md) |
| Read the pipeline | [How it works](#how-it-works), [docs/data-model.md](docs/data-model.md), [terraform/sound-response/sql/](terraform/sound-response/sql/) |

### Replay a recorded drill offline

[`data/drill-replay/`](data/drill-replay/) is a snapshot of the Lightning Tables taken at about T+39 in a real cloud drill on 2026-12-12 (36 minutes after the first quake), with 27 High facilities, the re-plan, three zone situation reports and the 8 Accepts the operator recorded. The console serves it with the status line "Offline replay of a recorded drill — not live":

```shell
uv run console --fake data/drill-replay    # then open http://127.0.0.1:8000
```

To watch the whole drill unfold instead, [`data/drill-timeline/`](data/drill-timeline/) holds 69 snapshots of the same drill from the first quake to that moment, played forward at 10x (about 3.5 minutes, then it holds the last frame); the status line shows the drill minute, e.g. "T+12:30 of 35:51, 10x":

```shell
uv run console --fake data/drill-timeline  # --speed 20 plays it twice as fast
```

In the replay, Accept and Reject are recorded locally in `tmp/decisions.jsonl` (gitignored), never in the replay folder, and the card says "Recorded locally (DRILL, offline replay, not sent to crews)".

Or generate the drill's input data yourself. This needs no cloud either, but without Flink every facility stays Normal and there are no cards or reports:

```shell
uv run drill --drill --dry-run tmp/drill-dry-run   # one JSONL file per topic
uv run console --fake tmp/drill-dry-run
```

Both work the same in Windows PowerShell. The console binds to 127.0.0.1 and has no login; keep it that way.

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

Deploy creates everything, including the cluster.

```shell
git clone https://github.com/bkeelan/sound-response.git
cd sound-response
confluent login       # only if you signed up to Confluent Cloud with SSO
uv run deploy         # about 50 resources: cluster, Flink pool, pipeline, agents, Lightning Tables
uv run status         # every row ✓; the agents row reads "? unknown" because the CLI cannot list Flink agents yet
```

Then, each in its own terminal (the same in PowerShell):

```shell
uv run hazard-ingest                 # real USGS + NWS feeds, one poll a minute; start it before the drill
uv run console                       # http://127.0.0.1:8000
uv run drill --drill --auto-accept   # the 40-minute scripted earthquake at real time
```

`--auto-accept` moves crews the way a dispatcher would: each facility's newest card sends its recommended crew, or the alternate if that crew is busy. The console's Accept and Reject buttons write the operator's decision to the `decisions` topic as a record of what was decided. [docs/runbook.md](docs/runbook.md) has the full pass with expected counts at each drill beat, verification and troubleshooting.

<details>
<summary>Deploy into an existing environment</summary>

```shell
uv run deploy --environment env-xxxxx
```

Deploy refuses to create a second Sound Response environment in an account that already has one; pass `--environment` to reuse it, or `--allow-second-environment` to create another on purpose. Re-running deploy from the checkout that made the environment is an update and is never refused.

</details>

## Clean up and cost

```shell
uv run drill --drill --reset   # remove everything the drill wrote, ready for another run
uv run stop                    # pause: stop every running Flink statement; safe to repeat
uv run destroy                 # tear everything down; enter y to confirm
```

A deployment bills while it exists. A session of about 1.5 hours with one 40-minute drill (2026-12-11) used about $12 of credit. Prices are on the Confluent Cloud price list; none are quoted here.

| State | What is billed |
| --- | --- |
| Running | Flink statements and the compute pool (per CFU-hour, where a CFU is Confluent's unit of Flink compute; the pool is capped at 20 CFU), plus the Kafka cluster. |
| Paused (`uv run stop`) | The Kafka cluster still bills; Flink statement compute does not. |
| Down (`uv run destroy`) | Nothing. |

`uv run deploy` prints this reminder before Terraform runs.

## How it works

Every Flink object is one SQL file in [terraform/sound-response/sql/](terraform/sound-response/sql/), deployed by [main.tf](terraform/sound-response/main.tf) as a statement named `sound-...`.

- **Ingest.** [`hazard-ingest`](scripts/hazard_ingest.py) polls the USGS past-hour earthquake feed and NWS active alerts for Washington into `hazard_raw`; [sql/30 hazard events](terraform/sound-response/sql/30-hazard-events-from-raw.sql) normalizes them into `hazard_events`. The [drill](scripts/drill.py) writes simulated hazards, facilities, crews, shelters and bridge sensors directly (SQL files 20 to 27).
- **Current state in Flink.** [sql/31 facility exposure](terraform/sound-response/sql/31-facility-exposure.sql) joins each hazard with every facility (distance from the epicenter, or the NWS zone); [sql/32 facility state](terraform/sound-response/sql/32-facility-state.sql) turns exposure and criticality into risk (Normal, Elevated, High); [sql/33 zone impact](terraform/sound-response/sql/33-zone-impact.sql) rolls it up per NWS zone with people exposed, crews available and shelter spaces.
- **Ranking before the dispatch agent.** [sql/43 facility crew ranking](terraform/sound-response/sql/43-materialize-facility-crew-ranking.sql) keeps the five nearest suitable available crews for every facility with ETAs, so the model picks from a ranked list instead of doing arithmetic. When a facility first turns High for a quake, [sql/43 dispatch requests](terraform/sound-response/sql/43-insert-dispatch-requests.sql) queues it once with that list attached.
- **The dispatch agent.** [sql/40 model](terraform/sound-response/sql/40-model-dispatch.sql) is Claude Sonnet 4.6 through Confluent's managed model provider; [sql/41 RTCE tool](terraform/sound-response/sql/41-tool-rtce.sql) is its one tool, `rtce_context`, which reaches Lightning Tables through the RTCE over MCP (the agent uses its `queryData` call); [sql/42 dispatch agent](terraform/sound-response/sql/42-agent-dispatch.sql) is the agent and its prompt. [sql/44 dispatches](terraform/sound-response/sql/44-insert-dispatches.sql) calls it with `AI_RUN_AGENT` (the Flink function that runs an agent once per row) for each request, and Flink parses its one-line reply into two crew options. The split is deliberate: Flink does the arithmetic (distances, ETAs, ranking) so the result is deterministic and auditable; the agent does what Flink cannot freeze into the request. It reads shelter space at the moment it decides, chooses the shelter, and writes the one-sentence reason a duty officer reads. When a shelter fills, it is asked again with that shelter excluded.
- **Re-plan.** [sql/45 stale dispatches](terraform/sound-response/sql/45-insert-stale-dispatches.sql) marks a card stale when its recommended option is still offered and its shelter has no spaces left; [sql/46 re-plan requests](terraform/sound-response/sql/46-insert-replan-requests.sql) queues each stale card once; [sql/47 re-planned dispatches](terraform/sound-response/sql/47-insert-replanned-dispatches.sql) asks the same agent again, told which shelter is full, writes the new options under a `#R1` key and marks the old ones SUPERSEDED with a link to their replacement.
- **The situation-report agent.** [sql/48 zone report triggers](terraform/sound-response/sql/48-insert-sitrep-triggers.sql) watches `zone_impact` and records the first time each zone reaches 1, 2, 4, 8 or 16 High facilities; [sql/48 zone report requests](terraform/sound-response/sql/48-insert-sitrep-requests.sql) queues each of those once; [sql/48 situation-report agent](terraform/sound-response/sql/48-agent-sitrep.sql) is the agent and its prompt; [sql/49 situation reports](terraform/sound-response/sql/49-insert-sitreps.sql) runs it with `AI_RUN_AGENT` and keeps one current report per NWS zone in `sitreps`. The console shows them under **Zone briefings** at the top of its side panel: each zone's live counts, its newest report, and what still needs attention; a zone name focuses the map on that zone's High facilities.
- **Serving.** Ten topics are Lightning Tables (facilities, crews, crew telemetry, shelter inventory, hazard events, facility state, zone impact, dispatches, decisions, situation reports). The [console](scripts/console.py) (FastAPI and Leaflet) and the dispatch agent query them with plain SQL.

<a id="whole-pipeline-lineage"></a>The [agent paths in Stream Lineage](#how-the-data-flows) are near the top. The [whole pipeline in Stream Lineage](docs/images/lineage-full.png) (13713 × 1959 px; open it and scroll across) shows all 48 nodes during the drill: two producers (the hazard feed poller, and the drill simulator, whose Kafka client the console also uses to record decisions), 21 topics, 15 Flink statements and 10 consumer groups. The 15 are the statements that keep running: the 11 `sound-insert-...` statements and the four system-named jobs Confluent runs behind the materialized tables (facility exposure, facility state, zone impact, crew ranking); the `CREATE TABLE` statements finish at deploy and are not drawn. The 10 consumer groups sit on the 10 Lightning-served topics. The agents' log topic, `dispatch_agent_log`, is written by `AI_RUN_AGENT` and does not appear. It is four console screenshots joined edge to edge; the two left-most nodes come from the console's own full-graph export.

[docs/data-model.md](docs/data-model.md) has every topic, column and key, the risk rule, the drill clock and both agents' reply formats.

## Safety and data provenance

- **Labelled.** Every hazard row and every table derived from it carries `source` and `is_drill`, and no join or aggregation drops them. When `is_drill` is true, each agent's reply line starts with `DRILL:` (a drill reply without it is dropped), and the console shows DRILL on every simulated item.
- **Fictional.** Facilities, crews, shelters, sensors and the operator are invented; no real agency, hospital, school or company is named.
- **Real data is only the public hazard feeds.** USGS earthquakes and NWS alerts, attributed in the console while a real hazard is on the map. No personal data.
- **No outbound actions.** Agents write only to Kafka topics, and the console only reads state and records decisions. Nothing sends a message or dispatches anything outside the demo.
- **Tested.** `uv run pytest` runs the test suite, including the safety checks: no real names (the facility list against known real institutions), no secrets (every tracked file scanned for credentials) and the SQL contract (every derived table's `CREATE` carries `source` and `is_drill`).

## More tools

<details>
<summary>Real hazard feeds: one poll without producing</summary>

```shell
uv run hazard-ingest --once --dry-run tmp/hazard-dry-run
```

Makes one poll and writes `hazard_raw.jsonl` into that folder without producing anything. NWS requires a `User-Agent` header; the poller sends `sound-response-demo (contact: see repo)`, and you should put your own contact there (`USER_AGENT` in [`scripts/hazard_ingest.py`](scripts/hazard_ingest.py)) if you run it for long. Keep it to one poll per minute (the default; the poller refuses `--interval` below 30 seconds). Seen ids are remembered in `tmp/hazard_ingest.state.json`, so a restart does not re-emit them.

</details>

<details>
<summary>Drill options</summary>

```shell
uv run drill --drill --speed 60 --auto-accept   # a minute per second: a quick look, too fast to measure
uv run drill --drill --seed-only                # facilities, crews and shelters only
uv run drill --drill --resume                   # continue a stopped drill on its original clock
uv run drill --drill --with-road                # add the simulated road closure at T+25:00
```

Without `--drill` the command prints a banner and exits. `--seed` and `--now` set the seed and the start of the drill clock. The timeline is in [docs/data-model.md](docs/data-model.md#drill-clock).

</details>

<details>
<summary>Capture your own replay snapshot</summary>

```shell
uv run snapshot tmp/snap-t16      # reads the deployed Lightning Tables, as uv run console does
uv run console --fake tmp/snap-t16
```

`snapshot` sends the console's own queries and writes one `<table>.jsonl` per table, so the replay shows what the live console showed at that moment. It writes nothing to Kafka. Use a new directory for each capture; T+3:30, T+10:30, T+16 and T+40 cover the High, aftershock, re-plan and expiry states.

</details>

<details>
<summary>Test the producers against a local broker</summary>

A local Kafka broker and Schema Registry (Docker Compose) test the producers (`drill`, `hazard-ingest` and the console's decisions writer) for serialization, key-format and schema-registration bugs without spending credit.

```shell
docker compose up -d       # Kafka on localhost:9092, Schema Registry on localhost:8081
uv run local-topics        # create the 8 source topics, 1 partition each
uv run local-smoke         # produce with --local, read every topic back, print a table
docker compose down -v     # stop and delete the broker's data
```

Add `--local` (or set `SOUND_RESPONSE_LOCAL=1`; in PowerShell `$env:SOUND_RESPONSE_LOCAL = "1"`) to `uv run drill`, `uv run hazard-ingest` or `uv run console --fake DIR` to produce to the local broker. Flink, Lightning Tables and the agents cannot run locally, so a schema or key mismatch against the Flink DDL still only shows up on Confluent Cloud.

</details>

<details>
<summary>Run Flink SQL from the terminal</summary>

```shell
uv run flink-sql my-query.sql   # SELECT/SHOW/DESCRIBE run; CREATE/DROP/INSERT/ALTER ask first (or pass --yes)
```

Statements end with `;`. A line like `SET 'sql.snapshot.mode' = 'now';` applies to the statements after it. Statements run as the pipeline's service account, are named `cli-<timestamp>-<n>`, and any still running when the command ends is deleted so it stops billing; a pipeline you want to keep belongs in Terraform.

</details>

## Credits and licence

Built for the Confluent AI Day hackathon (December 2026) on the [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) skeleton (deploy and destroy tooling, `terraform/core`, Real-Time Context Engine setup), used under the [Apache License 2.0](LICENSE). Sound Response is released under the same licence.

Earthquake data: [U.S. Geological Survey](https://earthquake.usgs.gov/earthquakes/feed/). Weather alerts: [National Weather Service](https://www.weather.gov/documentation/services-web-api).
