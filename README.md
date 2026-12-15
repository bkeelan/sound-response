# Sound Response

*When an earthquake hits the Puget Sound region, each High-risk facility gets a drafted crew recommendation. When a shelter fills, a Claude agent running inside Flink re-plans every card that sends people there, automatically. In the recorded drill (2026-12-12), cards were written within 6 minutes of a facility turning High and re-plans took under two minutes.*

> [!IMPORTANT]
> **DRILL / SIMULATED.** Fictional emergency operations center, facilities, crews and shelters; only the USGS and NWS feeds are real. Nothing leaves the demo; not for real emergency decisions.

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/drill-dark.gif"><img src="docs/images/drill.gif" alt="Animation of the Sound Response console replaying the 2026-12-14 DRILL (simulated): a simulated earthquake turns 24 facilities High, the simulated sensor chart for Driftwood Bridge shows 0.13 g above its normal band of under 0.04 g, zone briefings appear, the dispatch agent drafts cards with Driftwood Bridge first, clicking a zone focuses the map and its cards, a card is re-planned after shelter S-02 fills, and EOC staff accept a card"></picture>

What runs in Confluent Cloud, and what this project does with it:
- **A plan that re-plans when a shelter fills.** When a shelter fills, Flink finds every card that still sends people there ([sql/45](terraform/sound-response/sql/45-insert-stale-dispatches.sql)) and asks the dispatch agent again. The agent reads live shelter space from Lightning Tables through the Real-Time Context Engine (MCP) and drafts a new recommendation card: under 2 minutes in the drill ([recording](#replan-recording)).
- **Two Streaming Agents with different jobs.** Both are created with `CREATE AGENT` in Flink SQL and run once per row with `AI_RUN_AGENT` ([the SQL](#the-agents-in-flink-sql)). The dispatch agent drafts a card for each High-risk facility: Flink's two nearest crews, a shelter the agent picks from live space, and a reason. The situation-report agent writes a two-sentence situation report from Flink's counts when its High count first reaches 1, 2, 4, 8 or 16.
- **Flink ranks the crews; the agent picks the shelter and explains; EOC staff decide.** Crews are ranked by distance and ETA in Flink (asked to find the nearest crews itself, the model was slow and did the arithmetic in prose). The agent picks a shelter with room and drafts the reason. Every Accept and Reject is recorded on the `decisions` topic.
- **A normal band learned per bridge, to catch what the distance rule misses (SIMULATED sensor).** In the recorded drill (2026-12-14), the simulated sensor on Driftwood Bridge read 0.13 g (g is acceleration as a fraction of gravity). Flink's `ML_DETECT_ANOMALIES` had learned a normal band of under 0.04 g from that bridge's own readings ([sql/29](terraform/sound-response/sql/29-insert-sensor-readings-scored.sql)), so the reading was flagged; the fixed 0.20 g alarm level flagged nothing. The quake reached the bridge only in its outer ring, so the flag raised it to High and the dispatch agent drafted one card for EOC staff. High means inspect first, not damaged.
- **Drill-safe from end to end.** Every row derived from a hazard carries `source` and `is_drill` through to the card and the report, and Flink drops a drill reply from either agent that does not start with `DRILL:`.
- **Measured, and replayable.** The numbers below come from a drill on Confluent Cloud, and that drill was recorded: `uv run console --fake data/drill-timeline` plays it in about 3.5 minutes with no cloud account ([details](#replay-a-recorded-drill-offline)).

**The problem.** The U.S. Geological Survey puts the chance of a deep magnitude 6.5+ earthquake under Puget Sound in the next 50 years at 85% ([USGS Fact Sheet 2025-3050](https://pubs.usgs.gov/publication/fs20253050/full)). After a major earthquake, the staff of a regional emergency operations center (EOC) have to decide which facilities get a recommended crew first and where displaced people should go, while the facts keep changing: a second quake, a shelter filling up, a crew already committed elsewhere.

**What Sound Response does.** It keeps one picture current for EOC staff. Real feeds from the U.S. Geological Survey (USGS) and the National Weather Service (NWS), plus a scripted earthquake drill, stream through Kafka and Flink SQL into Lightning Tables, which the console and the agents read. Simulated bridge sensors stream the same way; Flink scores each reading against that bridge's own normal band, and a flagged reading on a bridge in a quake's outer ring raises it to High. For every facility that turns High risk, Flink ranks the nearest crews, and the **dispatch agent** reads live shelter space, picks a shelter and drafts a **recommendation card**: a recommended and an alternate crew, the shelter and the reason. When a shelter fills, the pipeline finds every card that sends people there and the agent re-plans it. For each affected NWS forecast zone (such as WAZ316), the **situation-report agent** drafts a two-sentence situation report. EOC staff accept or reject each card on a map console.

**The outcome, measured.** In the recorded 40-minute drill on Confluent Cloud (2026-12-12), each affected zone had a situation report about a minute and a half after the quake, each High-risk facility had a card with a recommended crew about 2.5 to 6 minutes after the facility turned High, and when a shelter filled, the affected cards were replaced in under two minutes. [Measured results](#measured-results) has the numbers.

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/timeline-dark.png"><img src="docs/images/timeline.png" alt="DRILL timeline in minutes after the main simulated quake: Flink flags 23 facilities High in 1.8 s; three situation reports at 1:36 to 1:39; 23 cards 2:32 to 6:05 after High, median 4:44; an M5.4 aftershock at 7:00 flags 4 more (27 in all) in 2.8 s, the Olympia report is rewritten 2:41 later and 5 cards follow 3:36 to 4:07 after High; shelter S-02 fills at 12:30 and 3 replacement cards arrive 1:35 to 1:50 later; the first EOC staff Accept is at 14:39. A separate box gives Alaska DOT&amp;PF 2018 times for context."></picture>

For context, not comparison: after the 2018 M7.0 Anchorage earthquake, Alaska's transportation department had its emergency operations center running 61 minutes after the quake and published its first situation report at 185 minutes ([Alaska DOT&PF briefing, 2019](https://dot.alaska.gov/comm/legislative/briefings/2019/DOTPF-Earthquake-Response-Brief-2019.PDF), slide 6).

## How the data flows

```mermaid
flowchart TB
  subgraph local["Runs on your machine"]
    direction LR
    feeds["USGS + NWS feeds<br/>(real)"]
    drill["Earthquake drill<br/>(SIMULATED)"]
    console["Dispatch console"]
    bridges["Bridge sensors<br/>(SIMULATED)"]
  end
  subgraph cc["Confluent Cloud"]
    kafka[("Kafka topics")]
    ml["Flink SQL<br/>ML_DETECT_ANOMALIES<br/>per-bridge normal band"]
    flink["Flink SQL<br/>exposure → facility risk<br/>and zone counts"]
    req["Dispatch request<br/>5 crews ranked by Flink"]
    agent(("Dispatch agent<br/>Claude via AI_RUN_AGENT"))
    zonereq["Situation report request<br/>first High, then each doubling"]
    sitrep(("Situation-report agent<br/>Claude via AI_RUN_AGENT"))
    stale["Flink SQL: card sends<br/>people to a full shelter"]
    lt[("Lightning Tables")]
    rtce["Real-Time Context Engine<br/>MCP tool"]
  end
  feeds --> kafka
  drill --> kafka
  bridges --> kafka
  kafka --> ml
  ml -->|"flagged bridge reading<br/>raises quake exposure to High"| flink
  kafka --> flink
  flink -->|"facility High<br/>2–3 s after quake"| req
  req --> agent
  agent -->|"card<br/>2.5–6 min after High"| kafka
  flink -->|"zone exposure"| zonereq
  zonereq --> sitrep
  sitrep -->|"situation report<br/>~1.5 min after quake"| kafka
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

The feed poller, the drill and the console run on your machine; everything else is Kafka topics, Flink SQL statements and Lightning Tables in Confluent Cloud. Times on the arrows are from the measured drill ([Measured results](#measured-results)).

The same paths in Confluent Cloud's Stream Lineage (its live graph of producers, topics, Flink statements and consumer groups), captured during the drill:

![Stream Lineage nodes in three groups: the situation-report agent from zone_impact through sitrep_triggers and sitrep_requests to sitreps, the dispatch agent from dispatch_candidates through dispatch_requests to dispatches, and the re-plan loop from dispatches through stale_dispatches and replan_requests back to dispatches.](docs/images/lineage-agent-path.png)

*Recomposed from Stream Lineage grabs taken in Confluent Cloud during the drill (boxes real, arrows redrawn). The [whole pipeline](docs/images/lineage-full.png) is [described below](#whole-pipeline-lineage).*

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

The situation-report agent ([sql/48 agent](terraform/sound-response/sql/48-agent-sitrep.sql), [sql/49 agent call and reply parsing](terraform/sound-response/sql/49-insert-sitreps.sql)) is a separate agent because it has a different reader and a different trigger: EOC staff's picture of a zone, not a crew choice for a facility. It has no tools: every fact it reports is a count Flink already computed and put in its task, so it has nothing to look up and nothing to invent from. It reuses the dispatch agent's model and its `DRILL:` rule.

## What happens in a drill

The scripted drill (seed 42, real-time speed: one drill minute per minute) seeds 120 fictional facilities, 20 crews and 4 shelters, then plays a 40-minute timeline that starts 3 minutes before the main quake. Times are minutes after the main quake, as in the timeline above. The measurements are from the drill run on Confluent Cloud on 2026-12-12, except the Driftwood Bridge row, which is from the 2026-12-14 recording; the numbers for each step are in [Measured results](#measured-results).

| After the main quake | What happens |
| --- | --- |
| 0:00 | A simulated M6.1 earthquake 12 km southwest of Tacoma. Within 2 seconds Flink marks **23 facilities High** risk, in three NWS zones. |
| 0:00 to 2:00 | **Bridge sensor (SIMULATED).** Driftwood Bridge is 26.1 km from the quake, in its outer ring. In the 2026-12-12 recording the distance rule alone left it Elevated, with no card. In the 2026-12-14 recording its simulated sensor read 0.13 g against a normal band of under 0.04 g, so Flink raised it to **High** and one card was drafted for EOC staff. High means inspect first, not damaged. In that recording 24 facilities were High at 3 minutes after the quake (the 23 above plus Driftwood Bridge) and 28 after the aftershock. |
| 1:36 to 1:39 | The situation-report agent drafts one situation report for each of the three zones (18, 4 and 1 High facilities), for example "DRILL: Zone WAZ316: 18 facilities at High risk; 4,574 occupants in High or Elevated facilities." The console shows them under Zone briefings, beside each zone's live counts and what still needs attention. |
| about 2:30 to 6:05 | The dispatch agent drafts a card for each High facility, and the console shows it at the next once-a-minute Lightning commit: two crew options with ETAs, a shelter, and the agent's reason. Each agent's reply line starts with `DRILL:`, and every card and report is labelled DRILL. |
| 7:00 | An M5.4 aftershock 8 km northeast of Olympia. **4 more facilities turn High (27 in all)**. The zone it hit goes from 1 to 5 High facilities and gets a new report 2 min 41 s later. About 4 minutes after the aftershock, the dispatch agent drafts cards for the 5 facilities whose risk now comes from it: the 4 new ones and a clinic that was already High. |
| 12:30 | Shelter S-02 runs out of space. Flink flags every open card that sends people there; under two minutes later the dispatch agent has re-planned **3 facilities** to other shelters. Their 6 old crew options are struck through as Withdrawn (`SUPERSEDED` in the data). |
| 14:39 to 32:49 | EOC staff accept 8 crew options in the console; each Accept is recorded on the `decisions` topic. |
| 37:00 | Both quakes expire and every facility returns to Normal. |

<a id="replan-recording"></a>The re-plan, recorded from the [offline replay](#replay-a-recorded-drill-offline) of this drill:

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/replan-motion-dark.gif"><img src="docs/images/replan-motion.gif" alt="Offline replay of the DRILL: the pinned card for Rushing Hollow Substation sends its occupants to Umber Community Shelter (S-02); when S-02 fills the card gets a shelter full tag, then shows Re-planned with new utility crews, Spruce Community Shelter (S-01) and the agent&#39;s reason saying S-02 was excluded, with the two earlier options struck through as Withdrawn."></picture>

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/console-overview-dark.png"><img src="docs/images/console-overview.png" alt="Dispatch console during an earthquake DRILL: map with large red High-risk markers inside two dashed DRILL quake circles, three zone briefings with Needs attention lines, and cards."></picture>

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/sensor-drill-dark.gif"><img src="docs/images/sensor-drill.gif" alt="Animation of the console replaying the 2026-12-14 DRILL (simulated): the quake, the Driftwood Bridge sensor chart with a 0.13 g reading above its normal band of under 0.04 g, the bridge at High, the chart still holding the flagged readings when its card arrives, and EOC staff deciding"></picture>

The bridge sensor beat on its own: Driftwood Bridge from the quake to its card, from the console replaying the 2026-12-14 cloud drill (DRILL, SIMULATED).

| Zone briefings | A recommendation card | After the shelter fills |
| --- | --- | --- |
| <picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/briefing-closeup-dark.png"><img src="docs/images/briefing-closeup.png" alt="Zone briefings: Tacoma, Olympia and other-area cards, each with live High/Elevated/occupant counts, open shelter spaces, an amber Needs attention line and the situation-report agent's DRILL report."></picture> | <picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/card-closeup-dark.png"><img src="docs/images/card-closeup.png" alt="Pinned recommendation card for Wagtail Ridge Health Clinic: DRILL, Critical, M6.1 quake tags, recommended and alternate crew in a label column, the agent's reason, and Accept recommended, Accept alternate and Reject buttons."></picture> | <picture><source media="(prefers-color-scheme: dark)" srcset="docs/images/replan-dark.png"><img src="docs/images/replan.png" alt="Re-planned card for Plover Flats Clinic: crew C-04 en route, the agent's reason saying shelter S-02 was eliminated as full, and an open history of two struck-through withdrawn options linked &quot;Replaced by crew C-04 / C-01 (re-plan)&quot;."></picture> |
| Each zone's live counts, what still needs attention, and the situation-report agent's newest report. A report keeps the counts it was written from (its "report as of" time), while the "Now:" line above it is live, so the two can differ (shelter spaces, for example). | Two crew options, a shelter and the agent's reason. The same nearest crew can be recommended at several facilities; the card then says "Same crew also recommended at: …" and EOC staff decide with Accept. | After shelter S-02 filled, the re-plan request named it as full and the agent chose another shelter: the old options show as Withdrawn and the new ones send people to another shelter. |

## Measured results

Measured on Confluent Cloud in a full drill at real time (seed 42, 2026-12-12; the Driftwood Bridge row is from two drills on 2026-12-14), from timestamps the pipeline writes: the quake's `occurred_at`, a facility's `flagged_at` (turned High) and `recommended_at` (card written), a report's `written_at`, and a shelter's `as_of`. These are drill measurements, not a comparison with any real operations center.

| Step | Measured |
| --- | --- |
| Quake → facility marked High | 1.8 s (first quake, 23 facilities) and 2.8 s (aftershock, 5 facilities) |
| Quake → situation report written | 1 min 36 s, 1 min 38 s and 1 min 39 s for the three zones the first quake hit; 2 min 41 s after the aftershock for the new report on the zone it hit |
| Facility High → card written, first quake (23 facilities) | 2 min 32 s to 6 min 5 s, median 4 min 44 s |
| Facility High → card written, aftershock (5 facilities) | 3 min 36 s to 4 min 7 s, median 3 min 52 s |
| Recommendation cards written | 28 cards (23 + 5) for 27 facilities (one facility had a card for each quake), 2 crew options each, all labelled DRILL; 27 facilities High at the peak |
| Situation reports written | 3 zones, plus 1 updated report after the aftershock, all labelled DRILL |
| Shelter full → replacement card | 1 min 35 s to 1 min 50 s, for 3 facilities (their 6 old crew options shown as Withdrawn). The full moment is the shelter's `as_of` on the first row showing 0 spaces (20:57:34 UTC), which is the drill's scripted fill (12:30 after the main quake). |
| EOC staff decisions | 8 Accepts recorded through the console |
| Bridge sensor raise (2026-12-14, two drills) | Driftwood Bridge (26.1 km, outside the High radius) was High in both drills. Flink's model flagged its reading (2 and 3 flagged readings) and the 0.20 g alarm level flagged none. One card per drill, keyed to the quake, with the reason quoting 0.13 g against a normal band of under 0.04 g. The four quiet bridges raised no model flags |
| High count (2026-12-14 recording) | 24 High at 3 minutes after the quake and 28 after the aftershock; the extra facility in each count is Driftwood Bridge (F-097) |
| Pipeline health before the 2026-12-12 drill (`uv run status`) | 11 statements running, 26 completed, 0 failed; 10 of 10 Lightning Tables active (the sensor statements and `sensor_readings_scored` did not exist yet); none pending at the pool's cap |
| Cloud cost of one session (2026-12-11, about 1.5 hours, one drill) | about $12 of Confluent Cloud credit |

Where the minutes go: flagging a facility High takes about 2 seconds. After that, a request passes through four Flink statements before the agent is called (impacted facilities, candidates, requests, then the agent call), and each one sees its input only when the statement before it commits, once a minute. Those waits probably account for about two of the minutes: the situation reports, which take three such steps and an agent with no tools, arrive at about 1.5 minutes. The rest is the agent at work: a call to Claude per facility, in which the agent reads shelter space through its tool. [sql/32](terraform/sound-response/sql/32-facility-state.sql) and [sql/33](terraform/sound-response/sql/33-zone-impact.sql) already read their input before the commit (`read-uncommitted`), which is why a facility turns High in 2 seconds; doing the same on the agent path is the next change, and needs a cloud drill to measure. The 23 cards for the first quake arrived spread out from 2 min 32 s to 6 min 5 s rather than all at once, which suggests the agent works through the requests one after another. The console reads through Lightning Tables, which take Flink's output at a once-a-minute commit, so a card or report can reach the console up to a minute after it is written.

Known limit: a zone is reported at the highest level its High count crossed in one update, and a single update can take a zone from 0 to 18 High, so in practice each zone gets one report per quake rather than one per doubling. Reporting each step of a jump is future work.

## Replay a recorded drill offline

[`data/drill-replay/`](data/drill-replay/) is a snapshot of the Lightning Tables taken 36 minutes after the first quake in a real cloud drill on 2026-12-12, with 27 High facilities, the re-plan, three zone situation reports and the 8 Accepts recorded through the console. The console serves it with the status line "Offline replay of a recorded drill — not live":

```shell
uv run console --fake data/drill-replay    # then open http://127.0.0.1:8000
```

To watch the whole drill unfold instead, [`data/drill-timeline/`](data/drill-timeline/) holds 69 snapshots of the same drill from the first quake to that moment, played forward at 10x (about 3.5 minutes, then it holds the last frame); the status line shows the drill minute, e.g. "T+12:30 of 35:51, 10x":

```shell
uv run console --fake data/drill-timeline  # --speed 20 plays it twice as fast
```

Both commands work the same in Windows PowerShell. The console binds to 127.0.0.1 and has no login; keep it that way.

## Run it yourself

Offline, with only [uv](https://github.com/astral-sh/uv) installed: `uv run console --fake data/drill-timeline`, then open http://127.0.0.1:8000 ([details](#replay-a-recorded-drill-offline)). The command is the same in PowerShell.

A run on Confluent Cloud needs an account with a payment method, plus Git, uv, Terraform and the Confluent CLI ([install steps for Mac and Windows](docs/runbook.md#prerequisites)). `uv run deploy` creates everything, including the cluster, and `uv run destroy` removes it ([deploy](docs/runbook.md#1-deploy), [run the drill](docs/runbook.md#4-run-the-drill-at-speed-1), [clean up and cost](docs/runbook.md#clean-up-and-cost)). A session of about 1.5 hours with one 40-minute drill used about $12 of Confluent Cloud credit. Developer tools (a local broker, Flink SQL from the terminal, drill options) are in [the runbook](docs/runbook.md#8-developer-tools).

## How it works

Every Flink object is one SQL file in [terraform/sound-response/sql/](terraform/sound-response/sql/), deployed by [main.tf](terraform/sound-response/main.tf) as a statement named `sound-...`.

- **Ingest.** [`hazard-ingest`](scripts/hazard_ingest.py) polls the USGS and NWS feeds into `hazard_raw`, and [sql/30 hazard events](terraform/sound-response/sql/30-hazard-events-from-raw.sql) normalizes them into `hazard_events`. The [drill](scripts/drill.py) writes its simulated inputs directly (SQL files 20 to 27).
- **Bridge sensors.** The [drill](scripts/drill.py) writes simulated bridge readings to `structure_telemetry`. [sql/29 scored readings](terraform/sound-response/sql/29-insert-sensor-readings-scored.sql) scores each with `ML_DETECT_ANOMALIES` into `sensor_readings_scored`, and [sql/29 sensor hazards](terraform/sound-response/sql/29-insert-sensor-hazards.sql) turns a flagged reading into a `SENSOR` hazard. [sql/31](terraform/sound-response/sql/31-facility-exposure.sql) uses it to raise a facility inside the quake's outer ring to High. A sensor alone makes a bridge Elevated and never drafts a card.
- **Current state in Flink.** [sql/31 facility exposure](terraform/sound-response/sql/31-facility-exposure.sql), [sql/32 facility state](terraform/sound-response/sql/32-facility-state.sql) (Normal, Elevated, High) and [sql/33 zone impact](terraform/sound-response/sql/33-zone-impact.sql).
- **The dispatch agent.** [sql/43 facility crew ranking](terraform/sound-response/sql/43-materialize-facility-crew-ranking.sql), [sql/43 dispatch requests](terraform/sound-response/sql/43-insert-dispatch-requests.sql), [sql/40 model](terraform/sound-response/sql/40-model-dispatch.sql), [sql/41 RTCE tool](terraform/sound-response/sql/41-tool-rtce.sql), [sql/42 agent and prompt](terraform/sound-response/sql/42-agent-dispatch.sql) and [sql/44 dispatches](terraform/sound-response/sql/44-insert-dispatches.sql).
- **Re-plan.** [sql/45 stale dispatches](terraform/sound-response/sql/45-insert-stale-dispatches.sql), [sql/46 re-plan requests](terraform/sound-response/sql/46-insert-replan-requests.sql) and [sql/47 re-planned dispatches](terraform/sound-response/sql/47-insert-replanned-dispatches.sql).
- **The situation-report agent.** [sql/48 triggers](terraform/sound-response/sql/48-insert-sitrep-triggers.sql), [sql/48 requests](terraform/sound-response/sql/48-insert-sitrep-requests.sql), [sql/48 agent](terraform/sound-response/sql/48-agent-sitrep.sql) and [sql/49 situation reports](terraform/sound-response/sql/49-insert-sitreps.sql); the console shows them under **Zone briefings**.
- **Serving.** Eleven topics are Lightning Tables. The [console](scripts/console.py) (FastAPI and Leaflet) and the dispatch agent query them with plain SQL.

<a id="whole-pipeline-lineage"></a>The [whole pipeline in Stream Lineage](docs/images/lineage-full.png) shows all 48 nodes during the 2026-12-12 drill, before the sensor statements were added: two producers, 21 topics, 15 Flink statements and 10 consumer groups.

[docs/data-model.md](docs/data-model.md) has every topic, column and key, the risk rule, the drill clock and both agents' reply formats.

## Safety and data provenance

- **Labelled.** Every hazard row and every table derived from it carries `source` and `is_drill`, and no join or aggregation drops them. When `is_drill` is true, each agent's reply line starts with `DRILL:` (a drill reply without it is dropped), and the console shows DRILL on every simulated item.
- **Fictional.** Facilities, crews, shelters, sensors and EOC staff are invented; no real agency, hospital, school or company is named. Sensor readings are simulated and not calibrated, and a quiet sensor does not mean a sound bridge.
- **Real data is only the public hazard feeds.** USGS earthquakes and NWS alerts, attributed in the console while a real hazard is on the map. No personal data.
- **No outbound actions.** Agents write only to Kafka topics, and the console only reads state and records decisions. Nothing sends a message or dispatches anything outside the demo.
- **Tested.** `uv run pytest` runs the test suite, including the safety checks: no known real institution names (the facility list is checked against a list of real institutions), no secrets (every tracked file scanned for credentials) and the SQL contract (every derived table's `CREATE` carries `source` and `is_drill`).

## Credits and licence

Built for the Confluent AI Day hackathon (December 2026) on the [confluentinc/quickstart-streamhouse](https://github.com/confluentinc/quickstart-streamhouse) skeleton (deploy and destroy tooling, `terraform/core`, Real-Time Context Engine setup), used under the [Apache License 2.0](LICENSE). Sound Response is released under the same licence.

Earthquake data: [U.S. Geological Survey](https://earthquake.usgs.gov/earthquakes/feed/). Weather alerts: [National Weather Service](https://www.weather.gov/documentation/services-web-api).
