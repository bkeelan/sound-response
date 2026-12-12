# Submission draft (Confluent AI Day hackathon)

Working draft for the submission form and the 3-minute video. The form is due 2026-12-13 23:59 PST; aim to submit by early evening. The submission itself is the author's; this file only holds the text.

Placeholders in `«…»` must be filled from the recorded drill before submitting. Never submit a number that was not measured in that run.

## Business problem and benefit (form, ≤ 120 words)

> In a major Puget Sound earthquake, emergency operations centers face what the Cascadia Rising exercise after-action reports describe: several disconnected tracking tools, data copied by hand between them, and resource requests whose status nobody can see. Sound Response, a fictional regional operations center, replaces that with one continuously current picture. Real USGS and NWS feeds plus a clearly labeled DRILL scenario stream through Kafka and Flink into Lightning Tables, where streaming agents query live state over MCP. They recommend crew dispatches and re-plan when a shelter fills, and every recommendation is a Kafka record a human accepts or rejects. In our drill, a quake reached the map in «H1» s and the first dispatch recommendation followed in «H2» s.

(119 words with the placeholders; recount once they are filled. Source for the after-action claims: the Cascadia Rising 2016 statewide after-action report for Oregon, Observations 3.4, 4.4 and 6.5. Keep agency names out of the form text. The dispatch and re-plan sentences are planned: keep them only if the recorded drill shows them working. If the sitrep agent ships, add "and draft situation reports" after "fills". If the crew-taken re-plan ships, say "when a shelter fills or a crew is taken"; otherwise say only "when a shelter fills".)

## 20-second spoken opener

> When the ground stops shaking, the hard part is knowing what is true right now. This is Sound Response, a fictional emergency operations center for Puget Sound, running a simulated drill. Watch live state recolor the map, and an agent re-plan the moment a shelter fills.

Say "drill" aloud once, and keep the DRILL banner on screen the whole time.

## Hero metrics

All three are measured in the recorded drill and shown as drill measurements. There is no baseline from a real operations center, so make no percentage or "faster than" claims. H2 and H3 are planned: record them only if dispatches and the shelter-full re-plan are wired in the recorded drill, and drop them otherwise.

| # | Metric | Start | End | How measured | Value |
|---|---|---|---|---|---|
| H1 | Hazard to map | `hazard_events` row timestamp of the M6.1 (T+3:00) | first facility marker recolors in the console | Kafka record timestamp vs. the console's first poll that returns the new `facility_state` row; break down ingest, Flink, Lightning commit (once a minute), console poll | «H1» s, measured from the T+3 M6.1 in the Dec 13 recording (the 66 s seen at T+10 on Dec 11 is not this number) |
| H2 | HIGH to recommendation | `impacted_facilities.impacted_at` | `dispatches.recommended_at` of option 1 for the same facility and event | per-row difference over the drill; report median and max | median «H2» s, max «H2max» s over «N» facility events |
| H3 | Shelter full to re-plan | `stale_dispatches.detected_at` for S-02 (T+15:30) | `recommended_at` of the row that supersedes it | per-row difference; report the first and the slowest | «H3» s |

Say this when presenting H1: the number is end to end, not Lightning latency. It includes Flink's once-a-minute commit into Lightning; measure that hop and show it separately. As context only, not a measured improvement: one Cascadia Rising after-action report found agencies that reached Day 4 of the exercise without knowing whether their resource requests had been filled (source: the same Oregon report, Observation 6.5).

## Connectors

> We used no managed connectors. Two small Python producers write to Kafka: `hazard-ingest` polls the public USGS earthquake GeoJSON feed and NWS active alerts for Washington once a minute into `hazard_raw`, and `drill` writes the simulated facilities, crews, shelters, sensors, and the scripted earthquake. We read up on the managed HTTP Source V2 connector for the feeds but kept the poller, for cost: our whole budget was a trial credit, and we could not find the connector's price. The poller also skips features it has already sent; the USGS past-hour feed resends them on every poll, and we found no documented way for the connector to skip them. Everything downstream (parsing, exposure, risk, aggregation, agent calls) runs as Flink SQL in Confluent Cloud.

The cost reason was confirmed by the author, and the decision is recorded on BRE-19 (the connector is deferred until after the submission). If the feeds move to a managed connector before the recording, rewrite this answer.

## Code to paste

- `facility_exposure`: [`terraform/sound-response/sql/31-facility-exposure.sql`](../terraform/sound-response/sql/31-facility-exposure.sql).
- Dispatch INSERT with `AI_RUN_AGENT`: from lane A's `sql/4*.sql`, once it is final.
- Avro schemas for `hazard_events`, `facility_state` and `dispatches`: export them from Schema Registry after the recording deploy.

## Feature feedback (form)

Each item: what worked, what we observed, the effect, and a suggestion.

> Lightning Tables made serving easy: the console and the agents read the same current state with plain SQL. Four things cost us time. (1) A table-creating Flink statement reports RUNNING before the catalog can serve the table, so a statement that reads it seconds later fails with "Table does not exist" or, after a materialized table, only "Internal error occurred". We added a fixed 60 s wait between statements; a readiness signal or a documented delay would remove that. (2) The quickstart we started from appeared to return every version of an upsert key on the older query endpoint, while `/query/v1` returns the latest row per key. We dedupe newest-first to be safe; a note on the difference between the endpoints would help. (3) A Basic cluster rejected the Real-Time Context Engine reader's topic-level DeveloperRead with a 403, and we did not find this in the Lightning prerequisites; stating the minimum cluster type up front would help. (4) Our first streaming agent run failed with only "Unknown final reason: UNKNOWN". The cause, finish_reason "length" at max_tokens 1024, appeared only in the agent's system log table; naming the model's finish_reason in the surfaced error would have saved the search.

(Keep the whole paragraph under the form's limit; if it is over, drop item 2 first.)

## Video shot list (3:00 hard limit)

Start `uv run hazard-ingest` before the drill and keep it running for the whole recording: without it nothing reaches `hazard_raw`, the real-feed half of the story is missing from the console, and Stream Lineage shows no `hazard_raw` or USGS/NWS producer. Record the full drill once at speed 1 and cut it. A drill T+ clock stays burned in the corner, so every cut reads as a jump in time. Label each time-lapse "cut" on screen. Never speed up the narration.

| Time | On screen | Narration |
|---|---|---|
| 0:00–0:12 | The console is already live: DRILL banner, T+ clock, quiet map. A 2 s title: "Sound Response: Puget Sound regional operations (fictional)" | Opener, first sentence. |
| 0:12–0:30 | Split screen: topic list in Confluent Cloud (`hazard_raw` with real USGS/NWS rows, drill topics marked) and the map | "Real hazard feeds and a scripted drill both land in Kafka; the drill is labeled everywhere." |
| 0:30–0:55 | T+3:00, the M6.1 lands; markers recolor. Cut to the `facility_exposure` statement and its output rows | "Flink SQL joins the quake with every facility and scores risk as it streams." |
| 0:55–1:15 | A Lightning query on `zone_impact` beside the same zone on the map, with an H1 overlay held in real time for about 5 s | "Lightning Tables serve that state; the map and the agents read the same rows. Quake to map: «H1» seconds." |
| 1:15–1:40 | Planned; record only if wired. Dispatch cards appear (crew, ETA, shelter, WHY, DRILL chip). With BRE-38, `--auto-accept` moves the crew named on the card; without it, keep the crew layer out of this shot | "A streaming agent reads live state over MCP and recommends a crew for each facility; «H2» seconds after it turns HIGH." |
| 1:40–2:15 | Planned; record only if wired. Labeled cut to T+15:30: S-02 reaches 0; the old card strikes through as SUPERSEDED and the new card names another shelter | "When a shelter fills, the agent re-plans on its own and says why. Shelter full to new plan: «H3» seconds." |
| 2:15–2:35 | Optional T+10 aftershock beat, or the sitrep panel if it shipped. Otherwise extend the re-plan shot | One line. |
| 2:35–2:50 | Stream Lineage view of the pipeline | "Every step is a Kafka topic and a Flink statement, so every decision is replayable." |
| 2:50–3:00 | Architecture frame (feeds + drill → Kafka → Flink SQL → Lightning Tables → streaming agents → console), the three hero numbers, "every event was a drill; the feeds are real; no real event was handled" | Closing line. |

Accept and Reject are not wired to a consumer. Do not click them on camera. Crews move through `--auto-accept`. Only with BRE-38 (lane D) does it move the crew named on the agent's card; without BRE-38 it moves the nearest crew regardless of the card.

## Stream Lineage checklist

- [ ] Captured after the recording drill, with every topic and statement from the run visible: `hazard_raw` → `hazard_events` → `facility_exposure` → `facility_state` → `zone_impact`, plus the agent path to `dispatches`.
- [ ] Both producers visible: `sound-response-usgs-nws-feeds` into `hazard_raw` (needs `hazard-ingest` running inside the lineage time window) and `sound-response-drill-simulated` into the source topics; the re-plan loop `dispatches` → `stale_dispatches` → `replan_requests` → back into `dispatches`.
- [ ] Time range set to cover the drill (Last 1 hour); the default view shows only the last 10 minutes. Export (lower-right tool panel) renders the current view at high resolution: zoom until labels read, then crop.
- [ ] No API keys, account ids, or email addresses in the frame; crop the account menu.
- [ ] Uploaded to a public image link and opened in a logged-out browser.

## Don'ts

1. Don't open with an intro, a logo, or statistics slides; the console is on screen in the first 10 s.
2. Don't speed up narration or cut without the T+ clock and a "cut" label.
3. Don't show a frame without the DRILL banner, or imply the operator is a real agency.
4. Don't show unfinished features: placeholder panels, error toasts, Accept clicks.
5. Don't quote a number that was not measured in the recorded run, and don't run past 3:00.
6. Before submitting: the video is public or unlisted and plays logged out, and every link in the form opens.

## Pre-submission checklist

- [ ] BRE-38 is merged before the recording, or the dispatch shot keeps crews off screen.
- [ ] Every planned line (dispatches, re-plan, H2, H3, sitrep) is either shown working in the recording or removed from the form and the script.
- [ ] H1 is measured from the T+3 M6.1 in the recording.
- [ ] The problem statement is recounted at ≤ 120 words with the numbers filled in.
