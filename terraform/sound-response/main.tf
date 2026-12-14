# ===========================================================================
# sound-response — the Sound Response pipeline.
#
# Every Flink object is one `confluent_flink_statement` whose body is loaded verbatim from a .sql
# file in ./sql (paste-ready; bare table names resolve against the catalog and database set in
# each statement's `properties`). The schemas are the contract in docs/data-model.md.
#
# Ordering: the eight source tables are created in parallel. The hazard normalizer (30) and the
# exposure table (31) read only source tables; facility_state (32) reads facility_exposure and
# zone_impact (33) reads facility_state. Each Lightning Table is enabled once its topic exists.
# The dispatch model, tool and agent (40-42) follow, then the dispatch tables and INSERTs (43-47), then the
# situation-report agent (48-49), which only reads zone_impact and nothing of the dispatch pipeline.
# ===========================================================================

data "terraform_remote_state" "core" {
  backend = "local"
  config = {
    path = "../core/terraform.tfstate"
  }
}

data "confluent_organization" "main" {}

data "confluent_flink_region" "lab" {
  cloud  = "AWS"
  region = data.terraform_remote_state.core.outputs.cloud_region
}

locals {
  core          = data.terraform_remote_state.core.outputs
  catalog       = local.core.confluent_environment_display_name
  database      = local.core.confluent_kafka_cluster_display_name
  rest_endpoint = data.confluent_flink_region.lab.rest_endpoint

  # The catalog and database names only resolve table names when a statement starts, and the
  # provider can't update a running statement's properties, so statements ignore later changes
  # to them (lifecycle below) rather than restarting the pipeline on a rename.
  sql_props = {
    "sql.current-catalog"  = local.catalog
    "sql.current-database" = local.database
  }

  # The producer writes every telemetry record to one partition, so most buckets of structure_telemetry and of
  # sensor_readings_scored stay empty and would hold the watermark back forever. Idle detection is configurable per
  # statement (`sql.tables.scan.idle-timeout`, a Duration, default 0 ms = disabled, "Setting this value to 0 disables
  # idleness detection": https://docs.confluent.io/cloud/current/flink/reference/statements/set.html). Set it
  # explicitly here: the statements ignore later property changes, so a default we guessed wrong could not be fixed
  # by editing main.tf.
  sensor_sql_props = merge(local.sql_props, { "sql.tables.scan.idle-timeout" = "10 s" })

  source_tables = {
    hazard_raw          = "sql/20-source-hazard-raw.sql"
    hazard_events       = "sql/21-source-hazard-events.sql"
    facilities          = "sql/22-source-facilities.sql"
    crews               = "sql/23-source-crews.sql"
    crew_telemetry      = "sql/24-source-crew-telemetry.sql"
    shelter_inventory   = "sql/25-source-shelter-inventory.sql"
    structure_telemetry = "sql/26-source-structure-telemetry.sql"
    decisions           = "sql/27-source-decisions.sql"
  }

  # Topics Lightning serves to the console and agents (served_topics output). The description is
  # what RTCE shows an agent choosing a table, so it states what the rows are and how to read them.
  # pipeline_lightning_topics feeds confluent_rtce_topic.served; sitreps has its own resource so a
  # failed situation-report table can't block `served`, which the dispatch INSERTs depend on.
  pipeline_lightning_topics = var.enable_lightning ? {
    facilities        = "Fictional facilities (substations, pump stations, clinics, schools, bridges, shelters) with location, NWS zone, criticality and occupancy. Each upsert is kept as a version: order by as_of DESC and take the first row per key."
    crews             = "Fictional response crews with type, status (AVAILABLE, EN_ROUTE, ON_SITE), position and assigned facility. Each upsert is kept as a version: order by as_of DESC and take the first row per key."
    crew_telemetry    = "Position, speed and heading of a crew every 5 seconds while EN_ROUTE. Key is the crew_id; order by ts DESC for the latest fix."
    shelter_inventory = "Fictional shelters with capacity and available_spaces, a new version every 15 seconds. Order by as_of DESC and take the first row per key for current availability."
    hazard_events     = "Hazard events (quakes, weather alerts, road closures) with source (USGS, NWS, WSDOT, SIMULATED) and is_drill. A row with severity EXPIRED ends the event with the same key. Rows with is_drill true are simulated."
    facility_state    = "Current risk (OK, WATCH, HIGH) of every facility with the event driving it, source and is_drill. Each upsert is kept as a version: order by updated_at DESC and take the first row per key."
    zone_impact       = "Per NWS zone: facilities HIGH and WATCH, people exposed, crews available, shelter spaces, and the drill/real split of HIGH facilities. Each upsert is kept as a version: order by updated_at DESC and take the first row per key."
    decisions         = "Operator ACCEPT or REJECT decisions on dispatch options, keyed by dispatch_id. Simulated when is_drill is true."
    dispatches        = "Dispatch agent's crew options for HIGH-risk facilities, two per facility and event, with crew, ETA, shelter, reason, status and is_drill. Order by recommended_at DESC and take the first row per key."
  } : {}
  sitrep_lightning_topics = var.enable_lightning ? {
    sitreps = "Situation-report agent's current report per NWS zone, with the counts it was written from, source and is_drill. Simulated when is_drill is true. Order by written_at DESC and take the first row per key."
  } : {}
  # Own resource for the same reason: the anomaly model is optional to the core drill, so a failed scored table or
  # scoring statement must not block `served` or the dispatch INSERTs.
  sensor_lightning_topics = var.enable_lightning ? {
    sensor_readings_scored = "Bridge sensor readings (accel_g) with the model's expected band (forecast_value, upper_bound) and which flag fired (by_ml, by_rule), source, is_drill and run_id. Append-only: query one facility_id and run_id, newest ts first."
  } : {}
  lightning_topics = merge(local.pipeline_lightning_topics, local.sitrep_lightning_topics, local.sensor_lightning_topics)
}

# --- Source tables ----------------------------------------------------------
# No interdependencies, created in parallel. The generators and the ingest poller write into them.
resource "confluent_flink_statement" "source" {
  for_each = local.source_tables

  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-${replace(each.key, "_", "-")}"
  statement      = file("${path.module}/${each.value}")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

# --- Catalog waits -----------------------------------------------------------------------
# A table-creating statement reports COMPLETED (CREATE TABLE) or RUNNING (materialized table) before the
# Flink catalog can serve the new table, and the provider waits for nothing more; Confluent documents no
# such delay. A statement that reads the table in that window fails: "Table (or view) '...' does not
# exist" after a CREATE TABLE, and only "Internal error occurred" after a materialized table, with SQL
# that succeeds once the table has existed for a while. Each wait pauses once after the tables it follows
# are (re)created; replacing only a downstream statement does not re-run it. Python through uv, not
# `sleep`, so it also runs under Windows' cmd. 60 s has worked after the source tables; it is a guess,
# not a measured bound.
resource "terraform_data" "catalog_wait" {
  triggers_replace = [for s in confluent_flink_statement.source : s.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "terraform_data" "facility_exposure_wait" {
  triggers_replace = [confluent_flink_statement.facility_exposure.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "terraform_data" "facility_state_wait" {
  triggers_replace = [confluent_flink_statement.facility_state.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

# Lightning has the same lag: enabling it on a materialized table seconds after the statement reports
# RUNNING ends in provisioning phase FAILED with no error message, while tables that had existed for a
# minute or more were enabled in the same apply.
resource "terraform_data" "zone_impact_wait" {
  triggers_replace = [confluent_flink_statement.zone_impact.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

# --- Real hazards: hazard_raw -> hazard_events (long-running INSERT) --------------------
resource "confluent_flink_statement" "hazard_events_from_raw" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-hazard-events"
  statement      = file("${path.module}/sql/30-hazard-events-from-raw.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [confluent_flink_statement.source, terraform_data.catalog_wait]
}

# --- Facility exposure (MATERIALIZED TABLE) ----------------------------------------------
# Reads hazard_events and facilities only, but still waits for the INSERT above. A source table's
# CREATE reports COMPLETED before the Flink catalog can resolve the table, so a statement submitted
# right after it can fail with "Table (or view) 'hazard_events' does not exist". The INSERT writes
# hazard_events, so it only reaches RUNNING once the catalog sees that table. The cost: a broken
# INSERT also holds back this table, although the drill writes hazard_events directly.
# No sql.state-ttl in sql_props on purpose (see the file).
resource "confluent_flink_statement" "facility_exposure" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-materialize-facility-exposure"
  statement      = file("${path.module}/sql/31-facility-exposure.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [confluent_flink_statement.source, confluent_flink_statement.hazard_events_from_raw]
}

# --- Per-facility risk (MATERIALIZED TABLE) ----------------------------------------------
resource "confluent_flink_statement" "facility_state" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-materialize-facility-state"
  statement      = file("${path.module}/sql/32-facility-state.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [confluent_flink_statement.facility_exposure, terraform_data.facility_exposure_wait]
}

# --- Per-zone rollup (MATERIALIZED TABLE) ------------------------------------------------
resource "confluent_flink_statement" "zone_impact" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-materialize-zone-impact"
  statement      = file("${path.module}/sql/33-zone-impact.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [confluent_flink_statement.facility_state, terraform_data.facility_state_wait]
}

# --- Lightning Tables -------------------------------------------------------
# Each one waits for the statement that creates its topic: enabling Lightning on a topic that
# doesn't exist yet leaves the table stuck in FAILED. A served table created after
# those below has to be added to the depends_on list.
resource "confluent_rtce_topic" "served" {
  for_each = local.pipeline_lightning_topics

  cloud       = "AWS"
  region      = local.core.cloud_region
  topic_name  = each.key
  description = each.value

  environment { id = local.core.confluent_environment_id }
  kafka_cluster { id = local.core.confluent_kafka_cluster_id }

  # Served topics are source tables or materialized tables; a for_each resource can't depend on one
  # instance per key, so it waits for all of them.
  depends_on = [
    confluent_flink_statement.source,
    confluent_flink_statement.facility_state,
    confluent_flink_statement.zone_impact,
    terraform_data.zone_impact_wait,
    confluent_flink_statement.dispatches,
    terraform_data.dispatches_wait,
  ]
}

# ===========================================================================
# Bridge sensor readings scored by the anomaly model (sql/29)
#
# Table -> 60 s catalog wait -> INSERT scoring structure_telemetry. The table is append-only so that the flagging
# statement can run an OVER over it; it has its own Lightning Table (below) for the console's reading-vs-band chart.
# ===========================================================================

resource "confluent_flink_statement" "sensor_readings_scored" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-sensor-readings-scored"
  statement      = file("${path.module}/sql/29-table-sensor-readings-scored.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "sensor_readings_scored_wait" {
  triggers_replace = [confluent_flink_statement.sensor_readings_scored.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_sensor_readings_scored" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-sensor-readings-scored"
  statement      = file("${path.module}/sql/29-insert-sensor-readings-scored.sql")
  properties     = local.sensor_sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.source,
    terraform_data.catalog_wait,
    confluent_flink_statement.sensor_readings_scored,
    terraform_data.sensor_readings_scored_wait,
  ]
}

# Own Lightning resource, not `served`: nothing waits on it (the console reads it, no statement does), so a failed scored
# table or scoring statement cannot hold back the dispatch INSERTs or the situation reports.
resource "confluent_rtce_topic" "sensor_readings_scored" {
  for_each = local.sensor_lightning_topics

  cloud       = "AWS"
  region      = local.core.cloud_region
  topic_name  = each.key
  description = each.value

  environment { id = local.core.confluent_environment_id }
  kafka_cluster { id = local.core.confluent_kafka_cluster_id }

  depends_on = [confluent_flink_statement.sensor_readings_scored, terraform_data.sensor_readings_scored_wait]
}

# Sensor hazards (sql/29): flagged readings become SENSOR rows in hazard_events. Facility exposure (31) has no edge to
# this INSERT on purpose: 31 reads hazard_events whenever rows arrive, and the core drill must deploy even if the ML
# statement fails.
resource "confluent_flink_statement" "insert_sensor_hazards" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-sensor-hazards"
  statement      = file("${path.module}/sql/29-insert-sensor-hazards.sql")
  properties     = local.sensor_sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.source,
    terraform_data.catalog_wait,
    confluent_flink_statement.hazard_events_from_raw,
    confluent_flink_statement.sensor_readings_scored,
    terraform_data.sensor_readings_scored_wait,
    confluent_flink_statement.insert_sensor_readings_scored,
  ]
}

# ===========================================================================
# Streaming agent: dispatch pipeline (sql/40-44)
#
# Order: model, tool and agent log (40-42) -> agent (42) -> dispatches table (43) and, via `served`, its Lightning Table ->
# impacted_facilities table and INSERT (43) -> facility_crew_ranking, dispatch_candidates, dispatch_requests (43) -> INSERT into dispatches (44).
# `rtce-connection`, which the tool uses, is created by `uv run deploy` (scripts/setup_rtce.py), not here; it
# must exist before this apply reaches the tool statement.
# ===========================================================================

locals {
  dispatch_base = {
    model     = { name = "sound-model-dispatch", file = "sql/40-model-dispatch.sql" }
    tool      = { name = "sound-tool-rtce", file = "sql/41-tool-rtce.sql" }
    agent_log = { name = "sound-table-dispatch-agent-log", file = "sql/42-table-agent-log.sql" }
  }
}

# Model, tool and log table are independent of each other.
resource "confluent_flink_statement" "dispatch_base" {
  for_each = local.dispatch_base

  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = each.value.name
  statement      = file("${path.module}/${each.value.file}")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

# Same catalog lag as the source tables: CREATE AGENT resolves the model and the tool by name, so it waits.
# 60 s is the house value, not a measured bound for models and tools.
resource "terraform_data" "dispatch_base_wait" {
  triggers_replace = [for s in confluent_flink_statement.dispatch_base : s.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "dispatch_agent" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-agent-dispatch"
  statement      = file("${path.module}/sql/42-agent-dispatch.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [confluent_flink_statement.dispatch_base, terraform_data.dispatch_base_wait]
}

resource "terraform_data" "dispatch_agent_wait" {
  triggers_replace = [confluent_flink_statement.dispatch_agent.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

# --- dispatches (the agent's output) and its Lightning Table --------------------------------
resource "confluent_flink_statement" "dispatches" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-dispatches"
  statement      = file("${path.module}/sql/43-table-dispatches.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "dispatches_wait" {
  triggers_replace = [confluent_flink_statement.dispatches.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

# Its Lightning Table is enabled by confluent_rtce_topic.served (local.lightning_topics).

# --- impacted_facilities: first HIGH per facility per event ----------------------------------
resource "confluent_flink_statement" "impacted_facilities" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-impacted-facilities"
  statement      = file("${path.module}/sql/43-table-impacted-facilities.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "impacted_facilities_wait" {
  triggers_replace = [confluent_flink_statement.impacted_facilities.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_impacted_facilities" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-impacted-facilities"
  statement      = file("${path.module}/sql/43-insert-impacted-facilities.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.facility_state,
    terraform_data.facility_state_wait,
    confluent_flink_statement.impacted_facilities,
    terraform_data.impacted_facilities_wait,
  ]
}

# --- facility_crew_ranking (MATERIALIZED TABLE): standing Top-5 crews per facility -------------
# Reads facilities and crews (source tables, created and waited on above).
resource "confluent_flink_statement" "facility_crew_ranking" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-materialize-facility-crew-ranking"
  statement      = file("${path.module}/sql/43-materialize-facility-crew-ranking.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [confluent_flink_statement.source, terraform_data.catalog_wait]
}

resource "terraform_data" "facility_crew_ranking_wait" {
  triggers_replace = [confluent_flink_statement.facility_crew_ranking.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

# --- dispatch_candidates: impacted facility + its crew ranking (regular join, upsert) -------
resource "confluent_flink_statement" "dispatch_candidates" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-dispatch-candidates"
  statement      = file("${path.module}/sql/43-table-dispatch-candidates.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "dispatch_candidates_wait" {
  triggers_replace = [confluent_flink_statement.dispatch_candidates.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_dispatch_candidates" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-dispatch-candidates"
  statement      = file("${path.module}/sql/43-insert-dispatch-candidates.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.insert_impacted_facilities,
    confluent_flink_statement.facility_crew_ranking,
    terraform_data.facility_crew_ranking_wait,
    confluent_flink_statement.dispatch_candidates,
    terraform_data.dispatch_candidates_wait,
  ]
}

# --- dispatch_requests: first version of each candidate row, append-only (the agent's queue) --
resource "confluent_flink_statement" "dispatch_requests" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-dispatch-requests"
  statement      = file("${path.module}/sql/43-table-dispatch-requests.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "dispatch_requests_wait" {
  triggers_replace = [confluent_flink_statement.dispatch_requests.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_dispatch_requests" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-dispatch-requests"
  statement      = file("${path.module}/sql/43-insert-dispatch-requests.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.insert_dispatch_candidates,
    confluent_flink_statement.dispatch_requests,
    terraform_data.dispatch_requests_wait,
  ]
}

# --- The agent run: dispatch_requests -> dispatch_agent -> dispatches ----------------------
# Last in the chain: it needs the agent, the staged rows, the dispatches table, and (when Lightning is on) its
# Lightning Table, because the agent's shelter query and `drill --auto-accept` both read Lightning.
resource "confluent_flink_statement" "insert_dispatches" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-dispatches"
  statement      = file("${path.module}/sql/44-insert-dispatches.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.dispatch_agent,
    terraform_data.dispatch_agent_wait,
    confluent_flink_statement.insert_dispatch_requests,
    confluent_flink_statement.dispatches,
    terraform_data.dispatches_wait,
    confluent_rtce_topic.served,
  ]
}

# ===========================================================================
# Re-plan when a shelter fills (sql/45-47)
#
# Order: stale_dispatches table -> its INSERT (joins dispatches, shelter_inventory, facilities, facility_crew_ranking)
# -> replan_requests table -> its INSERT (first version per stale card) -> INSERT into dispatches (47, same agent).
# 47 writes into dispatches, which 45 reads; 45 skips re-planned cards ('#R1' keys) and drops a card once it is
# SUPERSEDED, so the loop runs at most once per card.
# ===========================================================================

resource "confluent_flink_statement" "stale_dispatches" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-stale-dispatches"
  statement      = file("${path.module}/sql/45-table-stale-dispatches.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "stale_dispatches_wait" {
  triggers_replace = [confluent_flink_statement.stale_dispatches.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_stale_dispatches" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-stale-dispatches"
  statement      = file("${path.module}/sql/45-insert-stale-dispatches.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.source,
    terraform_data.catalog_wait,
    confluent_flink_statement.dispatches,
    terraform_data.dispatches_wait,
    confluent_flink_statement.facility_crew_ranking,
    terraform_data.facility_crew_ranking_wait,
    confluent_flink_statement.stale_dispatches,
    terraform_data.stale_dispatches_wait,
  ]
}

resource "confluent_flink_statement" "replan_requests" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-replan-requests"
  statement      = file("${path.module}/sql/46-table-replan-requests.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "replan_requests_wait" {
  triggers_replace = [confluent_flink_statement.replan_requests.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_replan_requests" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-replan-requests"
  statement      = file("${path.module}/sql/46-insert-replan-requests.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.insert_stale_dispatches,
    confluent_flink_statement.replan_requests,
    terraform_data.replan_requests_wait,
  ]
}

# Same agent as 44 and the same Lightning dependency (the agent's shelter query). Starts after 44 so the first
# agent runs of a deploy are the original dispatches, not re-plans.
resource "confluent_flink_statement" "insert_replanned_dispatches" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-replanned-dispatches"
  statement      = file("${path.module}/sql/47-insert-replanned-dispatches.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.dispatch_agent,
    terraform_data.dispatch_agent_wait,
    confluent_flink_statement.insert_replan_requests,
    confluent_flink_statement.insert_dispatches,
    confluent_rtce_topic.served,
  ]
}

# ===========================================================================
# Situation-report agent (sql/48-49)
#
# Order: sitrep_agent (needs dispatch_model) -> sitrep_triggers table and its INSERT (reads zone_impact) ->
# sitrep_requests table and its INSERT (first version per zone level) -> sitreps table and its own Lightning
# Table -> INSERT into sitreps (49). Every edge points from these resources to existing ones, never back: no
# dispatch resource depends on anything here, so a failure here cannot stop or replace a dispatch statement.
# The long-running INSERTs start after the last dispatch INSERT (47), so on a fresh deploy the dispatch
# statements claim compute-pool capacity first.
# ===========================================================================

# CREATE AGENT resolves dispatch_model by name, hence the wait on dispatch_base. No tool.
resource "confluent_flink_statement" "sitrep_agent" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-agent-sitrep"
  statement      = file("${path.module}/sql/48-agent-sitrep.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.dispatch_base,
    terraform_data.dispatch_base_wait,
  ]
}

resource "terraform_data" "sitrep_agent_wait" {
  triggers_replace = [confluent_flink_statement.sitrep_agent.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "sitrep_triggers" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-sitrep-triggers"
  statement      = file("${path.module}/sql/48-table-sitrep-triggers.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "sitrep_triggers_wait" {
  triggers_replace = [confluent_flink_statement.sitrep_triggers.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_sitrep_triggers" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-sitrep-triggers"
  statement      = file("${path.module}/sql/48-insert-sitrep-triggers.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.zone_impact,
    terraform_data.zone_impact_wait,
    confluent_flink_statement.sitrep_triggers,
    terraform_data.sitrep_triggers_wait,
    confluent_flink_statement.insert_replanned_dispatches,
  ]
}

resource "confluent_flink_statement" "sitrep_requests" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-sitrep-requests"
  statement      = file("${path.module}/sql/48-table-sitrep-requests.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "sitrep_requests_wait" {
  triggers_replace = [confluent_flink_statement.sitrep_requests.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

resource "confluent_flink_statement" "insert_sitrep_requests" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-sitrep-requests"
  statement      = file("${path.module}/sql/48-insert-sitrep-requests.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.insert_sitrep_triggers,
    confluent_flink_statement.sitrep_requests,
    terraform_data.sitrep_requests_wait,
  ]
}

resource "confluent_flink_statement" "sitreps" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-table-sitreps"
  statement      = file("${path.module}/sql/48-table-sitreps.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }
}

resource "terraform_data" "sitreps_wait" {
  triggers_replace = [confluent_flink_statement.sitreps.id]

  provisioner "local-exec" {
    command = "uv run python -c \"import time; time.sleep(60)\""
  }
}

# Same shape as `served`, for one topic. Nothing waits on it: the console reads sitreps, no statement does.
resource "confluent_rtce_topic" "sitreps" {
  for_each = local.sitrep_lightning_topics

  cloud       = "AWS"
  region      = local.core.cloud_region
  topic_name  = each.key
  description = each.value

  environment { id = local.core.confluent_environment_id }
  kafka_cluster { id = local.core.confluent_kafka_cluster_id }

  depends_on = [confluent_flink_statement.sitreps, terraform_data.sitreps_wait]
}

# dispatch_base for the shared dispatch_agent_log table AI_RUN_AGENT writes to.
resource "confluent_flink_statement" "insert_sitreps" {
  organization { id = data.confluent_organization.main.id }
  environment { id = local.core.confluent_environment_id }
  compute_pool { id = local.core.confluent_flink_compute_pool_id }
  principal { id = local.core.app_manager_service_account_id }
  rest_endpoint = local.rest_endpoint
  credentials {
    key    = local.core.app_manager_flink_api_key
    secret = local.core.app_manager_flink_api_secret
  }

  statement_name = "sound-insert-sitreps"
  statement      = file("${path.module}/sql/49-insert-sitreps.sql")
  properties     = local.sql_props
  lifecycle { ignore_changes = [properties] }

  depends_on = [
    confluent_flink_statement.sitrep_agent,
    terraform_data.sitrep_agent_wait,
    confluent_flink_statement.dispatch_base,
    terraform_data.dispatch_base_wait,
    confluent_flink_statement.insert_sitrep_requests,
    confluent_flink_statement.sitreps,
    terraform_data.sitreps_wait,
  ]
}
