# ===========================================================================
# sound-response — the Sound Response pipeline.
#
# Every Flink object is one `confluent_flink_statement` whose body is loaded verbatim from a .sql
# file in ./sql (paste-ready; bare table names resolve against the catalog and database set in
# each statement's `properties`). The schemas are the contract in docs/data-model.md.
#
# Ordering: the eight source tables are created in parallel, then each Lightning Table is enabled
# on its topic. Derived tables, models, and agents are added by later tickets.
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

  # Topics Lightning serves to the console and agents. Keep in sync with the served_topics
  # output; the description is what RTCE shows an agent choosing a table, so it states what the
  # rows are and how to read them.
  lightning_topics = var.enable_lightning ? {
    facilities        = "Fictional facilities (substations, pump stations, clinics, schools, bridges, shelters) with location, NWS zone, criticality and occupancy. Each upsert is kept as a version: order by as_of DESC and take the first row per key."
    crews             = "Fictional response crews with type, status (AVAILABLE, EN_ROUTE, ON_SITE), position and assigned facility. Each upsert is kept as a version: order by as_of DESC and take the first row per key."
    crew_telemetry    = "Position, speed and heading of a crew every 5 seconds while EN_ROUTE. Key is the crew_id; order by ts DESC for the latest fix."
    shelter_inventory = "Fictional shelters with capacity and available_spaces, a new version every 15 seconds. Order by as_of DESC and take the first row per key for current availability."
    hazard_events     = "Hazard events (quakes, weather alerts, road closures) with source (USGS, NWS, WSDOT, SIMULATED) and is_drill. A row with severity EXPIRED ends the event with the same key. Rows with is_drill true are simulated."
    decisions         = "Operator ACCEPT or REJECT decisions on dispatch options, keyed by dispatch_id. Simulated when is_drill is true."
  } : {}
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

# --- Lightning Tables -------------------------------------------------------
# Each one waits for the statement that creates its topic: enabling Lightning on a topic that
# doesn't exist yet leaves the table stuck in FAILED. Topics of tables that later tickets create
# are added here with their own depends_on:
#   facility_state, zone_impact, dispatches, sitreps
resource "confluent_rtce_topic" "served" {
  for_each = local.lightning_topics

  cloud       = "AWS"
  region      = local.core.cloud_region
  topic_name  = each.key
  description = each.value

  environment { id = local.core.confluent_environment_id }
  kafka_cluster { id = local.core.confluent_kafka_cluster_id }

  # Every served topic here is a source table; a for_each resource can't depend on one instance
  # per key, so it waits for all of them.
  depends_on = [confluent_flink_statement.source]
}
