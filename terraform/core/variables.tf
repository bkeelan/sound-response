# ---------------------------------------------------------------------------
# Core infrastructure variables — AWS-only.
#
# This demo is AWS-only by design: Real-Time Context Engine (RTCE) and Flink
# Native Inference are both AWS-only. There is deliberately no Azure path here.
# ---------------------------------------------------------------------------

variable "resource_prefix" {
  description = "Prefix applied to every named Confluent resource (env, cluster, compute pool, service accounts). A random suffix is appended so multiple deployments can coexist in one org."
  type        = string
  default     = "streamhouse"

  validation {
    condition     = can(regex("^[a-z0-9-]{1,32}$", var.resource_prefix))
    error_message = "resource_prefix must be lowercase alphanumeric/hyphen, 1-32 chars."
  }
}

variable "deployment_name" {
  description = "Fixed base name for every named resource, for a recorded demo: SOUND-RESPONSE gives SOUND-RESPONSE-ENV, SOUND-RESPONSE-CLUSTER, and so on. Leave empty (the default) to use resource_prefix plus a random suffix, so workshop deployments can coexist."
  type        = string
  default     = ""

  validation {
    condition     = can(regex("^([A-Za-z0-9-]{1,32})?$", var.deployment_name))
    error_message = "deployment_name must be letters, digits, or hyphens, up to 32 chars."
  }
}

variable "environment_name" {
  description = "Optional base name for just the environment, cluster, and compute pool (SOUND-RESPONSE gives SOUND-RESPONSE-ENV). Defaults to deployment_name. Service accounts and API keys keep deployment_name, because their names must be unique across the organization."
  type        = string
  default     = ""

  validation {
    condition     = can(regex("^([A-Za-z0-9-]{1,32})?$", var.environment_name))
    error_message = "environment_name must be letters, digits, or hyphens, up to 32 chars."
  }
}

variable "cloud_region" {
  description = "AWS region for deployment. Must be an RTCE-supported region (default us-east-1)."
  type        = string
  default     = "us-east-1"
}

variable "kafka_cluster_type" {
  description = "Kafka cluster type: basic (default), standard, or dedicated (1 CKU). Flink and Lightning/RTCE on a Basic cluster are UNVERIFIED for this lab; if statements or Lightning tables fail to start on Basic, set standard (the known-good fallback from the quickstart). Changing the type on an existing cluster replaces it. `uv run deploy` picks a type from the region (scripts/tfvars.py) unless TF_VAR_kafka_cluster_type is set."
  type        = string
  default     = "basic"

  validation {
    condition     = contains(["basic", "standard", "dedicated"], var.kafka_cluster_type)
    error_message = "kafka_cluster_type must be basic, standard, or dedicated."
  }
}

variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API Key"
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API Secret"
  type        = string
  sensitive   = true
}

# Deploy into an environment the attendee already has. They may be only EnvironmentAdmin there,
# so core creates no environment or service accounts, and user_id owns every API key.
variable "existing_environment_id" {
  description = "ID of an existing Confluent environment (env-...) to deploy into. Leave empty (the default) to create a new environment."
  type        = string
  default     = ""
}

variable "user_id" {
  description = "ID of the deploying Confluent user (u-...). Owns every API key when existing_environment_id is set."
  type        = string
  default     = ""
}
