terraform {
  required_version = ">= 1.4" # terraform_data (main.tf)
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "= 2.96.0" # pinned exactly (HCSEC-2026-64 open); bump deliberately, with the lock file
    }
  }
}

# Configured with the Cloud API key/secret from core state, so this root never needs its own
# credentials in tfvars.
provider "confluent" {
  cloud_api_key    = data.terraform_remote_state.core.outputs.confluent_cloud_api_key
  cloud_api_secret = data.terraform_remote_state.core.outputs.confluent_cloud_api_secret
}
