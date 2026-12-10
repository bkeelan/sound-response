# This root takes no credentials of its own: everything is inherited from core through
# terraform_remote_state.

variable "enable_lightning" {
  description = "Create a Lightning Table (confluent_rtce_topic) for each served topic. Each one depends on the Flink statement that creates its topic, because a Lightning table enabled before its topic exists stays in FAILED."
  type        = bool
  default     = true
}
