# Read by scripts/setup_rtce.py (_discover_demo_topics) to pick the topic set.
output "source_topics" {
  value       = keys(local.source_tables)
  description = "Source topics the generators and the ingest poller produce into"
}

output "served_topics" {
  value       = keys(local.lightning_topics)
  description = "Topics with a Lightning Table (the console and agents read these)"
}

output "newest_first_topics" {
  value       = ["shelter_inventory", "crews", "facilities"]
  description = "Versioned upsert topics: Lightning keeps every version, so readers order by as_of DESC and take the first row per key"
}
