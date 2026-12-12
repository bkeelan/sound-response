# terraform/sound-response

The Sound Response pipeline, built on `terraform/core`. [`main.tf`](./main.tf) creates one
`confluent_flink_statement` per file in [`sql/`](./sql): source tables (20s), derived tables (30s),
and the dispatch model, tool, agent and dispatch tables (40s). It then enables a Lightning Table on each
served topic. The table schemas are the contract in [`../../docs/data-model.md`](../../docs/data-model.md).
Deploy with `uv run deploy`; see [`../../docs/runbook.md`](../../docs/runbook.md).
