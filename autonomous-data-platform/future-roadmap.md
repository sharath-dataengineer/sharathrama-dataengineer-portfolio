# Future Roadmap

## Now (0–3 months)

- [x] Freshness monitor with partition-level SLAs
- [x] Schema drift detector with contract registry
- [x] RCA generator v1 (timeline + lineage)
- [ ] Copilot beta: lineage + ownership queries
- [ ] Cost monitor with EMR job tagging

## Next (3–6 months)

- [ ] Predictive failure scoring (ML on historical runs)
- [ ] Auto-compaction recommendations for Iceberg
- [ ] Integration with DataHub as alternate catalog backend
- [ ] Self-service SLA wizard for domain teams

## Later (6–12 months)

- [ ] Closed-loop remediation (approved runbooks only)
- [ ] Cross-region failover playbooks
- [ ] FinOps dashboard with chargeback exports
- [ ] Federated data mesh contract enforcement

## Non-Goals (explicit)

- Replacing Spark, Airflow, or Kafka
- Auto-deleting production data without human approval
- Building a proprietary warehouse engine
