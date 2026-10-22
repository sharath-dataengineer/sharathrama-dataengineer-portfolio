# sharathrama-dataengineer-portfolio

Production-grade GitHub portfolio positioning **Sharath Rama** as a Data Engineer.

**Location:** `~/Documents/sharathrama-dataengineer-portfolio`

## Flagship Repositories

| Repository | Purpose |
|------------|---------|
| [autonomous-data-platform](./autonomous-data-platform/) | Intelligent, self-healing data platform |
| [data-platform-reference-architecture](./data-platform-reference-architecture/) | CTO-grade architecture handbook |
| [data-engineering-playbook](./data-engineering-playbook/) | Book-chapter depth knowledge base |
| [metadata-copilot](./metadata-copilot/) | AI assistant for metadata & lineage |
| [iceberg-health-monitor](./iceberg-health-monitor/) | Iceberg table health utility |
| [spark-performance-playbook](./spark-performance-playbook/) | Deep Spark optimization guide |

## Production Case Studies

| Folder | Purpose |
|------------|---------|
| [enterprise-data-foundation](./enterprise-data-foundation/) | Anonymized case study of a real expert-recommendation → revenue funnel data foundation I built (config-driven Spark on EMR) |
| [kafka-streaming-case-study](./kafka-streaming-case-study/) | Real-time Kafka streaming pipelines at peak-season load: sub-5-minute latency, inline DQ, exactly-once semantics, 100+ stakeholders |
| [pipeline-health-monitor](./pipeline-health-monitor/) | Proactive Spark pipeline failure prediction: SparkListener → LightGBM risk scoring → Claude-powered root cause advisory |

## GitHub Profile

Copy [profile/README.md](./profile/README.md) to `github.com/<username>/<username>` for your profile README.

## Publishing to GitHub

Each subdirectory is designed as an **independent repository**. To publish:

```bash
cd autonomous-data-platform
git init && git add . && git commit -m "Initial commit"
gh repo create autonomous-data-platform --public --source=. --push
```

Repeat for each flagship repo. Pin all six on your GitHub profile.

## Author

**Sharath Rama** — Staff Data Engineer · 12+ years · Spark · Kafka · Delta Lake · AWS
