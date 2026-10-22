# Spark Performance Playbook

> Deep Spark expertise: problem → root cause → detection → optimization → benchmarks.

## Topics

| Topic | Focus |
|-------|-------|
| [Broadcast Joins](./topics/broadcast-joins/) | Eliminate shuffle on star joins |
| [Skew Handling](./topics/skew-handling/) | Straggler task mitigation |
| [AQE](./topics/aqe/) | Runtime-adaptive plans |
| [Bucketing](./topics/bucketing/) | Colocate join keys |
| [Partitioning](./topics/partitioning/) | Pruning vs small files |
| [Caching](./topics/caching/) | Iterative workload reuse |
| [Shuffle Optimization](./topics/shuffle-optimization/) | Reduce spill & bytes |
| [Memory Tuning](./topics/memory-tuning/) | Heap & off-heap balance |
| [Executor Tuning](./topics/executor-tuning/) | Cluster right-sizing |
| [File Sizing](./topics/file-sizing/) | Target file layout |
| [Compaction](./topics/compaction/) | Rewrite fragmented tables |

Each topic includes production guidance and `examples/`.

## Grounded in Production

Every technique here was applied on real workloads, not synthetic benchmarks. Over 12+ years — most recently at a large US financial-software company running **100+ production Spark pipelines** across CRM, clickstream, contact-center, and billing/analytics domains — these patterns delivered:

- **40% faster pipeline runtimes** at the most recent role through CDC-aware medallion lakehouse architecture, join-strategy selection, skew handling, and partition redesign. Earlier engagements in insurance, finance, and legal/financial data delivered **30–60% runtime reductions** through similar architecture-level redesigns.
- **30% compute cost reduction** from EMR Serverless right-sizing, shuffle reduction, and executor tuning.
- **$50K+/year** cloud savings from per-job cost attribution, dynamic partition overwrite, and compaction policy.

The before/after numbers in each topic are representative of these workloads, generalized to protect confidentiality. The goal is decision guidance you can defend in an architecture review — not config you paste blindly.
