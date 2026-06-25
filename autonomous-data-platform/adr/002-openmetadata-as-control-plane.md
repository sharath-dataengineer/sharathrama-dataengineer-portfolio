# ADR-002: OpenMetadata as Control Plane

## Status

Accepted

## Context

The platform needs a unified graph for tables, lineage, ownership, and tags. Building a custom catalog duplicates years of work.

## Decision

Adopt OpenMetadata as the metadata control plane. All monitors and the copilot read/write through OM APIs.

## Consequences

**Positive:** Mature REST API, lineage UI, community momentum.

**Negative:** Operational overhead of OM deployment; version upgrades require planning.
