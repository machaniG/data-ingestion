# Urban Surge & Last-Mile Routing Lakehouse

## Overview

A cloud-native, GDPR-compliant **Data Lakehouse & Governed Semantic Layer built on Google Cloud Platform (europe-west3)** that bridges **hyper-local delivery demand forecasting with real-time urban corridor routing.** The platform combines scheduled visitor occupancy, weather friction, and public holidays with live urban traffic speeds and Autobahn closures to trigger dynamic courier re-routing alerts.


## Business Problem 

Last-mile delivery marketplaces face a constant two-sided operational tension:
1. **Demand Volatility:** Neighborhood order volumes surge unpredictably when transient visitor density spikes (tourists/business travelers), public holidays occur, or rain/freezing weather pushes consumers to order delivery instead of dining out.
2. **Supply & Routing Friction:** Simultaneously, inner-city gridlock and highway closures (such as Berlin's A100, A113, A115, and A10 South / Ludwigsfelde logistics corridors) degrade courier speeds and threaten delivery SLAs.

**What this platform delivers:**

- **Predicts hyper-local order surges** per Berlin administrative district (Bezirk) by combining occupied short-term rental bed density, meteorological friction, and regional holidays.
- **Triggers real-time re-routing flags** when high-demand districts intersect with severe traffic slowdowns or Autobahn closures.
- **Enforces Governance-as-Code** from the ingestion edge to certified BI metrics—operating at near **$0/month idle infrastructure cost**.

## System Architecture

![system architecture](assets/diagram.svg)


## Key Architectural & FinOps Trade-Offs

• **Zero-Copy Storage (GCS Iceberg + BigLake):** Raw data lands as **Apache Iceberg** tables in GCS (europe-west3 Frankfurt for EU data residency) and is queried via BigQuery External Tables—eliminating raw warehouse storage costs while preserving ACID transactions, MERGE upserts, and schema evolution.

• **Decoupled Control & Compute Planes:** Airflow acts strictly as the control plane (CloudRunExecuteJobOperator), delegating heavy Python streaming and dbt execution to ephemeral **GCP Cloud Run Jobs** that scale to zero ($0.00 when idle).

• **Cadence-Aligned Ingestion:** Polling frequencies match upstream data velocity—hourly for live traffic and weather, daily (06:15 UTC) for Autobahn roadworks, and manual triggers (schedule=None) for quarterly Inside Airbnb snapshots and annual holidays.

• **Memory-Safe Streaming:** Multi-million-row gzipped CSVs (Inside Airbnb) are streamed line-by-line over HTTP directly into PyArrow/Iceberg without loading files into worker RAM.


## Data Governance, Privacy & Observability

Governance is implemented as version-controlled **Policy-as-Code** (governance/policies/) and enforced automatically across every layer:


| **Layer**	| **Control Implemented** | **Technical Implementation** |
| ---- | ---- | ---- |
| **Privacy (GDPR Art. 5(1)(c))** | Edge Data Minimization & PII Stripping | Explicit allow-list filter (`pii_sanitizer.py`) drops `host_name`, `host_about`, and URLs before GCS write; verified by CI leak tests. `host_id` is retained as a pseudonymous key for aggregate listing analysis. |
| **Data Contracts & DLQ** | Pydantic Contracts + Circuit Breaker | Invalid rows route to `ingestion_quarantine` (sanitized); pipeline halts automatically if failure rate exceeds `5%`. |
| **Compliance Archival** | Immutable WORM Audit Storage | Separate GCS archive bucket (`governance_archive`) with object retention lock and append-only IAM (`roles/storage.objectCreator`). |
| **Warehouse Contracts** | Enforced Schemas & Unit Tests | `dbt contract: {enforced: true}, source freshness` SLAs, and native `dbt` unit tests validate routing logic before deployment. | 
| **Observability & Catalog** | Elementary + Knowledge Catalog | **Elementary** monitors hourly volume/column anomalies; `persist_docs` syncs descriptions to **BigQuery & GCP Knowledge Catalog / OpenMetadata.** |
| **Cloud Security** | Keyless CI/CD & Least Privilege | **Workload Identity Federation (WIF) **authenticates GitHub Actions via short-lived OIDC tokens—zero long-lived JSON keys. | 


The binding ingestion quality policy is [`governance/policies/quality_and_sla_standards.yml`](./governance/policies/quality_and_sla_standards.yml). It enforces required contract fields, the configured quarantine threshold, contract-versioned run records, three-attempt exponential HTTP retries, stable source keys, and accepted/rejected row metrics. Source resources use append-only writes; dbt staging deduplicates retries using the keys. Traffic records are keyed per checkpoint and Airflow interval; Autobahn rows retain one logical record per event per daily snapshot.


## Star Schema & Governed Semantic Layer

Business metrics are centralized using **dbt MetricFlow** directly inside model YAML definitions (dbt/models/marts/), preventing metric drift across downstream BI tools.

![star schema](assets/schema.svg)


## Certified Business Metrics/KPIs (dbt Semantic Layer)

- **dynamic_reroute_trigger_rate:** Share of hourly corridor checks where severe congestion, highway closures, or high surge demand triggered a courier re-route.
- **mean_corridor_delay_mins:** Average travel-time penalty in minutes relative to free-flow baseline across Berlin checkpoints.
- **high_surge_delay_minutes:** Total delay minutes accumulated specifically during HIGH or CRITICAL delivery demand windows.
- **peak_order_surge_index:** Composite delivery demand pressure score combining booked visitor bed density with precipitation, cold-weather, and holiday multipliers.
- **avg_district_occupancy_rate & avg_district_nightly_eur:** Weighted short-term rental occupancy and nightly pricing benchmarks across Berlin districts.


## Metadata Architecture

The project has three complementary metadata layers:

|Layer|	What is documented	|Where|
|:---:|:---:|:---:|
| Source contracts | Incoming data structure and validity | `ingestion/validation/contracts.py` |
| Operational metadata | Runs, metrics, quarantine records | `ingestion/monitoring/` and the governance bucket |
| Analytical metadata | Business meaning of facts, dimensions, and marts | `dbt/models/` |

----

## Orchestration

The Airflow DAGs are in the repo and can be run locally with the Astro CLI.

Production runs on Cloud Run jobs plus a scheduler, because a managed Airflow service costs more than this workload justifies.