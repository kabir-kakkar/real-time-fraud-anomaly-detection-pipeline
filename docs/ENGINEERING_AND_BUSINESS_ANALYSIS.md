# Real-time Fraud / Anomaly Detection Pipeline — Engineering & Business Analysis

---

# Phase 1: Engineering Analysis

## 1. System Architecture

**Architectural pattern:** Event-driven pipeline (Kafka as backbone) with separate producer, stream processor (Spark), and drift monitor. No formal service mesh or API gateway; components are standalone processes.

**Layer separation quality: 4/10**
- **Data:** `data/creditcard.csv` and `model.joblib` at repo root; no versioning, no schema registry.
- **Ingest:** Producer (`src/producer.py`) reads CSV and publishes to Kafka — clear.
- **Process:** Spark job (`src/spark_stream.py`) reads Kafka, scores, writes Kafka — single monolithic script (schema, UDF, write, metrics in one file).
- **Monitor:** Drift monitor (`src/drift_monitor.py`) consumes scored topic and exposes PSI — separate process, good.
- **Infra:** Docker Compose for Kafka, ZK, Prometheus, Grafana — no separation of “dev” vs “prod” config; Prometheus config baked into image (`monitoring/Dockerfile.prometheus`) due to path-with-colon workaround.
- **Gaps:** No explicit “contract” layer (schemas duplicated: `VALUE_SCHEMA` in Spark, JSON shape in producer/common, drift expects `amount`). No API layer for control (e.g. trigger retrain, change threshold).

**Coupling and cohesion: 5/10**
- **Producer ↔ common:** Uses `CSV_COLUMNS`, `row_to_event`, `to_json_bytes` — cohesive.
- **Spark:** Duplicates `FEATURE_COLS` (same list as `train_model.py` and `common.py`), redefines event schema in `VALUE_SCHEMA`; tightly coupled to Kafka topic names and JSON shape. No shared schema package.
- **Drift monitor:** Expects `scored_transactions` JSON with `amount`; no validation that Spark output matches. Reads `data/creditcard.csv` again for baseline — same file as training, no abstraction.
- **Train:** Writes `model.joblib` with `model` and `feature_cols`; Spark and train both assume same feature order. Change in `train_model.py` (e.g. drop a feature) can silently break Spark.

**Single points of failure:**
- **Kafka (single broker):** `docker-compose.yml` runs one Kafka broker; no replication for the service itself. Broker down → entire pipeline stops.
- **Spark driver:** One `spark-submit` process; no HA, no restart policy in `run_all.sh`. Driver crash → no scoring until manual restart.
- **Zookeeper:** Single node; Kafka depends on it. ZK down → Kafka down.
- **Model file:** Single `model.joblib` on disk; no versioning, no A/B. Corrupt or wrong file → wrong scores until someone retrains.
- **Checkpoint:** Single `checkpoints/fraud_stream`; if lost or incompatible (e.g. after plan change), stream must be reset (offsets/duplicates risk).

---

## 2. Codebase Structure

**Folder/module responsibility: 5/10**
- `src/` — all Python: `common.py`, `producer.py`, `train_model.py`, `spark_stream.py`, `drift_monitor.py`. No subpackages (e.g. `src/schema`, `src/models`). “Common” is a mix of event build, serialization, and constants.
- `scripts/` — shell: `create_topics.sh`, `run_all.sh`, `stop_all.sh`. Clear.
- `monitoring/` — Prometheus config + Dockerfile to bake it. No alerting rules, no Grafana dashboards as code.
- `data/` — single CSV; no pipeline for generating or validating data.
- **Missing:** `tests/`, `config/` (all config is CLI or hardcoded), `docs/` (only README).

**Entry points and execution flow:**
- **Training:** `python src/train_model.py` (or via `run_all.sh` if `model.joblib` missing). Single path; no config file.
- **Pipeline:** `run_all.sh` → compose up → create_topics → (train if needed) → producer bg → drift_monitor bg → spark-submit fg. Order is fixed; no dependency health checks (e.g. “is Kafka ready?”).
- **Spark:** `spark-submit ... src/spark_stream.py`. Entry is `main()`; no library mode (everything in `main()` including UDF definition).
- **Producer/drift:** `python src/producer.py`, `python src/drift_monitor.py`; both infinite loops, no graceful shutdown beyond KeyboardInterrupt.

**Hidden complexity:**
- **Spark:** Stream–stream join was removed (two event-time columns); window features `txn_count_5m`, `avg_amount_5m` are now always `null`. Comment in code explains it, but README/docs do not state that window aggregation is disabled.
- **Checkpoint:** Changing query plan (e.g. adding a source) breaks recovery; requires deleting checkpoint. Not documented in runbooks.
- **Ports:** 8000 (Spark), 8001 (producer), 8002 (drift) hardcoded in code and in `monitoring/prometheus.yml`; no single config.
- **Imports:** `spark_stream.py` does `import joblib` and `import numpy` inside `main()` to avoid Spark driver issues; fragile if someone moves them.

**Technical debt hotspots:**
- **`src/spark_stream.py`** (163 lines): Schema, UDF, Kafka read/write, metrics, checkpoint path, all in one place. Adding a new feature (e.g. another metric) touches the same file. Pandas UDF + broadcast model is correct but not isolated (e.g. no `scoring.py`).
- **`src/common.py`:** `FEATURE_COLS` and `CSV_COLUMNS`; `train_model.py` and `spark_stream.py` redefine `FEATURE_COLS`. One change in feature set requires editing 2–3 files.
- **No config layer:** Bootstrap servers, topic names, thresholds, ports spread across CLI defaults and scripts. Changing env (e.g. staging Kafka) requires editing multiple call sites.
- **`run_all.sh`:** Kills producer/drift only if `spark-submit` is missing; if Spark fails later, producer and drift keep running. No PID file; `stop_all.sh` uses `pkill -f` (can kill wrong processes if multiple runs).

---

## 3. Scalability

**What breaks first at 10x (e.g. 15k events/s):**
- **Producer:** Single process, single thread; `time.sleep(interval)` caps throughput. At 10x target EPS, one producer can’t keep up without multiple processes (and then partition key strategy matters).
- **Kafka:** Single broker, 3 partitions for `transactions` in create_topics (README says 8; script creates 8). At 10x, one broker may become CPU/network bound; no replication.
- **Spark:** Single driver, local/standalone; `foreachBatch` runs on driver. Kafka batch size and trigger interval not tuned; driver can become bottleneck. Pandas UDF is per-batch on executor but driver still coordinates.
- **Drift monitor:** Single consumer, single deque (20k events). At 10x, 20k events fill in ~2s; PSI every 10s is fine, but single consumer can lag if scoring is fast.

**At 100x:**
- Kafka single broker and single ZK: not viable; need cluster.
- Spark: must move to cluster mode (YARN/K8s); checkpoint and driver HA become critical.
- Producer: need many instances and careful partitioning (e.g. by `user_id`) for ordering if required.
- Drift: single consumer will fall far behind; need consumer group scaling and/or sampling.

**Horizontal vs vertical:**
- **Kafka:** Horizontal requires multi-broker and more ZK; current Compose is single-node only.
- **Spark:** Can scale executors vertically (more cores/memory) or horizontally (more executors); code doesn’t assume cluster, but Structured Streaming can use it. No K8s/Helm or YARN configs.
- **Producer/drift:** Stateless; can run multiple processes. Producer would need partition key strategy; drift would need either more consumers (same group = share partitions) or different groups (duplicate work).

**Concurrency and async:**
- **Producer:** Synchronous loop: build event → produce → poll(0) → sleep. No async I/O; `producer.produce()` is non-blocking but the loop is single-threaded.
- **Drift:** Single-threaded poll loop; no async. Prometheus server runs in a separate thread (prometheus_client).
- **Spark:** Micro-batch; concurrency is within Spark (tasks on executors). No async in Python driver code.

---

## 4. Performance

**Bottlenecks in request lifecycle (per event):**
1. **Producer:** CSV row → `row_to_event()` (pandas Series → dict) → `to_json_bytes()` → `produce()`. Per-event overhead is small; main cost is sleep for rate limit and Kafka batching (linger.ms 10, batch.size 32768 — reasonable).
2. **Kafka:** Single broker; network and disk I/O. No tuning (e.g. segment size, compression) beyond client snappy.
3. **Spark:** Read batch → parse JSON → (no window agg) → Pandas UDF (sklearn `decision_function` per batch). UDF is the main CPU cost; broadcast model is good. Then `write.format("kafka")` per batch — each batch is a Kafka produce round-trip from driver/executor.
4. **Drift:** Poll → parse JSON → append to deque; every 10s, numpy histogram + PSI. Negligible.

**Inefficient algorithms / I/O:**
- **Producer:** Loads full CSV into memory (`pd.read_csv` then `list(df.itertuples())`). At 284k rows that’s fine; at 10M rows would be heavy. No streaming read from file.
- **Train:** Loads full CSV, filters Class=0, fits. Same: fine for 284k, not for huge data. No incremental or chunked training.
- **Drift baseline:** Loads CSV again, samples 200k, computes quantiles. Repeated at every process start; could cache edges in a file.
- **Spark:** `startingOffsets: latest` — no backfill; good for live. But each batch does `batch_df.agg(...).collect()` for metrics then `out.write.format("kafka").save()` — two passes over the batch; could be one.

**Memory risk:**
- **Producer:** Full dataset in memory (rows list + columns). Grows with CSV size.
- **Drift:** `deque(maxlen=20000)` — bounded; safe.
- **Spark:** Driver holds broadcast model (small). Executor: each Pandas UDF batch materializes rows in Python; batch size is whatever Spark’s trigger gives. Large batches → high executor memory. No explicit batch size limit in code.
- **Train:** Full DataFrame in memory; no chunking.

---

## 5. Security

**Attack surfaces:**
- **Kafka:** No auth (PLAINTEXT). Any process on the host (or network if port exposed) can read/write. `docker-compose` exposes 9092 to host.
- **Prometheus:** 9090 exposed; no auth. Anyone can scrape metrics (and see event rates, PSI).
- **Grafana:** Default admin/admin; no change in Compose. No TLS.
- **Producer/drift/Spark:** No auth to Kafka; no TLS. No API surface (no HTTP API for control).
- **Model file:** Loaded from path; no integrity check (checksum/signature). Malicious or swapped file → compromised scoring.

**Data validation:**
- **Producer:** Builds event from CSV row; no validation (e.g. amount >= 0, feature bounds). Bad CSV → bad events.
- **Spark:** `from_json(..., VALUE_SCHEMA)` — Spark will drop malformed rows or fail depending on config; no explicit validation. No check that `features` contains all V1–V28.
- **Drift:** `data.get("amount")` then `float(amount)`; no check for None or type. Invalid JSON or missing field → exception or skip (currently broad except).
- **Train:** No validation that CSV has required columns or Class in {0,1}; fails at fit or index.

**Auth:**
- No authentication anywhere: Kafka, Prometheus, Grafana, or application code.
- No RBAC, no API keys, no mTLS.

**Production hardening gaps:**
- No secrets management (passwords, API keys); none used yet.
- No network isolation (e.g. Kafka only on internal network).
- No TLS for Kafka, Prometheus, or Grafana.
- Grafana/Prometheus not configured for production (default passwords, no backup).
- No rate limiting on any component.
- Model artifact not signed or versioned.

---

## 6. Reliability

**Error handling:**
- **Producer:** `try/except KeyboardInterrupt` then `flush()`. No handling for Kafka errors (e.g. broker down); `produce()` can queue and eventually fail. No retries, no dead-letter.
- **Spark:** `write_batch` has no try/except; if `batch_df.write.format("kafka").save()` fails, the whole query fails. No retry in foreachBatch. `joblib.load(model_path)` can throw if file missing; no check before starting stream.
- **Drift:** `msg.error()` skips message (no log); JSON/decode errors silently skip. Consumer never commits on error path; could redeliver. No retry on Kafka connection loss.
- **Train:** No try/except; missing file or bad CSV → traceback. No validation of output (e.g. that model.joblib was written).

**Observability:**
- **Logging:** No structured logging. Print in train; Spark uses Spark’s logger; producer/drift have no log messages. No log levels, no correlation IDs.
- **Metrics:** Prometheus counters/gauges: `events_sent_total`, `producer_send_rate_eps`, `events_scored_total`, `anomalies_flagged_total`, `psi_amount`. Good for rate and volume. No latency histograms (e.g. produce latency, score latency), no batch size distribution, no Kafka consumer lag metric in app.
- **Tracing:** None. Can’t follow a single transaction across producer → Kafka → Spark → Kafka → drift.
- **Alerting:** Prometheus scrapes; no alert rules in repo. No PagerDuty/Opsgenie/Slack.

**Failure cascade:**
- Kafka down → producer blocks on produce (buffer fills) or fails; Spark stops consuming; drift stops. All depend on Kafka.
- Spark down → producer and drift keep running; `scored_transactions` gets no new data; drift’s window becomes stale (still updates from old data if any in buffer). No alert that scoring stopped.
- Drift down → only PSI missing; pipeline otherwise runs. Low impact.
- Zookeeper down → Kafka down → full pipeline down.

---

## 7. Maintainability

**Test coverage: 0/10**
- No `tests/` directory. No pytest, unittest, or any test file in the project (only in venv/site-packages). No CI, no test run in README or scripts.
- Refactors (e.g. changing `FEATURE_COLS`, schema, or PSI formula) are untested; high regression risk.

**Refactor complexity: High**
- **Schema change:** Touch common (if shared), producer (event build), Spark (VALUE_SCHEMA, out_cols, feature_arr), drift (if it consumes new fields). No single schema definition.
- **Scoring change:** Spark and train_model both depend on feature order and model artifact; no interface (e.g. “model must have predict/decision_function and accept N features”).
- **Config change:** Ports, topics, bootstrap servers in 4+ places (producer, drift, Spark, run_all.sh, prometheus.yml).

**Onboarding difficulty: 6/10**
- README has Quickstart and run_all.sh; a new dev can run the pipeline. But: no architecture diagram, no “how it fits together,” no runbook (what to do when Spark fails, when to clear checkpoint). Spark requires local install and correct Kafka package version (Scala/Spark); README mentions it but failures are cryptic (e.g. NoSuchMethodError). No CONTRIBUTING, no code layout doc. Python style is consistent but no type hints in drift/producer/train; only partial in common.

---

## 8. Architectural Risk Score

**Score: 4/10 — Moderate risk, not production-ready as-is.**

**Why:**
- **Strengths:** Clear event flow (Kafka-centric), Prometheus metrics, drift monitor idea, run_all/stop_all for local use. Spark Structured Streaming and broadcast model are appropriate choices.
- **Critical gaps:** No tests; no auth or encryption; single points of failure (Kafka, Spark driver, checkpoint); schema and config duplicated; error handling and logging weak; no alerting. At 10x scale, single producer and single broker will not hold. Technical debt (removed window agg, checkpoint fragility, pkill-based stop) will bite on first “production-like” deployment.
- **Verdict:** Good as a demo or portfolio pipeline; not acceptable for real money or regulated workloads without substantial hardening (tests, HA, security, config management, observability).

---

# Phase 2: Business Analysis

## 1. Problem Clarity

**What problem does this solve?**  
Real-time scoring of transactions for fraud/anomaly detection: ingest events, score with an Isolation Forest model, flag anomalies by threshold, and monitor distribution drift (PSI on amount). It’s a “pipeline” not a product: it doesn’t decide what is fraud; it runs a model and exposes scores and drift.

**Is the pain strong enough to pay for?**  
Fraud and anomaly detection are real, high-value problems (chargebacks, compliance, risk). The pain is strong. This repo, however, is a reference implementation: no UI, no case management, no integration with payment gateways or core banking. Buyers pay for end-to-end solutions (rules + ML + workflow + reporting), not for a Kafka–Spark pipeline they must integrate and harden. So the *problem* is worth paying for; *this artifact* is not yet a product that commands a standalone price.

---

## 2. Target Customer

**Who benefits?**  
Technically: any org that has a stream of transactions (or similar events) and wants to score them in near–real time and monitor drift. That could be fintech, banks, e‑commerce, insurance.

**Individual / SMB / Enterprise?**  
- **Individual:** No; no self-serve product.
- **SMB:** Only if they have data and DevOps to run Kafka + Spark and maintain the pipeline; most SMBs would use a SaaS fraud solution instead.
- **Enterprise:** Possible as an internal or vendor-supplied component. They already have Kafka/Spark and ML teams; they might adopt this as a starting template and customize. So the realistic beneficiary is **enterprise (internal or vendor)** with existing data-infra and ML capability, not a generic SMB.

---

## 3. Market Category

**What market?**  
Fraud detection / transaction monitoring and (broader) real-time ML inference / feature pipelines. Adjacent to: anti–money laundering (AML), Know Your Customer (KYC), and risk platforms.

**Crowded or emerging?**  
Crowded for fraud *solutions* (Feedzai, Forter, Stripe Radar, etc.). Less crowded for *open, modular, run-it-yourself* pipelines that plug into existing Kafka/Spark. So: crowded at the “product” layer; niche at the “pipeline/reference architecture” layer. Emerging in the sense that real-time ML ops (model serving, drift, A/B) are still maturing; this repo touches that but doesn’t own the full MLOps story.

---

## 4. Competitive Differentiation

**What’s unique?**  
- Combines Kafka + Spark Structured Streaming + sklearn (broadcast) + drift (PSI) in one repo with a single run script. Good for learning or as a template.
- Drift on the *output* topic (scored_transactions) with a simple metric (PSI on amount) is a clear, explainable idea.

**Defensible?**  
No. The stack is commodity (Kafka, Spark, sklearn, Prometheus). The design is standard. No proprietary data, no patented method, no network effects. A competitor could replicate this in a short time. Defensibility would require: unique data, superior model or features, or deep integration with a specific ecosystem (e.g. a bank’s core), which this repo does not provide.

---

## 5. Monetization Model

**Best fit:**  
- **Not a direct SaaS product** in current form (no multi-tenant service, no signup, no billing).
- **Licensing / professional services:** Sell the pipeline as a “starter” or “reference architecture” and charge for integration, customization, and support (consulting model).
- **Usage-based / platform:** If this were productized as a managed service (you run Kafka/Spark for the client and charge per event or per hour), usage-based pricing could work; that would require a full rebuild (multi-tenant, auth, limits, billing).
- **Enterprise license:** Possible for vendors who bundle it as part of a larger fraud/risk platform and charge per seat or per transaction.

So: **best monetization in current state is “license + services”;** true SaaS or usage-based would require turning it into a product with GTM and ops.

---

## 6. Scalability of Revenue

**Linear or exponential?**  
Linear. Each new customer implies more integration work, more support, and possibly more infra (if you host). There’s no viral loop, no self-serve product that scales without proportional cost. Revenue scales with sales and delivery capacity.

**Marginal cost per user:**  
If delivered as consulting/template: low marginal cost (same code, different client). If delivered as managed service: marginal cost grows with events and retention (Kafka, Spark, storage, support).

---

## 7. Expansion Opportunities

**Add-ons:**  
- More models (e.g. supervised fraud model, graph-based), multiple thresholds, A/B tests.
- Richer drift (more metrics, more features, alerts).
- Case management / UI for reviewing flagged transactions.
- Integrations: payment gateways, core banking, data warehouses.

**Upsell:**  
From “pipeline only” to “pipeline + model training service,” “pipeline + dashboards,” “pipeline + 24/7 support.” From self-managed to managed service.

**Platform potential:**  
Could position as a “real-time ML pipeline platform” (ingest → feature compute → score → drift → action). That would require: more connectors, model registry, orchestration, and a control plane. Significant build; platform plays are competitive and execution-heavy.

---

## 8. Risk Factors

**Market risk:**  
Demand for fraud/AML is stable, but buyers often prefer full solutions from established vendors. A “pipeline template” competes with “we do everything” vendors and with in-house builds. Market could consolidate toward fewer, larger platforms.

**Adoption friction:**  
High. Users need: Kafka, Spark (correct version), Python, data in the right shape, and willingness to operate the stack. No cloud one-click deploy; no managed offering. Friction limits who can adopt without help.

**Regulatory exposure:**  
If used in regulated industries (e.g. banking, payments), the pipeline may sit in scope for audits (model governance, data lineage, access control). Current repo has no audit trail, no access control, no model versioning or approval workflow — regulatory risk is high if sold as-is into regulated customers.

---

## 9. Investor Attractiveness

**Would a seed investor fund this?**  
As a *standalone company* built only on this repo: **unlikely**. Reasons:
- It’s a pipeline/template, not a product with clear GTM and repeatable revenue.
- No moat (commodity stack, replicable design).
- No evidence of traction (users, revenue, pilots).
- Market is crowded with well-funded fraud/risk vendors.

**When it might get funded:**  
- If the team has deep domain (e.g. ex–fraud ops at a bank) and a plan to turn this into a product (e.g. managed service + vertical focus).
- If it’s part of a broader data/ML platform and this is one use case.
- If there’s a committed pilot or LOI from a notable enterprise and the ask is small (e.g. pre-seed to close the pilot and get to revenue).

**Summary:** The repo is a strong *technical* demo and a weak *business* standalone without a clear product, differentiation, and path to revenue.

---

## Business Viability Score: 4/10

**Rationale:**  
The problem (fraud/anomaly detection) is real and valuable. The implementation is a reasonable technical prototype. But as a business: no productized offering, no defensibility, no tests or production readiness, high adoption friction, and linear revenue potential. It fits as a consulting asset or an internal template; it does not yet qualify as a fundable, scalable product. Score reflects “interesting prototype, not yet a business.”

---

*Document references: `src/common.py`, `src/producer.py`, `src/train_model.py`, `src/spark_stream.py`, `src/drift_monitor.py`, `scripts/run_all.sh`, `scripts/stop_all.sh`, `docker-compose.yml`, `monitoring/prometheus.yml`, `README.md`, `requirements.txt`.*
