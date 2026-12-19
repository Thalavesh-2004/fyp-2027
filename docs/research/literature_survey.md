# Literature Survey, Conceptual Foundation & Prior Art

This document consolidates the project's full research background, literature review, and technical comparisons for Apache Spark Structured Streaming and Byzantine Fault Tolerance (BFT).

---

## 1. Distributed Systems & Big Data Foundations (Conceptual Reference)

### 1.1 Faults, Failures, Fault Tolerance & Resilience
- **Fault:** Root cause (hardware crash, DRAM bit-flip, software bug, human misconfiguration, malicious intrusion).
- **Failure:** Observable disruption or incorrect system state caused by a fault.
- **Fault Tolerance:** System mechanism (redundancy, replication, checkpointing, verification) enabling continued operation despite faults (always a **cost vs. availability/integrity trade-off**).
- **Resilience:** Ability to detect, isolate, and recover back to a normal state after a failure occurs.

### 1.2 Fault Taxonomy
1. **Crash / Fail-Stop Faults:** Node stops responding (detected via heartbeats).
2. **Omission Faults:** Messages dropped or lost in transit.
3. **Timing Faults:** Node responds too slowly (straggler / SLA violation).
4. **Byzantine (Arbitrary) Faults:** Node stays alive and sends heartbeats, but returns **incorrect, inconsistent, forged, or maliciously crafted outputs**, drops records silently, or colludes — indistinguishable from healthy nodes via simple liveness checks.

### 1.3 Hadoop vs. Spark vs. Kafka vs. Flink
- **HDFS / Hadoop MapReduce:** Disk-backed replication (default RF=3), NameNode metadata + DataNode blocks, data-locality MapReduce tasks; slow due to disk I/O between stages.
- **Apache Kafka:** Partitioned, replicated append-only commit log for durable real-time event ingestion (`sensor-stream`). Provides crash resilience at the broker layer, not compute verification.
- **Apache Spark & RDDs:** In-memory DAG execution (`Transformations` + lazy `Actions`). Tracks deterministic **lineage graphs** so lost partitions can be recomputed from base storage instead of disk replication.
- **Apache Spark Structured Streaming:** Treats live streams as unbounded tables using Catalyst/Tungsten, micro-batching (or continuous mode), watermarking, and Write-Ahead Logs (WAL) + state checkpoints for **crash-only** exactly-once guarantees.
- **Apache Flink:** Continuous operator streaming with asynchronous barrier snapshots (also crash-fault focused).

### 1.4 Why Apache Spark Does NOT Natively Support BFT
- Spark's security docs explicitly assume clusters run inside **trusted private networks**. No SPIP (Spark Improvement Proposal) or JIRA ticket for native BFT exists.
- **Fundamental Lineage Assumption:** Lineage recomputation guarantees byte-identical recovery *only if workers are honest and deterministic*. A Byzantine worker returning wrong data, reading wall-clock time, using unseeded randomness, or tampering with memory breaks this contract silently.
- Integrating full BFT directly into Spark would:
  - Double/triple cluster resources ($2\times$–$3\times$).
  - Add $O(n^2)$ or multi-round consensus latency incompatible with sub-second micro-batches.
  - Add complex quorum/view-change protocols unwanted by 99% of single-org enterprise users.

| Factor | Crash Fault Tolerance (CFT) | Byzantine Fault Tolerance (BFT) |
| :--- | :--- | :--- |
| **Fault model** | Node/process dies | Node alive, returns arbitrary/wrong data |
| **Nodes for $f$ faults** | $2f + 1$ (or $f+1$ crash) | $3f + 1$ (without trusted coordinator) |
| **Message complexity** | $O(n)$ | $O(n^2)$ (PBFT) / $O(n)$ per round (HotStuff) |
| **Resource overhead** | Low (lineage/checkpoint) | $\sim 2\times$–$3\times$ (replication + voting) |
| **Typical domain** | Internal single-org clusters | Multi-tenant SaaS, untrusted clouds, consortiums, edge/IoT |

### 1.5 When BFT in Spark Actually Matters (Target Threat Scenarios)
1. **Multi-tenant SaaS analytics:** Customers/tenants share compute clusters; compromised containers can corrupt shared pipelines.
2. **Untrusted cloud / edge providers:** Malicious or compromised worker images / edge gateways (SCADA, IoT, smart grid, ICU telemetry).
3. **Cross-organization analytics & federated learning:** Semi-honest or adversarial participants.
4. **Silent hardware transients:** Google (2.5-year study) found >8% of DIMMs experience DRAM errors yearly even with ECC; Microsoft found frequent CPU/core chipset faults.

---

## 2. How BFT & Integrity Are Solved Across Literature

### 2.1 Consensus Protocols (State Machine Replication)
- **PBFT (Castro & Liskov, OSDI 1999):** 3-phase commit (`pre-prepare`, `prepare`, `commit`), $3f+1$ nodes, $O(n^2)$ communication; solves replica agreement/ordering, not efficient for high-throughput analytics.
- **Zyzzyva (Kotla et al., SOSP 2007):** Speculative execution to skip intermediate rounds in fault-free paths; still mandates $3f+1$ full replication.
- **HotStuff (Yin et al., PODC 2019) & FP-BFT (Liu et al., IET Blockchain 2023):** Linear-view-change / pipelined BFT consensus ($\sim 4\times$ PBFT, $\sim 3\times$ BFT-SMaRt, $\sim 10\%$ faster than HotStuff on synthetic blocks), still validated on blockchain blocks rather than Spark micro-batches.
- **Prosecutor (Zhang & Jacobsen, ACM Middleware 2021):** Behavior-aware penalization/reputation in BFT consensus — directly transferable to executor trust scoring.
- **Distler (ACM Computing Surveys 2021):** Comprehensive systems survey of BFT-SMR; confirms BFT-SMR has not been contextualized for streaming micro-batch engines.
- **Electronics Survey (MDPI 2023, `10.3390/electronics12183801`):** Compares PBFT, HotStuff, Tendermint, BEAT, SplitBFT.

### 2.2 BFT for Batch & Stream Data-Parallel Systems
| System / Paper | Year / Venue | Mechanism | Spark-Specific? | Key Result & Limitation for Us |
| :--- | :--- | :--- | :--- | :--- |
| **BFT MapReduce** (Costa et al.) | 2011 CloudCom / 2013 TDSC | Task replication + majority voting | No (Hadoop) | Tolerates arbitrary faults with $\sim 2\times$ resources for $f=1$; batch-only, high duplication cost. |
| **Secure BFT MapReduce** (Mani & Sudha) | — | Kerberos tokens + speculative/non-speculative replication | No (Hadoop) | Reduces $3\times$ to $\sim 2\times$ for $f=1$; batch MapReduce only. |
| **Geo-distributed BFT MapReduce** | 2017 | Run job across $2f+1$ clouds | No (MapReduce) | Tolerates $f$ cloud-level faults; high inter-cloud latency. |
| **V-MR** (Verified MapReduce) | 2020 | Output verification + malicious worker identification | No (MapReduce) | Identifies Byzantine workers; batch-oriented. |
| **BFT Event Stream Processing** (Bessani et al.) | 2014 DSN | Autonomic BFT SMR + total-order atomic broadcast | No | Protects event processing, but atomic broadcast causes severe queuing latency spikes. |
| **SmartStream** (Köstler et al.) | 2021 ACM SAC | Speculative execution + sharding on publish-subscribe brokers | No (Broker-level) | Avoids PBFT bottleneck at ingestion broker, leaves downstream compute executors unprotected. |
| **Guardian** (Purdue) | 2021–2022 | Generic Resource Management System offering CFT or BFT mode via replication + voting | **Yes** (Spark, Hadoop, Tez, Pig on EC2) | $\sim 68\%$ completion-time improvement under faults; $\sim 6\%$ overhead; assumes trusted ResourceManager; not open-sourced; batch-centric. |
| **OsirisBFT** (Jamshidi & Vora) | 2024 | Non-replication scalable BFT analytics (avoids $3f+1$ task duplication) | No / Batch analytics | Crucial closest conceptual relative for scalable analytics; streaming/micro-batch extension remains open. |
| **Warden** | IEEE (`10024967`) | Middle-man / distributed verifier architecture | Related | Highlights single-verifier bottleneck vs. distributed verification. |
| **BFT Semantic-Driven Consensus** | 2022 | BFT storage as Spark data source | **Yes** (Spark ext.) | 16 virtual nodes on GCP, 3 replicas/node; focuses on storage source rather than compute scheduling. |

### 2.3 Confidential Computing (Hardware Enclaves) for Spark
- **SafeSpark (2021):** Uses **Intel SGX** enclaves to protect Spark computation integrity against semi-honest cloud adversaries.
- **LAPUTA (NDSS 2025):** Uses **AMD SEV-SNP** hardware enclaves to isolate Spark pipelines from malicious cloud managers and co-tenants, bypassing BFT consensus overhead entirely.
- **Limitation / Our Differentiation:** Requires specialized enclave hardware (SEV-SNP/SGX) unavailable on commodity/legacy clusters; our project targets **software-only** environments.

### 2.4 Cryptographic Verification & Provenance for Spark
- **Untrusted Cloud Stream Processing (Dinh et al., IEEE TSC 2017):** Cryptographic proofs for stream queries; up to $10\times$ computational overhead.
- **PVDM (2025):** Keyed **HMAC-SHA256 multiset accumulators** for end-to-end data integrity on **Spark 4.0 + Iceberg**; blocks injected faults on commit path with $\sim 20\%$ overhead, scales to 100M rows.
- **SparkLedger (2023–2024):** Content hashing + blockchain anchoring for tamper-evident Spark provenance.
- **Q-BFT / BFT-DSN:** zk-SNARKs / homomorphic fingerprints + threshold signatures.
- **Insider Attack Detection (2016):** Code-similarity hash string matching on Spark ($3.28\%$ overhead analyzing 20% of code).
- **Spark `RowBasedChecksum`:** Spark's internal checksum verifies serialization/shuffle transport corruption, NOT malicious semantic computation inside an executor.

### 2.5 Stream Fault Tolerance & Benchmarking (Crash-Only Prior Art)
- **Wang et al. (Frontiers of CS, 2022):** Comprehensive SPE fault-tolerance survey — explicitly crash/omission only (zero Byzantine model).
- **Su & Zhou (ACM DEBS 2021):** Fast recovery of correlated crash failures (not colluding Byzantine).
- **Scabbard (VLDB 2021):** Single-node NVMe/persistent-memory checkpointing.
- **van Dongen & van den Poel (IEEE Access 2021):** Controlled crash fault-injection benchmarking across Spark, Flink, Kafka Streams.
- **FATM (Akber et al., 2021):** Failure-aware adaptive checkpoint vs. replication switching (crash rate only).
- **Jayasekara et al. (SPE 2022) & Sun et al. (CPE 2025):** Optimal / adaptive checkpoint intervals (assume instant fault detection, ignore Byzantine detection latency).
- **ShuffleBench Fault Recovery (Henning et al., ACM DEBS 2024):** Kubernetes crash-injection benchmark across Spark/Flink/Kafka Streams — methodological template for fault injection, lacks Byzantine/data-corruption faults.
- **PGVal (Tahir et al., VLDB 2024/2025):** Oracle-based end-to-end processing-guarantee validation for Kafka Streams, Storm, Flink — **omits Spark and omits Byzantine faults**.
- **Chrono (Sun et al., NUS 2024) & Misra/Kshemkalyani (IEEE TPDS 2024):** Verifiable logical clocks & Byzantine-tolerant causal ordering (messaging/ordering layer).
- **Interminable Flows (Abusalah et al., IEEE Access 2023) & Streamline (Ifath et al., IEEE TPDS Dec 2025):** Adaptive checkpointing and real-time big-data assessment (crash/performance focused).

### 2.6 Trust Management & Byzantine-Robust ML Aggregation
- **Trust & Reputation Systems:** EigenTrust (Kamvar 2003, static P2P), Dirichlet/Beta Reputation (Jøsang & Haller 2007), PeerTrust (Xiong 2004), PowerTrust (Zhou 2007), Kabis (Secco 2023, broker-level adaptive trust). **Gap:** None couple live executor verification outcomes into adaptive micro-batch scheduling.
- **Byzantine-Robust FL Aggregation:** Krum / Multi-Krum (Blanchard 2017), Coordinate-wise Median / Trimmed Mean (Yin 2018), Bulyan (Guerraoui 2018), Lu et al. (2020), plus 2023–2025 advances (**ByzantineSGD, FedRISE, FedSECA [CVPRW 2025], FedLAW, Fed-NGA, zkFL, ByzSecAgg**). **Gap:** Operate on continuous multi-dimensional ML gradient vectors, not relational SQL streaming aggregates (`SUM`, `AVG`, `COUNT`, `MIN`, `MAX`).

### 2.7 Alternate Spark-Native Concept Explored Earlier: BIL-Spark
- Earlier ideation explored **BIL-Spark** (*Witness-Based Semantic Validation before StateStore & Sink Commit* using `SparkSessionExtensions` / custom `StateStoreProvider` and selective replay).
- While our registered FYP title is **Trust-Aware Adaptive Scheduling with Lightweight Byzantine Detection**, **BIL-Spark's core insight — validating and blocking/correcting corrupted outputs *before* committing to the downstream Sink — should be integrated directly into our Phase-II Verification Engine.**
