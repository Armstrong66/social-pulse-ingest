# Social Pulse Ingest (V2) — Pipeline Architecture

```mermaid
flowchart TB
    subgraph S0["🌱 STAGE 0: SEED DISCOVERY & REGISTRY BOOTSTRAP"]
        direction LR
        V1["📄 V1 Outputs & YAML<br/>configs/seed_sources.yaml"] --> SEEDS[("🗄️ seed_entities<br/>SQLite WAL · in:/company:<br/>weekly ↔ quarterly")]
        XRAY["🔍 SerpAPI X-Ray<br/>site:linkedin.com/in & /company<br/>(10x yield/call)"] --> SEEDS
        SNOW["❄️ $0 Snowball Engine<br/>Reposted & Mentioned Authors<br/>(min_refs ≥ 2)"] -.-> SEEDS
    end

    subgraph S1["⚡ STAGE 1: MULTI-BRANCH ROUTER & HARVEST (configs/providers.yaml)"]
        direction LR
        ROUTER["🧭 ProviderRouter<br/>• Pre-Flight Cap Check<br/>• 5-Error & --max-credits Breakers<br/>• Rich Progress + Elapsed Timer"]
        subgraph BA["♻️ Branch A: Sustainable (Monthly)"]
            BD["🌐 Bright Data Posts API<br/>(/in/ batches · 4,900 cap)"]
            AP["🐝 Apify Profile Actor<br/>(harvestapi · /in/ & /company/)"]
        end
        subgraph BB["💥 Branch B: Burst (One-Time)"]
            DM["🧲 Datamagnet API<br/>(/company/posts · 20 posts/credit)"]
            RA["⚡ RapidAPI<br/>(Configurable / Toggleable)"]
        end
        GUARD["🛡️ Ingestion Guardrails<br/>• Poison-Pill Item Isolation<br/>• Pinned-Post / 3-ID Stop<br/>• Snowflake UTC (id >> 22)<br/>• latest_run.log + Raw JSON"]
        ROUTER --> BA --> GUARD
        ROUTER -.->|Failover / Burst| BB --> GUARD
    end

    subgraph S2["🥉 LAYER 2: BRONZE ARCHIVE (outputs/bronze/v2_state.sqlite · WAL)"]
        direction LR
        RAW[("📦 raw_posts<br/>Monotonic UPSERT (MAX metrics)<br/>platform · author_headline · vendor")]
        LEDGER[("📊 vendor_usage & fetch_runs<br/>Caps · Credits · Duration Audits")]
        FILES["🗂️ Immutable Raw Payloads<br/>outputs/bronze/raw_responses/<br/>outputs/logs/latest_run.log"]
    end

    subgraph S3["🥈 LAYER 3: SILVER HYGIENE & 18-COLUMN HANDOFF (outputs/silver/)"]
        direction LR
        HYG["🧹 Hygiene & Scoring<br/>• NFKC Unicode Folding<br/>• Pure-Repost Dedupe<br/>• VP/SVP & ICP Tier Tagging<br/>• Engagement & Velocity"] --> SILVER["✅ Frozen 18-Column Silver<br/>stage2_enrich_and_rank.csv/.json/.parquet<br/>(Atomic + .pending.csv Fallback)"]
        SILVER --> JUNK["🗑️ Sidecar & Attribution<br/>junk_posts.csv<br/>provider_attribution_report.json"]
    end

    subgraph S4["🥇 LAYER 4: GOLD DOWNSTREAM CONSUMERS"]
        direction LR
        TAX["🏷️ Stage 3: BERTopic + LLM Taxonomy<br/>Appends topic_id, topic, subtopic_id, subtopic<br/>(Pass-Through: Zero Joins Needed)"] --> TREND["📈 Stage 4: Trend Analysis & GNN<br/>Monthly Velocity, Executive Share & Citations"]
    end

    SEEDS --> ROUTER
    GUARD --> RAW
    RAW -.->|"$0 Snowball Loop"| SNOW
    RAW --> HYG
    SILVER --> TAX

    classDef bronze fill:#fef9c3,stroke:#ca8a04,color:#713f12,stroke-width:2px;
    classDef silver fill:#e2e8f0,stroke:#475569,color:#0f172a,stroke-width:2px;
    classDef gold fill:#f3e8ff,stroke:#7e22ce,color:#581c87,stroke-width:2px;
    classDef router fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a,stroke-width:2px;
    class RAW,LEDGER,FILES bronze;
    class HYG,SILVER silver;
    class TAX,TREND gold;
    class ROUTER,BD,AP router;
```
