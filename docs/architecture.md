# Real-time fraud detection: architecture

M1 (20 Dec) covers Bronze and Silver.

```mermaid
flowchart TB
    SIM[Simulator] --> K[(Kafka: clicks)]

    subgraph BRONZE[Bronze - bronze.py]
        B[Read Kafka<br/>keep raw value] --> BD[(Delta Bronze<br/>by ingest date, 7 d)]
    end

    subgraph SILVER[Silver - silver.py]
        P[Parse and validate] --> DD[Watermark 5 min<br/>dedup on event_id] --> E[Enrich] --> SD[(Delta Silver<br/>by event date, 30 d)]
        P -- malformed --> DLQ[(DLQ, 7 d)]
    end

    subgraph GOLD[Gold - gold.py]
        W[1-min window, slide 10 s<br/>count and amount per user] --> F[Fraud score<br/>alert if count >= 3<br/>amount > 900 raises score]
        F --> FB[foreachBatch<br/>update mode]
    end

    K --> B
    BD --> P
    REF[cards / merchants] --> E
    SD --> W

    FB -- MERGE --> GD[(Delta Gold, 90 d)]
    FB -- upsert --> PG[(Postgres KPI, 30 d)]
    FB -- score, TTL 60 s --> R[(Redis)]
    FB -- if alert --> A[(Kafka: alerts, 7 d)]

    PG --> D[Dashboard<br/>refresh 10-30 s]
    A --> AC[Alert consumer] --> RISK[Risk team]
    R --> API[GET /risk/user_id]
    PG -. fallback .-> API
```

Each streaming job has its own checkpoint.
