# Spark performance agent

The Spark performance agent diagnoses why the Spark job is slow and recommends fixes. It reads the Spark job's history, detects problems such as data skew and disk spill, and produces a report with evidence and suggested configuration changes. The user reviews each suggestion and decides whether to apply it.

## Data flow
```mermaid
flowchart LR
    spark["Spark jobs"] -->|write event logs| storage[("Object storage<br/>S3 / GCS / local")]
    storage --> shs["Spark History Server"]
    shs -->|REST API| mcp["MCP server"]
    mcp -->|"tool results"| agent["Agent core<br/>detectors + reasoning"]
    agent <-->|"findings / explanation"| llm["LLM provider"]
    agent --> report["Report"]
```


## How it works

1. Spark jobs write event logs to storage (local disk, S3, GCS)
2. The Spark History Server reads those logs and exposes them through a REST API
3. The MCP server wraps that API as a set of tools, such as "list stages".
4. The agent, acting as an MCP client, calls those tools and runs deterministic detectors over the results.
   The LLM then explains the findings in plain language and ranks the fixes.
5. The agent writes a report. The user accepts or rejects each recommendation.


## Sequence of one analysis run

```mermaid
sequenceDiagram
    participant U as User / CI
    participant A as Agent (MCP client)
    participant M as MCP server
    participant H as History Server
    participant L as LLM
    U->>A: request analysis (application id)
    A->>M: call tool: get_stages
    M->>H: GET /applications/{id}/stages
    H-->>M: stage metrics (JSON)
    M-->>A: stage metrics
    A->>A: run detectors (skew, spill, ...)
    A->>L: findings + evidence: explain and rank fixes
    L-->>A: explanation and recommendations
    A-->>U: report
```

## Deployment
```mermaid
flowchart LR
    user["User or CI job"] -->|"request analysis"| agent
    subgraph k8s["Kubernetes cluster"]
        agent["Pod: agent<br/>(MCP client)"] -->|"calls tools"| mcp["Pod: MCP server"]
        mcp -->|"REST"| shs["Pod: History Server"]
    end
    shs -->|"reads logs"| storage[("Object storage<br/>S3 / GCS")]
    agent -->|"prompts"| llm["External LLM API"]
```

## Limitations and future work
- v1 analyses completed applications. Logs of running jobs are accepted, but the report marks results as partial.
- Live monitoring of running jobs is planned after v1.0.
