# Architecture

---

**Last Updated**: 2026-02-09  
**Component Type**: Architecture Overview  
**Scope**: System design, patterns, and data flow  
**Tags**: #architecture #design-patterns #data-flow #rust  
**Agent Keywords**: system architecture, design patterns, trait abstraction, async streaming, data flow, component relationships

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Architecture Style** | Layered with trait-based abstraction |
| **Concurrency Model** | Async/await with tokio runtime |
| **Key Patterns** | Strategy (Connector/Writer traits), Builder, Repository (Catalog) |
| **Data Flow** | Streaming batches from source â†’ trait abstraction â†’ pluggable writers |
| **Extensibility Points** | Connector trait (add databases), Writer trait (add formats) |
| **State Management** | JSON files (catalog, runs, schedules) + Delta transaction logs |

## Overview

rust-sql-extractor follows a **layered architecture** with **trait-based abstraction** for extensibility. The system separates concerns into distinct phases: metadata discovery, extraction planning, configuration management, and data extraction.

**Core Design Principles**:
- **Separation of Concerns**: Each module has a single responsibility
- **Trait Abstraction**: Database connectors and output writers are pluggable via traits
- **Async Streaming**: Data flows through async streams to minimize memory footprint
- **Type Safety**: Strong typing with Rust's type system prevents runtime errors
- **Feature Flags**: Optional components (MSSQL, Delta, UI) are gated to reduce dependencies

## System Architecture

:::mermaid
graph TD
    A[Source Database] -->|TDS Protocol| B[TiberiusConnector]
    B -.implements.-> C[Connector Trait]
    C -->|discover_schema| D[MetadataExtractor]
    C -->|extract_table_batches| E[DataExtractor]
    
    D -->|Table Metadata| F[ExtractionAdvisor]
    F -->|Strategy Recommendations| G[Catalog]
    
    G -->|Enabled Entries| E
    E -->|ExtractedBatch Stream| H[Writer Trait]
    H -.implemented by.-> I[DeltaWriter]
    H -.implemented by.-> J[CsvWriter]
    H -.implemented by.-> K[JsonLinesWriter]
    
    I -->|Parquet + Transaction Log| L[Delta Lake Storage]
    J -->|CSV Files| M[File System]
    K -->|JSONL Files| M
    
    N[Web UI / CLI] -->|Manage| G
    O[Scheduler] -->|Trigger| E
:::

## Layer Catalog

| Layer | Components | Responsibilities | Dependencies |
|-------|------------|------------------|--------------|
| **Presentation** | CLI, Web UI | User interface, command handling | All layers |
| **Orchestration** | DataExtractor, Scheduler | Coordinate extraction workflow | Application, Infrastructure |
| **Application** | ExtractionAdvisor, Catalog | Business logic, configuration | Domain, Infrastructure |
| **Domain** | Types, ExtractionStrategy | Core data structures and enums | None |
| **Infrastructure** | Connectors, Writers, MetadataExtractor | External integrations (DB, storage) | Domain |

## Component Relationships

### Upstream Dependencies (Components That Feed Into)

| Component | Upstream Dependencies |
|-----------|----------------------|
| **MetadataExtractor** | Connector trait (TiberiusConnector) |
| **ExtractionAdvisor** | Connector trait, MetadataExtractor |
| **Catalog** | ExtractionAdvisor (for advice), Connector (for refresh) |
| **DataExtractor** | Connector trait, Catalog (for entries) |
| **Writers** | DataExtractor (receives ExtractedBatch stream) |
| **Scheduler** | Catalog (for table selection), DataExtractor (for execution) |
| **CLI/Web UI** | All components |

### Downstream Dependents (Components That Depend On This)

| Component | Downstream Dependents |
|-----------|----------------------|
| **Connector trait** | MetadataExtractor, ExtractionAdvisor, DataExtractor |
| **Writer trait** | DataExtractor |
| **Types** | All components (core data structures) |
| **MetadataExtractor** | ExtractionAdvisor (uses metadata for recommendations) |
| **ExtractionAdvisor** | Catalog (stores advice) |
| **Catalog** | DataExtractor, CLI, Web UI, Scheduler |
| **DataExtractor** | CLI, Web UI, Scheduler |

### Shared Resources

| Resource | Access Pattern | Components |
|----------|---------------|------------|
| **MSSQL Database** | Read-only via TiberiusConnector | MetadataExtractor, DataExtractor |
| **Catalog Directory** | Read/write JSON files | Catalog, CLI, Web UI, Scheduler |
| **Output Directory** | Write Delta/CSV/JSONL files | Writers |
| **Web UI Server State** | In-memory Arc<RwLock<>> | Web UI handlers |

## Data Flow Diagrams

### Metadata Extraction Flow

:::mermaid
sequenceDiagram
    participant A as CLI/UI
    participant B as Catalog
    participant C as ExtractionAdvisor
    participant D as MetadataExtractor
    participant E as Connector
    participant F as MSSQL
    
    A->>B: refresh()
    B->>C: advise_all_tables()
    C->>D: get_columns()
    D->>E: query_batches()
    E->>F: Execute SQL
    F-->>E: Result Set
    E-->>D: ExtractedBatch stream
    D-->>C: Column metadata
    C->>C: check_cdc/ct/watermark()
    C-->>B: Vec<TableExtractionAdvice>
    B->>B: Create/update CatalogEntry
    B->>A: Save to entries.json
