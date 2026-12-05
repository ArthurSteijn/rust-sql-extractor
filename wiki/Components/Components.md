# Components

---

**Last Updated**: 2026-02-16  
**Component Type**: Documentation Index  
**Scope**: Individual component documentation  
**Tags**: #components #modules #rust  
**Agent Keywords**: components, modules, metadata extractor, extraction advisor, catalog, data extractor

---

[[_TOC_]]

## Quick Reference (Agent Navigation)

| Aspect | Value |
|--------|-------|
| **Primary Function** | Index of all system components |
| **Entry Points** | See individual component pages |
| **Key Components** | MetadataExtractor, ExtractionAdvisor, Catalog, DataExtractor, Connectors, Writers, Schedule |

## Component Catalog

| Component | Path | Purpose | Documentation |
|-----------|------|---------|---------------|
| **MetadataExtractor** | [src/metadata_extractor.rs](src/metadata_extractor.rs) | Extract database schema, PKs, FKs, indexes, CDC/CT status | [Metadata-Extractor](/Components/Metadata-Extractor) |
| **ExtractionAdvisor** | [src/extraction_advisor.rs](src/extraction_advisor.rs) | Recommend optimal extraction strategy per table | [Extraction-Advisor](/Components/Extraction-Advisor) |
| **Catalog** | [src/catalog.rs](src/catalog.rs) | Persistent metadata and extraction configuration | [Catalog](/Components/Catalog) |
| **DataExtractor** | [src/data_extractor.rs](src/data_extractor.rs) | Orchestrate data extraction using recommended strategies | [Data-Extractor](/Components/Data-Extractor) |
| **Connectors** | [src/connectors/](src/connectors/) | Database connectivity abstraction (Trait + MSSQL impl) | [Connectors](/Components/Connectors) |
| **Writers** | [src/writers/](src/writers/) | Output format abstraction (Delta, CSV, JSONL) | [Writers](/Components/Writers) |
| **Schedule** | [src/schedule.rs](src/schedule.rs) | Cron-based recurring extraction jobs | [Schedule](/Components/Schedule) |
| **Types** | [src/types.rs](src/types.rs) | Core data structures (TableSchema, ExtractedBatch, etc.) | [Types](/Components/Types) |

## Component Dependencies

:::mermaid
graph TD
    A[Types] -->|Used by| B[Connectors]
    A -->|Used by| C[Writers]
    B -->|Used by| D[MetadataExtractor]
    B -->|Used by| E[ExtractionAdvisor]
    B -->|Used by| F[DataExtractor]
    D -->|Used by| E
    E -->|Used by| G[Catalog]
    G -->|Used by| F
    F -->|Used by| C
    G -->|Used by| H[Schedule]
    H -->|Triggers| F
:::

## Component Responsibilities

### Infrastructure Layer
- **Connectors**: Abstract database connectivity across different SQL engines
- **Writers**: Abstract output formats (Delta Lake, CSV, JSONL)

### Domain Layer
- **Types**: Core data structures (TableSchema, ExtractedBatch, ExtractionMetadata)

### Application Layer
- **MetadataExtractor**: Query database metadata (tables, columns, PK, FK, indexes, CDC)
- **ExtractionAdvisor**: Analyze metadata and recommend extraction strategies
- **Catalog**: Store metadata + advice + user configuration + extraction state
- **Schedule**: Manage cron-based recurring extraction jobs

### Orchestration Layer
- **DataExtractor**: Execute extractions using strategy pattern (CDC/CT/Watermark/Full)

## Quick Navigation

### By Functionality

| Need | Component | Method |
|------|-----------|--------|
| **Discover tables** | MetadataExtractor | `extract_table_metadata()` |
| **Get columns** | MetadataExtractor | `get_columns()` |
| **Check CDC status** | ExtractionAdvisor | `check_cdc()` |
| **Recommend strategy** | ExtractionAdvisor | `advise_table()` |
| **Load catalog** | Catalog | `Catalog::load()` |
| **Save catalog** | Catalog | `save()` |
| **Refresh catalog** | Catalog | `refresh()` |
| **Extract table** | DataExtractor | `extract_table()` |
| **Extract CDC** | DataExtractor | `extract_cdc()` |
| **Extract CT** | DataExtractor | `extract_change_tracking()` |
| **Extract watermark** | DataExtractor | `extract_watermark()` |
| **Extract full** | DataExtractor | `extract_full()` |
| **Create schedule** | ScheduleStore | `create()` |
| **Update schedule** | ScheduleStore | `update()` |

### By Use Case

| Use Case | Start With | Then Use |
|----------|------------|----------|
| **Initial metadata scan** | MetadataExtractor â†’ ExtractionAdvisor â†’ Catalog | `catalog.refresh(&connector)` |
| **Configure extraction** | Catalog | Edit `entries.json` or use Web UI |
| **Run extraction** | DataExtractor | `extractor.extract_from_catalog(entry, &options)` |
| **Schedule recurring jobs** | ScheduleStore | `store.create(schedule)` then run `scheduler` |
| **Add database support** | Implement Connector trait | [/Architecture/Connector-Pattern](/Architecture/Connector-Pattern) |
| **Add output format** | Implement Writer trait | [/Architecture/Writer-Pattern](/Architecture/Writer-Pattern) |

## Related Documentation

- [/Architecture/Architecture](/Architecture/Architecture) - Overall system architecture
- [/Architecture/Connector-Pattern](/Architecture/Connector-Pattern) - Database abstraction
- [/Architecture/Writer-Pattern](/Architecture/Writer-Pattern) - Output abstraction
- [/Architecture/Data-Flow](/Architecture/Data-Flow) - Data flow patterns
