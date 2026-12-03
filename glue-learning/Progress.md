# Learning Progress

| Date | Module | Topic | Status |
|---|---|---|---|
| 2026-11-28 | 01 | Docker environment and GlueContext initialization | Completed |

## Current Focus
Interactive AWS Glue learning.

## Pending
- [ ] Configure Cursor and Jupyter with Glue Docker
- [ ] DynamicFrames
- [ ] Data Catalog
- [ ] Sales ETL project
| 2026-11-28 | 01 | Cursor + Docker Jupyter integration and GlueContext initialization | Completed |
| 2026-11-28 | 01 | Cursor + JupyterLab + Glue Docker integration | Completed |
| 2026-11-28 | 02 | DynamicFrames notebook created | In Progress |
| 2026-11-28 | 01 | GlueContext, SparkSession, Job initialization and Job lifecycle | Completed |
| 2026-11-28 | 02 | DynamicFrame fundamentals, creation, conversion and schema inspection (2.1–2.4) | Completed |
| 2026-11-28 | 02 | Choice Types (2.5): concept covered; practical demonstration pending | In Progress |

## Current Focus
Module 02 – DynamicFrames

- [x] 2.1 DynamicFrame fundamentals
- [x] 2.2 Creating DynamicFrames
- [x] 2.3 DataFrame conversion
- [x] 2.4 Schema inspection
- [ ] 2.5 Choice Types – practical demonstration pending
- [ ] 2.6 ResolveChoice

## Learning Notes
- GlueContext provides Glue-specific functionality on top of Spark.
- SparkSession provides Spark DataFrame and SQL operations.
- Glue Job lifecycle: job.init() → ETL execution → job.commit().
- Unhandled exceptions prevent execution from reaching job.commit().
- DynamicFrames support Choice Types for fields containing multiple data types.
- Spark schema inference normalised the mixed amount values to String in our initial experiment.
- Created sales.json for the Choice Type exercise, but successful Glue-native schema inference is still pending.

