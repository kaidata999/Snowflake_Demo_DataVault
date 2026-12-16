# Data Vault 2.0 on Snowflake: Demo
 
A hands-on implementation of a **Data Vault 2.0** architecture on **Snowflake**, using the TPC-H sample data (`CUSTOMER` and `ORDERS`). It shows how source data flows from files in a stage, through **Snowpipe** and **Streams**, into a **Raw Data Vault** made of **Hubs, Links and Satellites**, with change detection through **hash keys** and **hash diffs**, orchestrated by **Tasks**.
 
---
 
## Why Data Vault?
 
Data Vault is a modelling method built for **auditable, scalable and change-friendly** enterprise data warehouses:
 
| Concept | Role |
|---|---|
| **Hub** | One row per unique **business key** (for example a customer number) |
| **Link** | A **relationship** between business keys (for example customer ↔ order) |
| **Satellite** | **Descriptive attributes** and their **full history**, stored as insert-only rows |
 
Business keys, relationships and context are kept apart, so new sources and attribute changes can be added **without restructuring** existing tables. Every row carries its **load timestamp (`ldts`)** and **record source (`rscr`)**, so the full lineage can be audited.
 
---
 
## Architecture
 
```mermaid
flowchart LR
    SRC[(SNOWFLAKE_SAMPLE_DATA<br/>TPCH_SF10)] -->|COPY INTO stage| STG1[@customer_data<br/>JSON]
    SRC -->|COPY INTO stage| STG2[@orders_data<br/>CSV]
    STG1 -->|Snowpipe| T1[stg_customer]
    STG2 -->|Snowpipe| T2[stg_orders]
    T1 --> S1[[stg_customer_stream]]
    T2 --> S2[[stg_orders_stream]]
    S1 -->|Task: INSERT ALL| H1[hub_customer]
    S1 -->|Task: INSERT ALL| SA1[sat_customer]
    S2 -.-> H2[hub_order]
    S2 -.-> SA2[sat_order]
    S2 -.-> L1[link_customer_order]
```
 
### Layered schemas
 
| Schema | Layer | Contents |
|---|---|---|
| `l00_stg` | **Staging** | Stages, staging tables, Snowpipes, Streams |
| `l10_rdv` | **Raw Data Vault** | Hubs, Links, Satellites (source-aligned, no business rules) |
| `l20_bdv` | **Business Data Vault** | Reserved for business rules and derived structures |
| `l30_id` | **Information Delivery** | Reserved for consumer-facing views and marts |
 
---
 
## Data Model
 
```mermaid
erDiagram
    hub_customer ||--o{ sat_customer : describes
    hub_order    ||--o{ sat_order    : describes
    hub_customer ||--o{ link_customer_order : ""
    hub_order    ||--o{ link_customer_order : ""
 
    hub_customer {
        binary sha1_hub_customer PK
        number c_custkey
        timestamp ldts
        string rscr
    }
    hub_order {
        binary sha1_hub_order PK
        number o_orderkey
        timestamp ldts
        string rscr
    }
    sat_customer {
        binary sha1_hub_customer PK
        timestamp ldts PK
        string c_name
        string c_address
        string c_phone
        number c_acctbal
        string c_mktsegment
        binary hash_diff
        string rscr
    }
    sat_order {
        binary sha1_hub_order PK
        timestamp ldts PK
        string o_orderstatus
        number o_totalprice
        date o_orderdate
        binary hash_diff
        string rscr
    }
    link_customer_order {
        binary sha1_lnk_customer_order PK
        binary sha1_hub_customer FK
        binary sha1_hub_order FK
        timestamp ldts
        string rscr
    }
```
 
**Design conventions**
- **Hash keys** (`SHA1`, stored as `BINARY`) are used instead of sequences. They can be computed in parallel and give the same result on every load.
- **`hash_diff`** is a hash of all descriptive attributes, so a single comparison tells whether a record changed.
- **Insert-only satellites**: history is kept by adding new rows, never by updating existing ones.
- **Audit columns** on every table: `ldts` (load timestamp) and `rscr` (record source, for example `'Customers System'`).
 
---
 
## Pipeline Walkthrough
 
### 1. Ingestion into staging (`l00_stg`)
- Sample data is exported into two **internal stages**: customers as **JSON** (`OBJECT_CONSTRUCT(*)`) and orders as **CSV**. This simulates two different source systems.
- **Snowpipes** load the staged files into the staging tables and add load metadata:
  ```sql
  SELECT $1, ..., metadata$filename, metadata$file_row_number,
         CURRENT_TIMESTAMP(), 'Orders System'
  FROM @orders_data
  ```
- **Streams** on the staging tables capture new rows for incremental processing.
 
### 2. Raw Vault loading (`l10_rdv`)
A **Task** runs on a schedule, **only when the stream has data**, and uses a multi-table `INSERT ALL` to load the hub and its satellite in one statement:
 
```sql
CREATE OR REPLACE TASK customer_stream_task
  WAREHOUSE = compute_wh
  SCHEDULE  = '1 hour'
WHEN SYSTEM$STREAM_HAS_DATA('datavault_demo.l00_stg.stg_customer_stream')
AS
INSERT ALL
  -- Hub: insert the business key only if it's new
  WHEN (SELECT COUNT(1) FROM hub_customer tgt
        WHERE tgt.sha1_hub_customer = src_sha1_hub_customer) = 0
  THEN INTO hub_customer (...)
  -- Satellite: insert only when the attributes changed (hash_diff)
  WHEN (SELECT COUNT(1) FROM sat_customer tgt
        WHERE tgt.sha1_hub_customer = src_sha1_hub_customer
          AND tgt.hash_diff = src_customer_hash_diff) = 0
  THEN INTO sat_customer (...)
...
```
 
---
 
## Snowflake Features Used
| Feature | Purpose |
|---|---|
| Internal **Stages** + file formats (JSON, CSV) | Landing zone for source files |
| **Snowpipe** | File ingestion into staging, with `metadata$` lineage columns |
| **Streams** | Change data capture on the staging tables |
| **Tasks** (`SYSTEM$STREAM_HAS_DATA`) | Scheduled, event-aware orchestration |
| Multi-table **`INSERT ALL`** | Loading the hub and satellite in one statement |
| `BINARY` **hash keys** | Data Vault 2.0 surrogate keys |
| PK/FK constraints | Documenting the model (informational only in Snowflake, not enforced) |
 
---
 
## How to Run
1. Run `01_common.sql` in a Snowflake worksheet with the `SYSADMIN` role and the `COMPUTE_WH` warehouse.
2. The script creates the `datavault_demo` database and its schemas, stages, staging tables, pipes, streams, vault tables and the customer task.
3. Refresh the pipes to ingest the staged files:
   ```sql
   ALTER PIPE stg_customer_pp REFRESH;
   ALTER PIPE stg_orders_pp REFRESH;
   ```
4. Resume the task to start loading:
   ```sql
   ALTER TASK customer_stream_task RESUME;
   ```
 
> Uses `SNOWFLAKE_SAMPLE_DATA.TPCH_SF10`, which is available in every Snowflake account.
 
---
 
## Future Enhancements
- **Hash-key derivation step**: a staging view that computes `SHA1_BINARY(UPPER(TRIM(business_key)))` and the `hash_diff` over the descriptive attributes, which feeds the `src_*` columns.
- **Order and link loading**: tasks for `hub_order`, `sat_order` and `link_customer_order`, chained as a **task graph** after the customer load.
- **Satellite delta logic**: compare each incoming record with the **latest** satellite row for that key, so a value that changes back to an earlier state is still captured.
- **Batch de-duplication**: remove duplicate business keys within a single stream batch (`QUALIFY ROW_NUMBER()`) before loading the hubs.
- **Business Vault (`l20_bdv`)**: point-in-time (PIT) and bridge tables for efficient history queries.
- **Information Delivery (`l30_id`)**: dimension and fact views (for example the current customer view) built from hubs and the latest satellites, ready for BI tools.
 
---
 
## Tech Stack
**Snowflake** (Stages, Snowpipe, Streams, Tasks) · **SQL** · **Data Vault 2.0** · TPC-H sample data
 
