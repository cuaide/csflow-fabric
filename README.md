# CS Flow AI - Fabric Data Pipeline

**English** | [한국어](README.ko.md)

A pipeline that takes customer inquiry (VOC) data exported from the service, organizes it in Microsoft Fabric in Bronze → Silver → Gold order,
and then re-checks the Gold results with SQL.

![Fabric pipeline run result](Images/pipeline.png)

## Pipeline

In the verified run, the five stages ran in sequence and all succeeded.

| Step | Activity | What it does |
|---|---|---|
| 1 | Copy data | Copies the service export files into the Lakehouse |
| 2 | bronze_to_silver | Checks the raw data (Bronze) and builds cleaned (Silver) tables |
| 3 | silver_to_gold | Computes product risk and daily VOC aggregates (Gold) from Silver |
| 4 | gold_to_publish | Hands the Gold results over to the publish step |
| 5 | Gold_SQL_Check | Re-checks the Gold tables with 17 SQL rules |

## Rules per layer

**Bronze (raw storage)**
Received files are loaded as-is, without changes. Each row gets `_batch_id`, `_manifest_sha256`, and `_source_file`, recording which file of which export it came from.

**Silver (quality checks)**
The rows below are excluded from analysis and kept separately, with a reason, in the `silver_live_quarantine` table.

- Rows that point to an order or product that does not exist
- Rows whose label source/version differs from the allowed values
- Rows whose primary issue type (primary_issue) is outside the 6 defined types
  (`DELIVERY_DELAY`, `RETURN_PROCESS`, `REFUND_DELAY`, `DAMAGED`, `PAYMENT_ERROR`, `ACCOUNT_ERROR`)

**Gold (analysis results)**
Builds per-product risk score, grade, and rank, daily VOC counts, and a TOP N table. For products that are `ELIGIBLE`, the risk score ranges from 0 to 100: 60 or above is HIGH, 40 to below 60 is WATCH, and below 40 is NORMAL. Products not scored because of too few samples stay in a non-`ELIGIBLE` state, with score and rank left empty.

## Scoring conditions

Each product is checked in the order below, and the first matching state becomes that product's state. (S: number of sales, C: number of VOCs, K: number of distinct customers within the aggregation window W)

| State | Condition | Handling |
|---|---|---|
| `DATA_MISSING` | No sales data, or collection for the full period cannot be confirmed | Score/rank NULL, marked as needing collection. Distinguishes 0 sales (collection complete) from not collected |
| `QUALITY_BLOCKED` | Any of: unconfirmed labels, order/product link errors, missing episode status, SQL mismatch | Score/rank withheld; reason and excluded count disclosed. Completeness check of the sales/VOC input period is mandatory |
| `LOW_SAMPLE` | Any of S<30, C<5, K<3 | Score/rank NULL, put on a watch list. Products with 0 VOCs are shown as "no complaints" but excluded from ranking |
| `ELIGIBLE` | None of the above (S≥30, C≥5, K≥3) | Score computed. 60 or above HIGH, 40 to below 60 WATCH, below 40 NORMAL (initial thresholds) |

TOP N is the top min(10, number of eligible products) among ELIGIBLE products per scope. If there are fewer than 10, it is not filled with ineligible products, and if more than 10 products are HIGH, the total number of HIGH products is shown separately.

## Tracing the source of every run

Starting from a single Gold row, you can trace back to the original export.

```
Gold row          _run_id, _silver_run_id, _batch_id, _manifest_sha256, _data_origin
   ↓ _silver_run_id
Silver run        silver_sfx_live_runs (_run_id, _batch_id, _manifest_sha256)
   ↓ _batch_id (analysis input batch)
Analysis input    bronze_sfx_live_manifests.manifest_json
                  → export_batch_id, export_manifest_sha256, sidecar_sha256
   ↓ export_batch_id
Original export   bronze_v6l_* (_batch_id, _manifest_sha256, _source_file)
```

As a shortcut, a single row of the `gold_sfx_live_sql_check` table holds both `gold_run_id` and `export_batch_id`.

The pipeline is designed so that the same input and the same code give the same result, and results from Fabric and from a local run were compared to confirm they match.

## Gold SQL checks (S00–S16)

The Gold SQL check consists of the following 17 rules.

| ID | What it checks |
|---|---|
| S00 | All 5 Gold tables match values recomputed by an independent calculator |
| S01 | No duplicate keys (scope, product) in the risk table |
| S02 | Non-ELIGIBLE rows have no score, rank, or grade |
| S03 | ELIGIBLE rows have a score between 0 and 100 and have a rank and grade |
| S04 | Grade matches the score thresholds (60 or above HIGH, 40 or above WATCH) |
| S05 | No duplicate ranks within the same scope |
| S06 | Ranks run from 1 with no gaps |
| S07 | Sort order is respected (score descending, ties broken by C descending) |
| S08 | Metric relations hold (N≤S, U≤C, M≤C) |
| S09 | Score = sum of the 5 component contributions (difference ≤ 0.000001) |
| S10 | TOP N table matches ranks 1–10 of the risk table |
| S11 | No duplicate keys (scope, product, date, primary issue) in the daily table |
| S12 | No negative daily counts, and unresolved never exceeds total |
| S13 | No scope/product that exists only in the daily table |
| S14 | Sum of daily counts per scope/product equals C in the risk table |
| S15 | The run log (runs) has exactly one completed row for this run |
| S16 | No customer or ticket identifier columns in the Gold tables |

Each check query looks for rows that break the rule, so a result of 0 rows means pass. For example, the duplicate-key check looks like this:

```sql
SELECT _run_id, scope_key, product_ref, COUNT(*) AS n
FROM dbo.gold_sfx_live_product_risk
GROUP BY _run_id, scope_key, product_ref
HAVING COUNT(*) > 1;
```

We also confirmed that the checks actually catch violations. Feeding the S04 condition a query in which the rank-1 product was deliberately changed to HIGH returns 1 violating row, a product with a score of 38.5.

## Run results

Operational identifiers and exact timestamps from the run below are not disclosed.

| Item | Value |
|---|---|
| Provenance check | VERIFIED |
| Reference time T | Not disclosed |
| Analysis time | Not disclosed |
| Export batch | Not disclosed |
| Gold run | Not disclosed |
| SQL checks | S00–S16 all PASS, fail_count 0 |

## V10 synthetic data scale validation (`v10/`)

Fabric notebooks that run the same computation code as the production pipeline on larger synthetic data (300-product and 1,000-product batches). They are stored in the Fabric Git integration format (`*.Notebook/notebook-content.py`).

| Notebook | What it does |
|---|---|
| `03_v10_files_to_bronze` | Validates the synthetic batch files and loads them into Bronze Delta tables |
| `04_v10_bronze_to_silver` | Bronze → Silver cleaning and standardization, episode and metric computation (checks the `rules.json` sha256 against the manifest) |
| `05_v10_silver_to_gold` | Silver → Gold risk score, rank, TOP 10, and daily aggregates |
| `06_v10_gold_to_a_publish` | Publishes the 1,000-product Gold results to the backend's V10-only server |
| `07_v10_perf_timing` | Measures Silver-to-Gold processing time for 1,000 products (results below) |

Tenant, workspace, and lakehouse IDs, the Key Vault address, and the server address are replaced with placeholders such as `<TENANT_ID>`. No credentials are in the code; they are read from Key Vault at run time.

## Processing time (V10 synthetic data, 2026-11-22)

Measured separately, on different data from the run above.

- Scope: from cleaning (Silver) through Gold
- Data: 1,000 synthetic products, 272,823 rows
- Environment: Fabric capacity (SKU not disclosed), parallelism 8
- Result: 3 runs after warm-up at 175.3 / 166.2 / 169.2 s, **median 169.2 s** (the first run, 175.2 s, was excluded from the verdict)
- Criteria: median ≤ 600 s and each run ≤ 1,200 s → PASS (18.4 min for all 4 runs)
