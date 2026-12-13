# `flow_recipe.py` — Flow-Pattern Flags & Review Slice

`flow_recipe/flow_recipe.py` is a standalone PySpark code recipe (compatible with Dataiku or plain `spark-submit`, Spark 3.3+, pure JVM / zero UDFs).

## Quick Start

Edit only the `CONFIG` block at the top of `flow_recipe/flow_recipe.py`:

- `SOURCE`: `<database>.<table>` input transaction table.
- `COLS`: the four required source column mappings — `orig`, `benef`, `value`, `ts`.
  - **Single common currency required:** `COLS["value"]` must already be converted to one common currency (e.g., USD or EUR equivalent). The recipe sums amounts directly and does not group by currency.
- Output table names, hub thresholds (`HUB_PCT`, `HUB_CAP`), and time-window parameters.

## Output Tables

The recipe writes five tables:

| Table | Description |
|---|---|
| `aml_edges` | Directed aggregated edges between accounts (after dropping NULL, zero, or negative amounts and NULL timestamps; dropped counts are logged as `flow_recipe edge_build_dropped ...`). |
| `aml_account_flags` | Per-account hub indicators and pattern participation counts. |
| `aml_matches` | Detected flow-pattern matches (`cycle2`, `cycle3`, `scatter_gather`), each with a unique `match_id`. |
| `aml_match_members` | Account memberships and roles per `match_id`. |
| `aml_slice_tx` | Review slice of original transactions for top matches per pattern (original column names preserved, including spaced column names, plus `match_id`). |

## Detectors & Guards

- **Detectors:** `cycle2` (time-ordered two-way pairs), `cycle3` (time-ordered three-account loops), and `scatter_gather` (3+ middle accounts with no direct source-to-destination edge).
- **Direction-independent `cycle2` and `cycle3`:** Pairs and loops are detected regardless of which account ID sorts first, while reporting each directed pattern once with a unique `match_id`.
- **Hub exclusion scope:** The hub cutoff uses an approximate quantile relative error of `0.0001` capped at `HUB_CAP` (default `500` counterparties). Accounts flagged as hubs are excluded from `cycle2`, `cycle3`, and `scatter_gather`.
- **Scatter-gather middle ordering & cap:** A middle account is counted only when its outbound transfer is not before its inbound transfer (`>=`), keeping at most `MID_CAP` (default `50`) middle accounts per match while `mules` records the full count.
- **Date-only timestamp guard (`CYCLE_ALLOW_SAME_TS`, default `False`):** `cycle2` and `cycle3` default to strict `<` between hops (whereas `scatter_gather` uses `>=`). If all non-null input timestamps are `00:00:00` and `CYCLE_ALLOW_SAME_TS` is `False`, the recipe logs `flow_recipe warn_date_only_timestamps ...`; set `CYCLE_ALLOW_SAME_TS = True` on date-only inputs to allow same-day `cycle2` and `cycle3` matches (`<=`).

## Review Workflow

Query `aml_slice_tx` with SQL or pandas to inspect the underlying transactions for a `match_id`. For graph visualization tools (e.g., Gephi), filter `aml_slice_tx` to a single `match_id` and map the original transaction columns as needed.

## Claim Bounds

Detected flow patterns are structural leads for analyst review, not findings or labels of illicit activity.
