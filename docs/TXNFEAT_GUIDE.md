# txnfeat: transaction feature table, step by step

## What this is

A PySpark recipe that turns the monthly transaction extract into **one wide table**: one row per
party (internal customer, or external account) per snapshot month, with about 200 columns. The columns
are measurements (volumes, speed, cash, geography, counterparties, network position) and flags. Every flag is a lead, not a
finding: it marks behaviour worth a look and says why ("evidence"). It is built for an investigation
platform. Nothing is learned from SAR history, because the aim is risk nobody has labelled yet.

**What comes out:** Hive tables, all named `<database>.txnfeat_*`. Those are the result. The job also
writes log lines that all start with `TXNFEAT|`, so you can grep them out of a busy job log, and keeps
the same events in the table `txnfeat_run_log`.

**Files** (copy these to the cluster):

| File | What to do with it |
|---|---|
| `txnfeat.py` | The library. Put it in the Dataiku project library (`Libraries > python/txnfeat.py`), or next to the recipe. Do not edit it for normal use. |
| `legal_forms.json` | Offline-compiled multilingual legal-form dictionary (ISO 20275 GLEIF ELF + OpenSanctions `rigour`). Place next to `txnfeat.py` when `er.enabled = True` or two-factor external FI tagging is used. |
| `recipe_txnfeat.py` | The recipe. Paste it into a PySpark code recipe (or notebook) and edit the `CONFIG` block only. |

## Step by step

1. **Copy the three files** (`txnfeat.py`, `legal_forms.json`, and `recipe_txnfeat.py`) as shown above. The recipe writes Hive tables directly, like your other recipes
   that bypass Dataiku dataset registration. If Dataiku insists on an output, give it a dummy one.
2. **Fill `CONFIG`** in the recipe:
   - `input`: the source table (or parquet path), plus `month_filter`, a SQL condition that selects one
     month's partition, e.g. `"part_month = '{yyyymm}'"`.
   - `columns`: for each standard name, your column name or a SQL expression. Your column names
     appear here and nowhere else.
   - `output.database`, `output.table_prefix`, and `output.checkpoint_dir` (an HDFS folder you own).
   - `months.start` / `months.end`: the history to load.
3. **First run: one month, ingest only, 1% of parties.** Set `months.start = months.end = <one month>`,
   `run.stages = ["ingest"]`, `sample = {"mode": "account_hash", "per_mille": 10}` (what a sample run can
   and cannot tell you: "Sample mode" below). Then check:
   - in the log, `TXNFEAT|INFO|...|event=input_checks`: rows read, negatives, duplicates, rows dated
     outside the partition;
   - `event=directory_checks`: `key_collisions` and `party_key_collisions` must be 0;
   - the tables `txnfeat_txn`, `txnfeat_directory`, `txnfeat_legs` exist.
4. **Same month, `run.stages = ["base"]`.** Check that `txnfeat_am`, `_ad`, `_pm`, `_pd`, `_attr`, `_corridor` exist.
5. **One year, still 1%, all stages.** Set the 12-month range and the full stage list. Read the
   `stage_end` lines (`secs=`) for timings, and the `join_budget` lines for how large the network steps got.
6. **Look at the results** (queries at the end of the appendix): `txnfeat_features` (the wide table),
   `txnfeat_flags_long` (one row per raised flag, with evidence), `txnfeat_flag_prevalence` (how many
   parties each flag hits), `txnfeat_motifs` (each detected pattern with its members),
   `txnfeat_dictionary` (what every column means).
7. **Tune the flags.** Flags are SQL conditions in the config (`score.flags`). Change thresholds, then
   rerun only `["score", "publish"]`. That takes minutes, and nothing upstream is recomputed.
8. **Full year, no sample.** Set `sample.mode = "none"` and rerun every stage over every month. Sampled
   and unsampled months must not be mixed, because each run overwrites only its own month partitions.
9. **Monthly increments.** Set `run.only_months = ["<new month>"]` with stages `["ingest", "base"]`, then
   `as_of = ["<new month>"]` with stages `["snapshot", "graph", "score", "publish"]`.
10. **Five years.** Run ingest and base in 12-month batches with `only_months`. Each month is independent.
    Then compute the snapshots you need (`as_of` list), e.g. quarterly for old years, monthly for recent ones.

## Optional column groups (FlowScope, peer groups, OddBall)

Three label-free methods can be switched on. Each adds columns that a person reads; none raises a flag on its own.

| Switch | Columns | Table | What a person sees |
|---|---|---|---|
| `features.flowscope` | `fs_*` | `graph` | Whole flows: a few source accounts paying several pass-through accounts that pay a few destinations, with what each pass-through kept. Members of one flow share `fs_block`. |
| `features.peer_group` | `pg_*` | `snapshot` | The party against the 20 parties that behaved most like it over six months, month by month, and whether those peers moved too ("pays out 6 times what its peers do, while the peers stayed put"). |
| `features.oddball` | `ob_*` | `graph` | The shape of the party's neighbourhood against the bank-wide pattern: many counterparties that never deal with each other (star-like), a closed circle (clique-like), or far more value than its links predict. |

**Switching them on for a cluster run.** All three are off by default. Turning one on changes the columns of
`snapshot` or `graph` and therefore of `features`, and an existing table refuses a changed schema (the same rule
as for `shell_like`). So:

1. **Use a new table prefix**, e.g. `output.table_prefix = "txnfeat_v2_"`, rather than dropping the old tables.
   Only the stages from `snapshot` onwards need to rerun: copy nothing, but run `ingest` and `base` once under the
   new prefix too (they are unchanged, so a 1% sample is quick).
2. **1% sample first** (`sample = {"mode": "account_hash", "per_mille": 10}`), one as-of month, all stages, with
   the three switches on: `"features": {"flowscope": True, "peer_group": True, "oddball": True}`.
3. **Read the log lines** (`grep TXNFEAT|`):
   - `flowscope_candidate` (candidate middles and edges, the cap), `flowscope_prepeel` (rounds above the cap),
     `flowscope_block` (one line per flow: sources, middles, destinations, value), `flowscope_driver` (seconds on
     the driver); `flowscope_skipped` (ERROR) means the candidate stayed above the cap.
   - `peer_group_pairs`: parties, blocks, buckets, largest bucket and `pairs_compared` (this is the cost driver).
   - `oddball_fit` (the two fitted laws and their exponents) and `join_budget step=oddball_wedges` (the
     counterparty-link join, budgeted like the motif joins).
4. **Then the full population**, same prefix, `sample.mode = "none"`. Peer groups need
   `pg_baseline_months + pg_monitor_months` (6 + 3) loaded months up to and including the as-of month; with less, the log
   says `peer_group_short_history`. Baseline means (`pg_peer_lift_*`), peer distance (`pg_peer_dist`) and
   `pg_track_months` use loaded baseline months only (unloaded zero-months are never counted as "tracked"), and
   fewer than `pg_min_active_months` loaded baseline months yield null `pg_*` columns.

**Settings that matter on the cluster.**
- FlowScope's exact step runs **on the driver**: Spark collects the candidate subgraph (at most
  `fs_max_edges` = 1,000,000 edges: about 25 s and 0.8 GB of Python memory on the driver, measured locally) and
  peels it in plain Python. Give
  the driver about 4 GB. Candidate middles are hub-free accounts whose in- and outflow over `graph.window_months`
  are both at least `fs_min_mid_usd` (10,000) and balanced to `fs_min_passthru` (0.5). If the bank's candidate is
  larger than the cap, Spark first trims it (logged); raise `fs_min_mid_usd` before raising the cap.
- `fs_refine` (default on) adds a local search after the paper's greedy; it recovered camouflaged middle
  accounts the greedy dropped. `fs_refine = False` gives the paper's greedy alone.
- Peer groups search peers only inside blocks (internal/external x 10 activity bands) and inside hash buckets of
  about `pg_bucket_target` (24) parties, so the pairs compared grow linearly with the number of parties
  .More `pg_hash_bands` (default 8) find closer peers at a proportional cost.
- **Peer groups and silent peers.** When fewer than `pg_silent_share` (0.1, so zero or
  one of 20) of a party's peers had any value in a monitored month and side, the peers' spread there is only the
  floor, and an unguarded deviation would be the party's log value divided by 0.1. Such months no longer produce a
  deviation: `pg_t_v_out_1m`, `pg_t_v_in_1m` and `pg_max_abs_t_monitor` are null or leave them out, and the
  party is reported by `pg_peers_silent_flag`, `pg_peers_silent_cells` and `pg_peers_silent_value_max` (the
  largest value it had in such a month). Read the two apart: "differs from active peers" is
  `pg_max_abs_t_monitor`, "active while its peers were silent" is the flag. The unguarded value is kept as
  `pg_max_abs_t_incl_silent` for comparison only; `pg_silent_share = 0` makes the new columns reproduce it.
  A drifting party is still measured against the floor when its peers are all active and alike.
- OddBall counts counterparties and their value on the full graph, hubs included, so the largest stars are
  scored; links among counterparties use the hub-free graph and are budgeted by `graph.max_predicted_rows`.

Wording: these columns describe behaviour ("behaves like a pass-through in a flow"), not what an entity is.
## Sample mode (`sample.mode = "account_hash"`): what you can read from a 1% run

A 1% run keeps every transaction that touches a sampled party. A sampled party's own activity is therefore
complete, but a party outside the sample is seen only through its transactions with sampled parties. Use a
sample run for **timings, join sizes and the per-party columns** (flows, amounts, cash, geography,
counterparties, time, `net_deg*`, `net_is_hub` of the sampled party). Peer groups (`pg_*`) and shell-like
cohorts (`sl_*`) are built from sampled parties only (log `event=sample_network_groups`): a party's peers are
other sampled parties, and the cohort counts (`sl_cohort_funder_n_12m`, `sl_cohort_bene_n_12m`,
`sl_first_funder_fanout_12m`) count sampled parties, so they are roughly `per_mille / 1000` of the full-run
value. This avoids building cohorts over truncated parties outside the sample that would otherwise appear artificially new or quiet.

**Not valid in sample mode** (the run log repeats this as `event=sample_outputs_not_valid` at the base, graph and
score stages; take these from a full run). They need bank-wide totals, edges between parties outside the sample, or
those parties' true degree (a 1% sample shrinks bank-wide corridor counts ~100×, and a large counterparty outside the
sample looks small, so it can escape the hub cut):

- base / snapshot corridor rarity: the `corridor` table, `geo_rare_share_in_12m`, `geo_rare_share_out_12m`,
  `geo_rarity_mean_in_12m`, `geo_rarity_mean_out_12m` (bank-wide corridor counts see only sampled parties, so
  `rare_corridor_max_txns` over-fires ~100× in a 1% sample).
- graph table: `net_comp_id`, `net_comp_size`, `net_comm_id`, `net_comm_size`, `net_bridge_n_comms`,
  `net_bridge_share` (components and communities); `net_fan_in_max_w`, `net_fan_out_max_w`, `net_gs_max_w`
  (fans); `net_sg_src_n`, `net_sg_dst_n`, `net_sg_mid_n`, `net_pt_mid_n`, `net_pt_mid_v`, `net_cyc3_n`,
  `net_chain_max_hops`, `net_chain_n` (motifs: cycles, triangles, scatter-gather, chains); `net_sim_*`
  (similarity); `ob_*` (OddBall); `fs_*` (FlowScope); and the `motifs` and `similar_pairs` tables.
- scores table: `exp_n_flagged_cp_12m`, `exp_v_flagged_12m`, `exp_share_flagged_12m`, `exp_comp_flag_density`,
  `exp_comm_flag_density` (exposure: counterparties outside the sample carry no flags), and the flags built on
  them or on the base/graph columns above: `flag_flagged_neighbourhood`, `flag_scatter_gather`, `flag_cycle3`,
  `flag_layering_chain`, `flag_gather_scatter`, `flag_behavioural_twin`, `flag_rare_corridor`.

## Limits

- "Money leaves within N days" and "cash then cross-border" are **upper bounds**: one outflow can count
  against several inflow days.
- External parties are seen only through their transactions with your customers.
- "New counterparty", "new country" and "first seen" are relative to the loaded history. Check
  `time_age_censored`.
- Own-baseline z-scores and lifts (`flow_z_*`, `flow_lift_*`, `cash_z_v_in_1m`, `geo_z_v_xb_out_1m`) average the
  `baseline_months` (6) before the as-of month that are loaded, and are null with fewer than
  `min_baseline_months` (3), so `spike_in` / `spike_out` cannot fire in the first three months of a history
  (preventing early-history false spikes). The log says
  `event=short_baseline`.
- Corridor rarity (`geo_rare_share_*`, `flag_rare_corridor`) scales `rare_corridor_max_txns` (default 50 over 12
  months) by `months_loaded / 12` during ramp-up (logged as `corridor_ramp_scaled`), so month 1 is not
  compared against a 12-month threshold.
- Fan-in/out and gather-scatter use fixed 7-day buckets, so a burst that straddles a bucket edge is split.
- The network steps run on a pruned graph: high-degree hubs (configurable) and small edges are removed
  first, and the hub list is recorded (`net_is_hub`). Three separate edge filters apply:
  - **Significant 6-month graph (`se`, from `pm` over `graph.window_months` = 6):** keeps hub-free edges matching
    `(v >= min_edge_usd)` **OR** `(n >= min_edge_txns)` by default (`min_edge_usd = 1000.0`, `min_edge_txns = 3`,
    `graph.min_edge_logic = "or"` — note that 3 tiny transfers pass under `"or"`). Set `graph.min_edge_logic = "and"`
    to require both volume and count. Feeds components, communities, and bridge features.
  - **Time-ordered motifs (`pdm`, from `pd` over `graph.motif_window_months` = 3):** keeps hub-free pair-day edges
    with `v >= motif_min_usd` (`500.0`). Feeds fans, gather-scatter, scatter-gather, pass-through hops, and 3-cycles.
  - **Layering chains (3+ hops):** seeds conserved 2-hop paths with first-hop value `v1 >= chain_min_usd` (`5000.0`).
- **Missingness honesty:**
  - Unknown countries keep `is_xb = NULL` in `txn`/`legs` (never mislabelled domestic); only rows with `is_xb = True`
    enter `geo_xb_*`, and `ingest/input_checks` logs `null_orig_ctry`, `null_bene_ctry`, and `unknown_ctry_rows`.
  - Missing values (`"??"` in `attr`) are excluded from `geo_n_cty_*`, `ccy_n_12m`, `type_n_12m`, and
    `type_entropy_12m` so missing data never impersonates a real country, currency, or channel.
  - Per-party data-quality columns `dq_ctry_missing_share_12m` and `dq_type_missing_share_12m` report the share of
    12-month non-self value with missing counterparty country or missing `txn_type`.
  - `node_internal` is `True` only when `orig_entity`/`bene_entity` is mapped and non-empty (`False` for external
    accounts or unmapped entity ids).
  - In `stage_score`, `flag_*` columns preserve boolean semantics (SQL expressions that evaluate to `NULL` — e.g.,
    due to short history or skipped motifs — coalesce to `False` in `flag_*` and `score_flag_count`, while skipped
    flags whose SQL fails remain `NULL`), and `flag_prevalence.n_not_evaluated` records how many parties evaluated to
    `NULL` or were skipped for each flag.
- Tested on Spark 3.5.9 and 3.3.2 in local mode (planted-pattern fixtures, SAML-D synthetic data, and an
  embedded-Derby Hive metastore smoke test exercising `saveAsTable`, dynamic-partition `insertInto`,
  `SHOW PARTITIONS`, `append_log`, unpartitioned `dictionary` overwrite, and 0-row partition drops). **A real
  HDFS and remote Hive metastore service (MySQL/Postgres) on your target cluster is still a first-run check at
  step 3.**

---

## Technical appendix (for agents and engineers)

### Tables

All tables are `<database>.<table_prefix><name>`, parquet, Hive-registered. Each run overwrites only
the partitions it touches (`partitionOverwriteMode=dynamic`).

| Table | Grain | Partitions | Stage |
|---|---|---|---|
| `txn` | canonical transaction (cleaned, deduplicated, keys added) | month | ingest |
| `directory` | account: key, readable id, party key, entity id, econ_name, internal flag, first/last day | month | ingest |
| `legs` | one row per account side of a transaction | month | ingest |
| `rail_edges` | Correspondent / Intermediary Rail edges emitted when `er.enabled = True` (Case A/B/C) | month | ingest |
| `er_resolution_audit` | ER summary counts by `txn_type`, `slot_used`, `mismatch_guard`, `name_norm_tier` + top guarded/merged pairs | month | ingest |
| `corridor` | country pair x type: count, value (layer-1 population view) | month | base |
| `am` | node x month: additive sums (counts, values, squares, histograms) | level, month | base |
| `ad` | node x day: in/out/cash/cross-border | level, month | base |
| `pm` | sender x receiver x month: n, v, v^2, first/last day | level, month | base |
| `pd` | sender x receiver x day | level, month | base |
| `attr` | node x month x (cp country out/in, own country, currency, type) | level, month | base |
| `snapshot` | node: all non-network features | level, as_of | snapshot |
| `graph` | node: network features | level, as_of | graph |
| `motifs` | one detected pattern (scatter_gather, cycle3, chain) with member keys | level, as_of | graph |
| `similar_pairs` | pairs of nodes with Jaccard >= `sim_store_min_jaccard` | level, as_of | graph |
| `scores` | node: peer band, percentiles, flags, exposure | level, as_of | score |
| `peer_breakpoints` | peer group x feature: 99 percentile breakpoints | level, as_of | score |
| `flag_prevalence` | flag: parties flagged, share, parties not evaluated (`NULL` / skipped) | level, as_of | score |
| `features` | node: snapshot + graph + scores + readable ids (the wide table) | level, as_of | publish |
| `flags_long` | node x raised flag, with evidence string | level, as_of | publish |
| `dictionary` | column, group, description | none | publish |
| `run_log` | one row per log event | none (append) | every stage |

`node` is a 64-bit key: `xxhash64('A|' + account)` for accounts, `xxhash64('E|' + entity)` for internal
parties (an external party is its account). Ingest checks for collisions and stops when it finds one
(`run.fail_on_key_collision`). `node_id` in `features` is the readable id.

### Log format

```
TXNFEAT|<INFO|WARN|ERROR>|run=<run_id>|stage=<stage>|event=<event>|key=value|key=value...
```

Keys are sorted, and `|` inside values is replaced with `/`. Useful greps: `TXNFEAT|`,
`TXNFEAT|WARN`, `TXNFEAT|ERROR`, `run=<run_id>`.

| Event | Meaning |
|---|---|
| `run/start`, `run/end`, `run/failed`, `checkpoints_cleaned` | config hash, stages, months, as-of, levels, output prefix, total seconds, error, per-run checkpoint cleanup |
| `<stage>/stage_start`, `stage_end` | per month or per (level, as_of); `secs` |
| `table_written` | table, partition, `rows` (if `run.count_rows`) |
| `ingest/input_checks` | rows read and dropped, null dates/amounts/countries (`unknown_ctry_rows`), negatives, zeros, same-account rows, rows dated outside the partition |
| `ingest/directory_checks`, `key_collision` | accounts, internal accounts, collisions, accounts whose party changed |
| `snapshot/missing_input_months`, `partial_history` | snapshot computed on incomplete history |
| `graph/hubs`, `components`, `cc_iteration`, `lpa_iteration` | hub count and max degree; component count and largest; convergence |
| `graph/join_budget` | predicted output rows of a network join versus `graph.max_predicted_rows`; ERROR when over budget |
| `graph/chain_level`, `two_hop_paths`, `similarity_budget`, `similarity`, `minhash_candidates` | sizes of the network steps |
| `score/flag_prevalence`, `flag_skipped` | counts per flag; flags whose SQL failed (e.g. graph stage not run) |
| `publish/undocumented_columns` | a column without a dictionary entry (fails when `run.strict_dictionary`) |

```sql
SELECT ts, level, stage, event, details FROM mydb.txnfeat_run_log WHERE run_id = '<run_id>' ORDER BY ts;
```

### Config reference (defaults in `txnfeat.DEFAULTS`)

- `cleaning.dedupe`: `txn_id` (one row per id within a month), `internal_debit_only` (drop credit rows
  of internal-to-internal transfers; needs `columns.cd`), `none`. If C and D legs of one transfer can sit
  in different month partitions, `txn_id` dedupe misses them, so check `input_checks` against a source count.
- `features.attention_amounts` (default 10000, 15000) with `attention_band` 0.9: "just below" means within
  10%, measured on the original-currency amount. These are generic attention amounts, not compliance thresholds.
- `features.high_risk_countries`: empty by default; country codes exactly as in the data.
- `features.baseline_months` (6) and `features.min_baseline_months` (3): own-baseline window for
  z-scores and lifts, and the fewest loaded baseline months for them to be computed (null below).
- `features.shell_like` (default `False`): switches on the `shell_like` column group (`sl_*`: no ramp-up,
  cross-border transit share, recurring payees, common first funder, parties that start together and share a
  funder or beneficiary). These are measurements of conduit-like behaviour seen in one bank's transactions, not
  findings. Turning it on adds columns to `snapshot`/`features`, so drop those tables or change the table prefix
  first. Related settings: `shell_cohort_days` (30), `shell_cp_new_cap` (50), `shell_min_active_months` (3).
  `_shell_like` reads only the trailing 12 months of `pd` and checks the cohort self-join against
  `graph.max_predicted_rows` (`join_budget` / `on_budget_exceeded`).
- `features.flowscope`, `features.peer_group`, `features.oddball` (default `False`): see the optional column groups
  section above; their settings (`fs_*`, `pg_*`, `ob_*` keys) are commented in `txnfeat.DEFAULTS`.
- `graph.min_edge_usd` (`1000.0`), `graph.min_edge_txns` (`3`), and `graph.min_edge_logic` (`"or"` default, or `"and"`): controls the 6-month significant graph `se` (components/communities). Time-ordered motifs separately filter
  3-month `pd` by `graph.motif_min_usd` (`500.0`), and 3+-hop chains seed on first-hop `graph.chain_min_usd` (`5000.0`).
- `graph.hub_degree_cap` (500) and `graph.hub_accounts` (account ids always treated as hubs: payment
  processors, own GL or suspense accounts).
- `run.cleanup_checkpoints` (default `True`) and `run.cleanup_checkpoints_on_failure` (default `False`):
  when `output.checkpoint_dir` is set, checkpoints are scoped to `<checkpoint_dir>/<run_id>` and deleted via JVM
  Hadoop `FileSystem` at run end (retained on failure by default for debugging).
- Strict config validation: `resolve_config` recursively rejects unknown nested keys (exempting free-form
  maps `columns`, `values.txn_type_map`, `run.spark_sql_conf`), invalid calendar months (`01..12`), out-of-range
  parameters, duplicate flag names, and missing required I/O settings.
- `graph.max_predicted_rows` (2e9) with `on_budget_exceeded` (`skip` or `fail`): motifs are skipped, not
  attempted, when the estimate exceeds the budget.
- `graph.sim_max_pairs`: above it, similarity switches from exact (inverted index) to MinHash + banding.
- `score.flags` / `score.exposure_flags`: `{name, expr (Spark SQL over feature columns), evidence (SQL
  producing a string), description}`. Exposure flags are evaluated after one-hop exposure to round-1 flags.
- `score.percentile_features`: features ranked within peer groups (internal/external x activity decile).

### How the expensive parts are kept cheap (no graph database, no UDFs)

- The base tables are additive (sums, squares, fixed-bin histograms), so any window is a conditional sum
  over month rows. Raw transactions are read once per month.
- Account-day rows are capped at one per node per day, so window functions per node cannot blow up on hubs.
- HHI is Σv²/(Σv)² in one `groupBy`. Reciprocity uses a canonical pair key, not a self-join.
- Network steps run on hub-free, value-filtered edges. Every join that can explode is estimated first:
  Σ over (node, 7-day bucket) of in-count × out-count. Time-window joins are equi-joins on
  (node, bucket) with the left side duplicated into the next bucket.
- Components: min-label propagation, with a checkpoint each iteration. Communities: semi-synchronous
  weighted label propagation. Bridge proxy: distinct neighbouring communities, which replaces betweenness.
- Similarity: exact through an inverted index over counterparties with degree <= 50 (Adamic-Adar comes
  free). MinHash fallback uses `min(xxhash64(cp, i))` for i < K and banding via `xxhash64` of each band.
  All built-in expressions. Spark ML's `MinHashLSH` is blocked because it uses internal UDFs.
- Iterative loops checkpoint to `<output.checkpoint_dir>/<run_id>` (reliable, cleaned up at run end when
  `run.cleanup_checkpoints = True`), or with `localCheckpoint` if none is set.
- Pure JVM execution: zero UDFs, zero `createDataFrame` / `parallelize` / `PythonRDD` calls anywhere in
  `txnfeat.py`; small driver tables (`run_log`, `flag_prevalence`, `dictionary`, FlowScope output, `hub_accounts`)
  are built purely via Catalyst `range` + `explode(array(struct(...)))`.
- Broadcast & write hygiene: `spark.sql.autoBroadcastJoinThreshold` defaults to `"-1"` (disabled); explicit
  `F.broadcast(...)` is used only on provably bounded small tables (country pairs, peer bands/breakpoints, block sizes).
  `HiveStore.write`'s 0-row partition-drop emptiness check runs only on sparse tables (`flags_long`, `motifs`,
  `similar_pairs`) so large map-only tables are never double-scanned on month 2+.

### Multilingual entity resolution, symmetric (account, name) guards & tiered FI/corporate stratification

- **Offline-compiled multilingual legal-form dictionary (`txnfeat/legal_forms.json`):** compiled offline from ISO 20275 GLEIF ELF + OpenSanctions `rigour` (`org_types.yml`). Loaded at runtime into pure Catalyst `translate`/`regexp_replace` expressions plus a
  pure-JVM `_driver_df` lookup join for exact rules (and a small `create_map` for opt-in `trunc_stems`; zero external
  runtime dependencies, zero executor Python). Keeps `raw_name`, `norm_exact` (longest-first exact
  end-of-string canonicalization), `core_name` (legal form stripped), and strictly opt-in `norm_trunc`
  (`er.enable_trunc_repair = False` by default; requires `er.min_trunc_len >= 4`, ordinary-word deny-list such as
  `NO LIMIT` / `SPEED LIMIT` / `CREDIT LIMIT`, optional `er.trunc_field_widths`, and dataset-backed confirmation
  `er.trunc_require_confirmation = True`).
- **Symmetric `(account, name)` resolution & multi-slot routing (`er.enabled = True`, `er.slots`):**
  - Supports an optional per-`txn_type` ordered list of `(entity_col, acct_col, name_col)` slots for parsed/enriched
    warehouse tables (zero raw SWIFT assumptions).
  - **Case A (account-side omnibus/transitory guard):** accounts with `> er.transitory_name_cap` distinct names and low
    leading-token overlap (`<= er.transitory_max_token_overlap`), or listed as `INFRA`/`FI_PSP` in `input.entity_table`,
    are blocked from account merging; the economic party resolves from `name` and the omnibus account is recorded in
    `rail_edges`.
  - **Case B (name-side FI/omnibus guard — symmetric dual):** names linked to `> er.name_acct_cap` distinct accounts or
    matching internal FI names / compiled FI keywords are blocked from name merging AND blocked from name-only FI
    suppression; `acct` remains the economic party and the bank name is recorded in `rail_edges`.
  - **Case C (both guarded):** falls back to the next principal slot when configured and records the bypassed FI slot
    in `rail_edges`.
  - Emits `er_resolution_audit` for on-cluster inspection of resolution tiers, guard triggers, and top merged/guarded pairs.
- **Tiered FI/corporate stratification & Round-2 contagion fix (`input.entity_table`, `score.*`):**
  - Optional `input.entity_table` maps internal `entity_id`/`acct_id` to `entity_segment` in
    `INFRA`, `FI_PSP`, `LARGE_CORP`, `SME`, `RETAIL`, `UNKNOWN` (plus optional `entity_name` for internal FI matching).
  - External parties outside `input.entity_table` are tagged `FI_PSP` (`segment_source = "external_two_factor"`) only
    when **both** economic-name FI match AND behavioural scale (`fi_min_vol_usd` / `fi_min_cp` / `fi_min_deg`) confirm.
  - `stage_score` percentiles and `_peer_group` blocks stratify by `["node_internal", "entity_segment", "score_peer_band"]`
    with fallback to `["node_internal", "score_peer_band"]` below `score.min_segment_size`.
  - `score.suppress_fi_structural_flags = True` suppresses structural/volume flags for `INFRA`/`FI_PSP` while keeping
    behavioral-change/risk flags (`spike_*`, `counterparty_churn`, `high_risk_geography`, `rare_corridor`, `peer_group`)
    active for `FI_PSP` scored against `FI_PSP`. `LARGE_CORP` is never hidden and stays scored against `LARGE_CORP`.
  - `score.exclude_hubs_from_exposure = True` excludes `INFRA`, `FI_PSP`, and `net_is_hub` counterparties from Round-2
    `flagged` exposure so ordinary customers never inherit `flag_flagged_neighbourhood` contagion from FIs/PSPs/hubs.

### Spark tuning guidance

`spark.sql.shuffle.partitions` defaults to `800`, with Adaptive Query Execution (AQE) partition coalescing and skew-join handling enabled (configured in `run.spark_sql_conf`). Adjust shuffle partitions proportionally to your input transaction volume and number of `as_of` snapshots. `spark.sql.autoBroadcastJoinThreshold` defaults to `"-1"` (disabled) so Spark does not OOM on misestimated table sizes; explicit broadcasts are restricted to provably small lookup tables.
### Adding a feature

Add the aggregate in `_am_exprs` (or in the relevant stage), the derived column in `stage_snapshot`, and
a line in `_DOC_TEXT`. Publish refuses undocumented columns. A schema change makes the existing table
refuse the write (`ContractError`): drop the affected tables or change `output.table_prefix`.

### Queries to start with

```sql
-- flag counts this snapshot (layer 1), including parties where a flag could not be evaluated
SELECT flag, n_parties, share, n_not_evaluated FROM mydb.txnfeat_flag_prevalence WHERE level='party' AND as_of='2026-09' ORDER BY n_parties DESC;
-- top parties by number of flags, with evidence
SELECT node_id, collect_list(concat(flag, ': ', coalesce(evidence, ''))) AS why, max(score_flag_count_total) AS n
FROM mydb.txnfeat_flags_long WHERE level='party' AND as_of='2026-09' GROUP BY node_id ORDER BY n DESC LIMIT 100;
-- one party, everything
SELECT * FROM mydb.txnfeat_features WHERE level='party' AND as_of='2026-09' AND node_id = '<entity or account id>';
-- members of a detected pattern, readable
SELECT m.match_id, m.pattern, d.acct_id FROM mydb.txnfeat_motifs m LATERAL VIEW explode(m.nodes) x AS k
JOIN (SELECT DISTINCT party_key, coalesce(entity_id, acct_id) AS acct_id FROM mydb.txnfeat_directory) d ON d.party_key = x.k
WHERE m.level='party' AND m.as_of='2026-09' AND m.pattern='chain' LIMIT 200;
-- known-risk overlap: which flags mostly re-find already-reported parties, and which point elsewhere
SELECT f.flag, count(*) AS flagged, sum(CASE WHEN s.entity_id IS NOT NULL THEN 1 ELSE 0 END) AS already_reported
FROM mydb.txnfeat_flags_long f LEFT JOIN mydb.sar_entities s ON s.entity_id = f.node_id
WHERE f.level='party' AND f.as_of='2026-09' GROUP BY f.flag;
```

The last query uses SAR history the way this platform needs it. SARs are not labels to fit. They are a
mask: a flag that mostly re-finds reported parties duplicates existing controls, and a flag with low
overlap that investigators still find interesting is pointing at unknown risk. (`mydb.sar_entities` is a
placeholder for whatever holds reported entity ids.)

### Local testing

PySpark 3.3+ requires a compatible Python environment and JDK 17. `MemoryStore` inside `txnfeat.py` provides an in-memory drop-in replacement for `HiveStore` for unit testing on synthetic fixtures (not intended for cluster runs).
