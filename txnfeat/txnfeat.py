"""txnfeat: one wide per-party transaction-feature table for investigation work.

PySpark 3.3+ DataFrame code only. Every function here builds Spark SQL expressions on the
driver; no Python runs on executors (no UDFs, no pandas functions, no RDD lambdas), so the
same rules that blocked Spark ML's MinHash (it is built on internal UDFs) do not apply.

Usage (Dataiku PySpark recipe or spark-submit):
    import txnfeat
    txnfeat.run(spark, CONFIG)          # CONFIG: see recipe_txnfeat.py and GUIDE.md

Stages (each idempotent per month / per as-of month, partitions are overwritten in place):
    ingest   -> txn, directory, legs                    (per month)
    base     -> corridor, am, ad, pm, pd, attr          (per month, per level)
    snapshot -> snapshot                                (per as-of month, per level)
    graph    -> graph, motifs, similar_pairs            (per as-of month, per level)
    score    -> scores, peer_breakpoints, flag_prevalence
    publish  -> features, flags_long, dictionary
Every log line starts with "<log_prefix>|<LEVEL>|run=<run_id>|stage=...|event=..." and the same
events are appended to the <prefix>run_log table.
"""
import copy
import datetime as _dt
import hashlib
import json
import math
import operator
import re
import time
from functools import reduce

from pyspark.sql import Window, functions as F

VERSION = "0.1.0"
STAGES = ("ingest", "base", "snapshot", "graph", "score", "publish")
LEVELS = ("account", "party")

# canonical name -> Spark type. Only these names exist after the remap.
CANON = {
    "txn_id": "string", "orig_acct": "string", "bene_acct": "string",
    "orig_ctry": "string", "bene_ctry": "string", "ccy": "string",
    "txn_date": "date", "amt_usd": "double", "amt_orig": "decimal(20,2)",
    "txn_type": "string", "orig_entity": "string", "bene_entity": "string", "cd": "string",
}
REQUIRED = ("orig_acct", "bene_acct", "txn_date", "amt_usd")


class ConfigError(ValueError):
    pass


class ContractError(RuntimeError):
    pass


# --------------------------------------------------------------------------- default config

# AML-37: with sample.mode = account_hash, ingest keeps every transaction that touches a sampled party, so a sampled
# party's own activity is complete but a party outside the sample is seen only through its sampled counterparties.
# Measures that need the activity of parties outside the sample are therefore not valid in sample mode; the run log
# lists them (event=sample_outputs_not_valid) and GUIDE.md repeats the list. Use the sample for timings, join sizes
# and the per-party columns; take these from a full run.
SAMPLE_NOT_VALID = {
    "base": ["corridor table", "geo_rare_share_in_12m", "geo_rare_share_out_12m",
             "geo_rarity_mean_in_12m", "geo_rarity_mean_out_12m"],
    "graph": ["net_comp_id", "net_comp_size", "net_comm_id", "net_comm_size", "net_bridge_n_comms", "net_bridge_share",
              "net_fan_in_max_w", "net_fan_out_max_w", "net_gs_max_w", "net_sg_src_n", "net_sg_dst_n", "net_sg_mid_n",
              "net_pt_mid_n", "net_pt_mid_v", "net_cyc3_n", "net_chain_max_hops", "net_chain_n", "net_sim_*", "ob_*",
              "fs_*", "motifs table", "similar_pairs table"],
    "score": ["exp_n_flagged_cp_12m", "exp_v_flagged_12m", "exp_share_flagged_12m", "exp_comp_flag_density",
              "exp_comm_flag_density", "flag_flagged_neighbourhood", "flag_scatter_gather", "flag_cycle3",
              "flag_layering_chain", "flag_gather_scatter", "flag_behavioural_twin", "flag_rare_corridor"],
}

DEFAULT_FLAGS = [
    {"name": "passthrough", "expr": "flow_passthru_12m >= 0.9 AND flow_v_in_12m >= 50000",
     "evidence": "concat('in ', cast(round(flow_v_in_12m) as string), ' out ', cast(round(flow_v_out_12m) as string))",
     "description": "Money in and out nearly equal over 12 months at meaningful volume (transit account)."},
    {"name": "rapid_movement", "expr": "speed_rapid_share_12m >= 0.7 AND flow_v_in_12m >= 20000",
     "evidence": "concat('rapid share ', cast(round(speed_rapid_share_12m, 2) as string))",
     "description": "Most incoming value leaves again within a few days."},
    {"name": "cash_then_crossborder", "expr": "cash_then_xb_share_12m >= 0.5 AND cash_v_in_12m >= 10000",
     "evidence": "concat('cash in ', cast(round(cash_v_in_12m) as string))",
     "description": "Cash deposits followed by cross-border outflows within days."},
    {"name": "cash_split", "expr": "cash_split_days_12m >= 2",
     "evidence": "concat('max 7-day cash ', cast(round(cash_max_7d_12m) as string))",
     "description": "Several cash deposits, each below the attention amount, add up above it within a week."},
    {"name": "near_attention_amounts", "expr": "amt_attn_share_12m >= 0.2 AND (flow_n_in_12m + flow_n_out_12m) >= 10",
     "evidence": "concat('share ', cast(round(amt_attn_share_12m, 2) as string))",
     "description": "Many amounts just below common reporting thresholds (original currency)."},
    {"name": "round_amounts", "expr": "amt_round1k_share_out_12m >= 0.5 AND flow_n_out_12m >= 10",
     "evidence": "concat('share ', cast(round(amt_round1k_share_out_12m, 2) as string))",
     "description": "Most outgoing amounts are round thousands (original currency)."},
    {"name": "dormant_reactivated", "expr": "time_reactivated_1m AND (flow_v_in_1m + flow_v_out_1m) >= 10000",
     "evidence": "concat('idle months ', cast(time_idle_before_1m as string))",
     "description": "Activity this month after a long idle period."},
    {"name": "new_and_busy", "expr": "NOT time_age_censored AND time_age_days <= 120 AND (flow_v_in_12m + flow_v_out_12m) >= 100000",
     "evidence": "concat('age days ', cast(time_age_days as string))",
     "description": "Recently first seen and already moving large value."},
    {"name": "spike_out", "expr": "flow_z_v_out_1m >= 4 AND flow_v_out_1m >= 20000",
     "evidence": "concat('z ', cast(round(flow_z_v_out_1m, 1) as string))",
     "description": "Outgoing value this month far above the party's own recent baseline."},
    {"name": "spike_in", "expr": "flow_z_v_in_1m >= 4 AND flow_v_in_1m >= 20000",
     "evidence": "concat('z ', cast(round(flow_z_v_in_1m, 1) as string))",
     "description": "Incoming value this month far above the party's own recent baseline."},
    {"name": "collect_then_pay_big", "expr": "cp_n_in_12m >= 20 AND cp_n_out_12m <= 3 AND flow_size_ratio_out_in_12m >= 10",
     "evidence": "cp_top_out_12m_id",
     "description": "Many small senders, few large payments out (collection or funnel shape)."},
    {"name": "high_risk_geography", "expr": "geo_hr_share_out_12m >= 0.3 OR geo_hr_share_in_12m >= 0.3",
     "evidence": "geo_home_cty", "description": "A large share of value with configured high-risk countries."},
    {"name": "rare_corridor", "expr": "geo_rare_share_out_12m >= 0.3 AND flow_v_out_12m >= 10000",
     "evidence": "concat('rarity ', cast(round(geo_rarity_mean_out_12m, 1) as string))",
     "description": "Outflows use country pairs that are rare across the whole bank."},
    {"name": "geo_roundtrip", "expr": "geo_roundtrip_share_12m >= 0.3 AND flow_v_out_12m >= 10000",
     "evidence": "geo_home_cty", "description": "Money leaves to foreign countries and comes back from the same countries."},
    {"name": "reciprocal_flows", "expr": "cp_recip_share_12m >= 0.5 AND flow_v_out_12m >= 20000",
     "evidence": "cp_top_out_12m_id", "description": "Large two-way flows with the same counterparties (loan-back, round-tripping)."},
    {"name": "counterparty_churn", "expr": "cp_new_share_out_1m >= 0.8 AND cp_n_out_1m >= 10",
     "evidence": "concat('new ', cast(cp_new_n_out_1m as string))",
     "description": "Most counterparties paid this month were never paid before."},
    {"name": "scatter_gather", "expr": "(net_sg_src_n + net_sg_dst_n + net_sg_mid_n) > 0",
     "evidence": "concat('as source ', cast(net_sg_src_n as string), ', middle ', cast(net_sg_mid_n as string))",
     "description": "Part of a split-and-recombine pattern (one source, several middles, one target)."},
    {"name": "cycle3", "expr": "net_cyc3_n > 0", "evidence": "concat('cycles ', cast(net_cyc3_n as string))",
     "description": "Part of a time-ordered three-party cycle with roughly conserved amounts."},
    {"name": "layering_chain", "expr": "net_chain_max_hops >= 3",
     "evidence": "concat('hops ', cast(net_chain_max_hops as string))",
     "description": "Part of a chain of three or more fast hops with roughly conserved amounts."},
    {"name": "gather_scatter", "expr": "net_gs_max_w >= 5",
     "evidence": "concat('fan ', cast(net_gs_max_w as string))",
     "description": "Collects from many and pays to many within one short window, balanced in value."},
    {"name": "behavioural_twin", "expr": "net_sim_max_jaccard >= 0.6 AND net_sim_max_shared >= 5",
     "evidence": "net_sim_top_partner_id",
     "description": "Shares most of its counterparties with another party (possible common control)."},
    {"name": "extreme_breadth", "expr": "score_n_extreme >= 5",
     "evidence": "concat('features above p99: ', cast(score_n_extreme as string))",
     "description": "Above its peers' 99th percentile on many features at once."},
]
DEFAULT_EXPOSURE_FLAGS = [
    {"name": "flagged_neighbourhood", "expr": "exp_share_flagged_12m >= 0.5 AND exp_n_flagged_cp_12m >= 2",
     "evidence": "concat('flagged counterparties ', cast(exp_n_flagged_cp_12m as string))",
     "description": "Half or more of its counterparty value is with parties that carry other flags."},
]
DEFAULT_PERCENTILE_FEATURES = [
    "flow_v_in_12m", "flow_v_out_12m", "flow_n_in_12m", "flow_n_out_12m", "flow_passthru_12m",
    "flow_z_v_in_1m", "flow_z_v_out_1m", "speed_rapid_share_12m", "cash_v_in_12m", "cash_share_in_12m",
    "geo_xb_share_out_12m", "geo_n_cty_out_12m", "geo_rarity_mean_out_12m", "cp_n_in_12m", "cp_n_out_12m",
    "cp_new_share_out_1m", "amt_round1k_share_out_12m", "amt_cv_out_12m", "time_active_days_12m",
    "time_max_txn_day_12m", "net_deg",
]

DEFAULTS = {
    "run": {
        "log_prefix": "TXNFEAT",
        "stages": list(STAGES),
        "only_months": None,           # ingest/base only these months (incremental runs); None = whole range
        "count_rows": True,            # count rows of every written partition (one extra light job each)
        "fail_on_key_collision": True,
        "strict_dictionary": True,     # publish fails if a column has no dictionary entry
        "spark_sql_conf": {
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.shuffle.partitions": "800",
            "spark.sql.autoBroadcastJoinThreshold": str(50 * 1024 * 1024),
        },
    },
    "input": {"table": None, "path": None, "format": "parquet", "month_filter": None},
    "columns": {},
    "values": {
        "txn_type_map": {},
        "cash_types": ["CASH"],
        "placeholder_accounts": ["", "0", "NA", "N/A", "NULL", "NONE", "UNKNOWN"],
        "account_strip_regex": "[\\s\\-]",
        "credit_values": ["C", "CR", "CREDIT"],
    },
    "cleaning": {"drop_negative": True, "drop_zero": True, "drop_same_account": True, "dedupe": "txn_id"},
    "months": {"start": None, "end": None},
    "as_of": "last",
    "levels": ["party"],
    "sample": {"mode": "none", "per_mille": 10},
    "output": {"database": None, "table_prefix": "txnfeat_", "checkpoint_dir": None},
    "features": {
        "attention_amounts": [10000, 15000], "attention_band": 0.9,
        "high_risk_countries": [], "rare_corridor_max_txns": 50,
        "rapid_days": 3, "cash_xb_days": 7, "cash_window_days": 7,
        # AML-37: z-scores and lifts divide by the baseline months actually loaded (at most baseline_months) and
        # are null below min_baseline_months, so the spike flags cannot fire on a short history.
        "baseline_months": 6, "min_baseline_months": 3, "history_months": 24, "dormant_months": 6,
        "regular_min_months": 6, "regular_max_cv": 0.25, "recip_min_ratio": 0.5, "benford_min_n": 50,
        # AML-25 feature group "shell_like" (sl_* columns): off by default because it adds columns to the wide
        # table. shell_cohort_days: parties first seen within this many days of each other count as starting
        # together; shell_cp_new_cap: a counterparty linked to more new parties than this is treated as a hub
        # for the cohort columns; shell_min_active_months: active months needed for the start ratio.
        "shell_like": False, "shell_cohort_days": 30, "shell_cp_new_cap": 50, "shell_min_active_months": 3,
        # AML-27 feature groups, all off by default because each adds columns to the wide table.
        # "flowscope" (fs_* columns, graph table): whole source -> pass-through -> destination flows (Li et al.,
        # AAAI 2020). Spark extracts a candidate subgraph (middles = hub-free accounts whose in and out values over
        # graph.window_months are both >= fs_min_mid_usd and balanced to >= fs_min_passthru); the paper's exact
        # greedy peel runs on the driver when the candidate has <= fs_max_edges edges. Above the cap, Spark first
        # removes the lowest fs_prepeel_share of each layer by the paper's node weight per round until it fits.
        # fs_refine (not in the paper): a local search after the greedy that adds or drops single nodes while the
        # paper's objective rises (at most fs_refine_max_moves moves); False = the paper's greedy alone.
        "flowscope": False, "fs_lambda": 4.0, "fs_blocks": 3, "fs_min_passthru": 0.5, "fs_min_mid_usd": 10000.0,
        "fs_max_edges": 1000000, "fs_prepeel_share": 0.3, "fs_prepeel_max_rounds": 40,
        "fs_refine": True, "fs_refine_max_moves": 200,
        # "peer_group" (pg_* columns, snapshot table): each party against the pg_k parties that behaved most like
        # it over pg_baseline_months, then tracked over the pg_monitor_months that follow (up to the as-of month).
        # Peers are searched inside blocks (internal/external x pg_activity_bands activity bands) by random-
        # projection hashing (pg_hash_bands bands) with buckets kept near pg_bucket_target and at most
        # pg_bucket_cap parties, so the pairs compared grow linearly with the number of parties.
        "peer_group": False, "pg_k": 20, "pg_baseline_months": 6, "pg_monitor_months": 3, "pg_min_active_months": 3,
        "pg_activity_bands": 10, "pg_hash_bands": 8, "pg_bucket_target": 24, "pg_bucket_cap": 64, "pg_max_bits": 20,
        "pg_seed": 27, "pg_sd_floor": 0.1, "pg_track_t": 2.0,
        # AML-28: a monitored month/side where fewer than pg_silent_share of the peers had any value is "peers silent":
        # the party's deviation there is not computed (the spread would be the floor), it is flagged instead
        # (pg_peers_silent_*). 0 switches this off and gives the AML-27 deviations.
        "pg_silent_share": 0.1,
        # "oddball" (ob_* columns, graph table): neighbourhood shape against the bank-wide power laws (Akoglu et
        # al., PAKDD 2010). Counterparty counts and values come from the full graph (hubs included); links among
        # counterparties from the hub-free graph. ob_min_cp: fewest counterparties for a score; ob_min_bin_nodes:
        # fewest parties in a logarithmic bin for it to enter the fit.
        "oddball": False, "ob_min_cp": 2, "ob_min_bin_nodes": 5,
    },
    "graph": {
        "window_months": 6, "min_edge_usd": 1000.0, "min_edge_txns": 3,
        "hub_degree_cap": 500, "hub_accounts": [],
        "cc_max_iter": 30, "communities": True, "lpa_iter": 10,
        "motif_window_months": 3, "motif_days": 7, "motif_min_usd": 500.0, "min_fan": 3,
        "conserve_lo": 0.8, "conserve_hi": 1.0, "chain_max_hops": 5, "chain_min_usd": 5000.0,
        "max_predicted_rows": 2e9, "on_budget_exceeded": "skip", "motif_max_matches": 1000000,
        "similarity": True, "sim_cp_degree_cap": 50, "sim_min_shared": 3, "sim_partner_min_jaccard": 0.5,
        "sim_store_min_jaccard": 0.3, "sim_max_pairs": 2e9,
        "minhash_k": 64, "minhash_rows_per_band": 4, "minhash_bucket_cap": 200,
    },
    "score": {
        "percentile_features": DEFAULT_PERCENTILE_FEATURES,
        "extreme_pctl": 0.99,
        "flags": DEFAULT_FLAGS,
        "exposure_flags": DEFAULT_EXPOSURE_FLAGS,
    },
}


def _merge(base, over):
    out = copy.deepcopy(base)
    for k, v in (over or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict) and k not in ("columns", "txn_type_map"):
            out[k] = _merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def resolve_config(config):
    """Defaults + user config, validated. Lists replace defaults; dicts merge."""
    cfg = _merge(DEFAULTS, config)
    unknown = sorted(set(config or {}) - set(DEFAULTS))
    if unknown:
        raise ConfigError("unknown config sections: %s" % unknown)
    m = cfg["months"]
    for k in ("start", "end"):
        if not m[k] or not re.match(r"^\d{4}-\d{2}$", str(m[k])):
            raise ConfigError("months.%s must be 'YYYY-MM'" % k)
    if _m_idx(m["start"]) > _m_idx(m["end"]):
        raise ConfigError("months.start is after months.end")
    bad = [s for s in cfg["run"]["stages"] if s not in STAGES]
    if bad:
        raise ConfigError("unknown stages %s; allowed %s" % (bad, list(STAGES)))
    bad = [lv for lv in cfg["levels"] if lv not in LEVELS]
    if bad or not cfg["levels"]:
        raise ConfigError("levels must be a non-empty subset of %s" % (list(LEVELS),))
    if cfg["cleaning"]["dedupe"] not in ("txn_id", "internal_debit_only", "none"):
        raise ConfigError("cleaning.dedupe must be txn_id | internal_debit_only | none")
    if cfg["sample"]["mode"] not in ("none", "account_hash"):
        raise ConfigError("sample.mode must be none | account_hash")
    for fl in cfg["score"]["flags"] + cfg["score"]["exposure_flags"]:
        if not re.match(r"^[a-z][a-z0-9_]*$", fl.get("name", "")) or not fl.get("expr"):
            raise ConfigError("each flag needs a lower_snake name and an expr: %r" % (fl,))
    _as_of_list(cfg)
    return cfg


# --------------------------------------------------------------------------- months

def _m_idx(month):
    y, m = str(month).split("-")
    return int(y) * 12 + int(m) - 1


def _month(idx):
    return "%04d-%02d" % (idx // 12, idx % 12 + 1)


def _months(start, end):
    return [_month(i) for i in range(_m_idx(start), _m_idx(end) + 1)]


def _months_back(month, n):
    a = _m_idx(month)
    return [_month(i) for i in range(a - n + 1, a + 1)]


def _month_days(month):
    """(first_day, last_day) of a month as days since 1970-01-01."""
    y, m = (int(x) for x in month.split("-"))
    epoch = _dt.date(1970, 1, 1)
    first = _dt.date(y, m, 1)
    nxt = _dt.date(y + (m == 12), m % 12 + 1, 1)
    return (first - epoch).days, (nxt - epoch).days - 1


def _month_tokens(month):
    y, m = month.split("-")
    return {"month": month, "yyyy": y, "mm": m, "yyyymm": y + m}


def _as_of_list(cfg):
    rng = _months(cfg["months"]["start"], cfg["months"]["end"])
    a = cfg["as_of"]
    if a == "last":
        return [rng[-1]]
    if a == "all":
        return rng
    if isinstance(a, (list, tuple)) and a and all(x in rng for x in a):
        return list(a)
    raise ConfigError("as_of must be 'last', 'all' or a list of months inside months.start..end")


# --------------------------------------------------------------------------- logging

def _clean(v):
    if isinstance(v, float):
        v = round(v, 4)
    return str(v).replace("|", "/").replace("\n", " ")[:500]


class RunLog(object):
    """Prefixed single-line events on stdout + rows for the run_log table."""

    def __init__(self, prefix, run_id):
        self.prefix, self.run_id, self._rows = prefix, run_id, []

    def _emit(self, level, stage, event, kv):
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        parts = [self.prefix, level, "run=" + self.run_id, "stage=" + stage, "event=" + event]
        parts += ["%s=%s" % (k, _clean(v)) for k, v in sorted(kv.items())]
        print("|".join(parts), flush=True)
        self._rows.append((self.run_id, ts, level, stage, event, json.dumps(kv, default=str, sort_keys=True)))

    def info(self, stage, event, **kv):
        self._emit("INFO", stage, event, kv)

    def warn(self, stage, event, **kv):
        self._emit("WARN", stage, event, kv)

    def error(self, stage, event, **kv):
        self._emit("ERROR", stage, event, kv)

    def drain(self):
        rows, self._rows = self._rows, []
        return rows


LOG_SCHEMA = "run_id string, ts string, level string, stage string, event string, details string"


# --------------------------------------------------------------------------- storage

class HiveStore(object):
    """Hive-registered parquet tables <database>.<table_prefix><name>, partitions overwritten in place."""

    def __init__(self, spark, cfg, log):
        out = cfg["output"]
        if not out["database"]:
            raise ConfigError("output.database is required")
        self.spark, self.db, self.prefix = spark, out["database"], out["table_prefix"]
        self.count_rows = cfg["run"]["count_rows"]
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.conf.set("hive.exec.dynamic.partition", "true")
        spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")
        self.reliable = bool(out["checkpoint_dir"])
        if self.reliable:
            spark.sparkContext.setCheckpointDir(out["checkpoint_dir"])
        else:
            log.warn("run", "no_checkpoint_dir",
                     note="graph loops use localCheckpoint; losing an executor fails that stage")

    def label(self, name):
        return "%s.%s%s" % (self.db, self.prefix, name)

    def exists(self, name):
        # AML-38: Spark 3.3.x catalog.tableExists("db.table") checks the default database and returns False;
        # passing (tableName, dbName) works identically on Spark 3.3.2 and Spark 3.5.9.
        return self.spark.catalog.tableExists("%s%s" % (self.prefix, name), self.db)

    def read(self, name):
        return self.spark.table(self.label(name))

    def write(self, df, name, partition_cols, part=None):
        full = self.label(name)
        if not self.exists(name):
            w = df.write.format("parquet")
            if partition_cols:
                w = w.partitionBy(*partition_cols)
            w.saveAsTable(full)
            return
        cols = self.read(name).columns
        if sorted(cols) != sorted(df.columns):
            raise ContractError(
                "schema of %s changed (added %s, missing %s): drop the table or change output.table_prefix"
                % (full, sorted(set(df.columns) - set(cols)), sorted(set(cols) - set(df.columns))))
        # AML-38: dynamic-partition insertInto(..., overwrite=True) is a no-op on a 0-row DataFrame, which would
        # leave a stale partition intact on a rerun. Drop the target partition explicitly when part is known.
        if partition_cols and part and df.limit(1).count() == 0:
            spec = ", ".join("%s='%s'" % (k, str(part[k]).replace("'", "''")) for k in partition_cols)
            self.spark.sql("ALTER TABLE %s DROP IF EXISTS PARTITION (%s)" % (full, spec))
            return
        df.select(*cols).write.insertInto(full, overwrite=True)

    def checkpoint(self, df):
        return df.checkpoint(eager=True) if self.reliable else df.localCheckpoint(eager=True)

    def months_present(self, name, level=None):
        if not self.exists(name):
            return []
        out = set()
        for r in self.spark.sql("SHOW PARTITIONS %s" % self.label(name)).collect():  # portability-ok: partition list
            kv = dict(p.split("=", 1) for p in r[0].split("/"))
            if level is None or kv.get("level") == level:
                out.add(kv.get("month") or kv.get("as_of"))
        return sorted(out)

    def append_log(self, rows):
        if rows:
            (self.spark.createDataFrame(rows, LOG_SCHEMA).coalesce(1)
             .write.mode("append").format("parquet").saveAsTable(self.label("run_log")))


class MemoryStore(object):
    """Same interface, in-memory (local tests and laptops without Hive). Not for the cluster."""

    def __init__(self, spark, count_rows=True):
        self.spark, self.count_rows, self.tables, self.logs = spark, count_rows, {}, []

    def label(self, name):
        return name

    def exists(self, name):
        return name in self.tables

    def read(self, name):
        if name not in self.tables:
            raise KeyError("table %s was never written" % name)
        parts = list(self.tables[name][1].values())
        cols = parts[0].columns
        return reduce(lambda a, b: a.unionByName(b), [p.select(*cols) for p in parts])

    def write(self, df, name, partition_cols, part=None):
        """One checkpointed piece per partition value, so a write never re-materialises older partitions."""
        df = df.localCheckpoint(eager=True)
        pc, parts = self.tables.get(name, (partition_cols, {}))
        if parts and sorted(next(iter(parts.values())).columns) != sorted(df.columns):
            raise ContractError("schema of %s changed" % name)
        if not partition_cols:
            parts = {(): df}
        else:
            keys = [tuple(r) for r in df.select(*partition_cols).distinct().collect()]  # portability-ok: partition keys
            for key in keys:
                cond = reduce(operator.and_, [F.col(c) == v for c, v in zip(partition_cols, key)])
                parts[key] = df if len(keys) == 1 else df.where(cond).localCheckpoint(eager=True)
            if not keys:
                if part:
                    parts.pop(tuple(part[c] for c in partition_cols), None)
                if not parts:
                    parts[("__empty__",)] = df
        self.tables[name] = (partition_cols, parts)

    def checkpoint(self, df):
        return df.localCheckpoint(eager=True)

    def months_present(self, name, level=None):
        if name not in self.tables:
            return []
        df = self.read(name)
        if level is not None:
            df = df.where(F.col("level") == level)
        col = "month" if "month" in df.columns else "as_of"
        return sorted(r[0] for r in df.select(col).distinct().collect())  # portability-ok: partition list

    def append_log(self, rows):
        self.logs.extend(rows)


def _write(store, log, stage, df, name, pcols, part):
    store.write(df, name, pcols, part=part)
    kv = dict(part)
    if store.count_rows:
        q = store.read(name)
        for k, v in part.items():
            q = q.where(F.col(k) == v)
        kv["rows"] = q.count()
    log.info(stage, "table_written", table=store.label(name), **kv)


# --------------------------------------------------------------------------- expression helpers

def _div(a, b):
    return F.when(b > 0, a / b)


def _s(cond, val=None):
    return F.sum(F.when(cond, F.lit(1) if val is None else val).otherwise(0))


def _or(conds):
    return reduce(operator.or_, conds) if conds else F.lit(False)


def _akey(c):
    return F.when(c.isNotNull(), F.xxhash64(F.concat(F.lit("A|"), c)))


def _ekey(c):
    return F.when(c.isNotNull(), F.xxhash64(F.concat(F.lit("E|"), c)))


def _strip_regex(cfg):
    return cfg["values"]["account_strip_regex"]


def _norm_py(s, cfg):
    return re.sub(_strip_regex(cfg), "", str(s).strip()).upper()


def account_key(col, cfg):
    """The bigint key used for an account id column (normalised the same way as ingest)."""
    cfg = _merge(DEFAULTS, cfg)
    n = F.upper(F.regexp_replace(F.trim(col), _strip_regex(cfg), ""))
    return _akey(n)


# --------------------------------------------------------------------------- stage: ingest

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_ ]*$")


def _source(spark, cfg, month, source):
    inp = cfg["input"]
    if source is not None:
        df = source
    elif inp["table"]:
        df = spark.table(inp["table"])
    elif inp["path"]:
        df = spark.read.format(inp["format"]).load(inp["path"])
    else:
        raise ConfigError("input.table or input.path is required")
    if inp["month_filter"]:
        df = df.where(inp["month_filter"].format(**_month_tokens(month)))
    return df


def _canonical(src, cfg):
    cols = dict(cfg["columns"])
    unknown = sorted(set(cols) - set(CANON))
    if unknown:
        raise ConfigError("unknown canonical names %s; allowed %s" % (unknown, sorted(CANON)))
    missing = [c for c in REQUIRED if c not in cols]
    if missing:
        raise ConfigError("required columns not mapped: %s" % missing)
    exprs = []
    for c, s in cols.items():
        if s in src.columns:
            e = F.col("`%s`" % s)
        elif _IDENT.match(s):
            raise ConfigError("source column '%s' (for %s) not found; input has %s" % (s, c, src.columns))
        else:
            e = F.expr(s)
        exprs.append(e.cast(CANON[c]).alias(c))
    try:
        t = src.select(*exprs)
    except Exception as e:  # analysis error in a mapping expression
        raise ConfigError("column mapping failed: %s" % str(e).split("\n")[0])
    for c in CANON:
        if c not in cols:
            t = t.withColumn(c, F.lit(None).cast(CANON[c]))
    return t


def _normalise(t, cfg):
    v = cfg["values"]
    strip = _strip_regex(cfg)
    ph = sorted(set(_norm_py(p, cfg) for p in v["placeholder_accounts"]))

    def acct(c):
        n = F.upper(F.regexp_replace(F.trim(F.col(c)), strip, ""))
        return F.when(n.isNull() | n.isin(ph), F.lit(None).cast("string")).otherwise(n)

    def text(c):
        n = F.upper(F.trim(F.col(c)))
        return F.when(n == "", F.lit(None).cast("string")).otherwise(n)

    ttype = text("txn_type")
    if v["txn_type_map"]:
        pairs = [x for k, val in v["txn_type_map"].items() for x in (str(k).strip().upper(), str(val).strip().upper())]
        m = F.create_map(*[F.lit(x) for x in pairs])
        ttype = F.when(ttype.isNotNull(), F.coalesce(F.element_at(m, ttype), ttype))
    t = (t.withColumn("orig_acct", acct("orig_acct")).withColumn("bene_acct", acct("bene_acct"))
          .withColumn("orig_entity", F.when(F.trim("orig_entity") != "", F.trim("orig_entity")))
          .withColumn("bene_entity", F.when(F.trim("bene_entity") != "", F.trim("bene_entity")))
          .withColumn("orig_ctry", text("orig_ctry")).withColumn("bene_ctry", text("bene_ctry"))
          .withColumn("ccy", text("ccy")).withColumn("txn_type", ttype))
    if "amt_orig" not in cfg["columns"]:
        t = t.withColumn("amt_orig", F.col("amt_usd").cast(CANON["amt_orig"]))
    return t


TXN_COLS = ["txn_id", "txn_date", "day", "m_idx", "orig_acct", "bene_acct", "orig_key", "bene_key",
            "orig_entity", "bene_entity", "orig_party", "bene_party", "orig_internal", "bene_internal",
            "orig_ctry", "bene_ctry", "ccy", "amt_usd", "amt_orig", "txn_type", "cd", "is_xb", "is_cash", "month"]


def stage_ingest(spark, store, cfg, log, month, source=None):
    A = _m_idx(month)
    cl = cfg["cleaning"]
    if "amt_orig" not in cfg["columns"]:
        log.warn("ingest", "amt_orig_not_mapped", note="round-amount and attention features use amt_usd")
    if not cfg["input"]["month_filter"]:
        log.warn("ingest", "no_month_filter", month=month, note="each month scans the whole input")
    t = _normalise(_canonical(_source(spark, cfg, month, source), cfg), cfg)
    t = (t.withColumn("day", F.datediff(F.col("txn_date"), F.lit("1970-01-01").cast("date")))
          .withColumn("m_idx", F.year("txn_date") * 12 + F.month("txn_date") - 1))
    if not cfg["input"]["month_filter"]:
        t = t.where(F.col("m_idx") == A)
    t = (t.withColumn("orig_internal", F.col("orig_entity").isNotNull())
          .withColumn("bene_internal", F.col("bene_entity").isNotNull()))

    checks = [("null_date", F.col("txn_date").isNull()), ("null_amount", F.col("amt_usd").isNull()),
              ("no_account", F.col("orig_acct").isNull() & F.col("bene_acct").isNull())]
    if cl["drop_negative"]:
        checks.append(("negative_amount", F.col("amt_usd") < 0))
    if cl["drop_zero"]:
        checks.append(("zero_amount", F.col("amt_usd") == 0))
    if cl["drop_same_account"]:
        checks.append(("same_account", F.col("orig_acct") == F.col("bene_acct")))
    if cl["dedupe"] == "internal_debit_only":
        if "cd" not in cfg["columns"]:
            raise ConfigError("cleaning.dedupe=internal_debit_only needs columns.cd")
        credit = F.upper(F.trim("cd")).isin([str(x).upper() for x in cfg["values"]["credit_values"]])
        checks.append(("credit_leg_internal", credit & F.col("orig_internal") & F.col("bene_internal")))
    if cl["dedupe"] == "txn_id" and "txn_id" not in cfg["columns"]:
        raise ConfigError("cleaning.dedupe=txn_id needs columns.txn_id")
    drop = F.coalesce(_or([F.coalesce(c, F.lit(False)) for _, c in checks]), F.lit(False))
    q = t.agg(F.count(F.lit(1)).alias("rows_read"),
              _s(drop).alias("rows_dropped"),
              _s(F.col("m_idx") != A).alias("date_outside_month"),
              _s(F.col("txn_id").isNull()).alias("null_txn_id"),
              *[_s(F.coalesce(c, F.lit(False))).alias(n) for n, c in checks]).first().asDict()
    log.info("ingest", "input_checks", month=month, **q)
    if q["rows_read"] == 0:
        log.warn("ingest", "empty_month", month=month)
    if q["date_outside_month"]:
        log.warn("ingest", "dates_outside_partition", month=month, rows=q["date_outside_month"])
    t = t.where(~drop)
    if cl["dedupe"] == "txn_id":
        t = t.where(F.col("txn_id").isNotNull()).dropDuplicates(["txn_id"]).unionByName(
            t.where(F.col("txn_id").isNull()))

    cash = [str(x).strip().upper() for x in cfg["values"]["cash_types"]]
    t = (t.withColumn("orig_key", _akey(F.col("orig_acct"))).withColumn("bene_key", _akey(F.col("bene_acct")))
          .withColumn("orig_party", F.coalesce(_ekey(F.col("orig_entity")), F.col("orig_key")))
          .withColumn("bene_party", F.coalesce(_ekey(F.col("bene_entity")), F.col("bene_key")))
          .withColumn("is_xb", F.coalesce(F.col("orig_ctry") != F.col("bene_ctry"), F.lit(False)))
          .withColumn("is_cash", F.coalesce(F.col("txn_type").isin(cash), F.lit(False))))
    sm = cfg["sample"]
    if sm["mode"] == "account_hash":
        s = int(sm["per_mille"])
        t = t.where(F.coalesce(F.expr("pmod(orig_party, 1000) < %d" % s), F.lit(False))
                    | F.coalesce(F.expr("pmod(bene_party, 1000) < %d" % s), F.lit(False)))
    _write(store, log, "ingest", t.withColumn("month", F.lit(month)).select(*TXN_COLS), "txn", ["month"],
           {"month": month})
    t = store.read("txn").where(F.col("month") == month)

    # account directory: key -> readable id, party, first/last day. Collisions are checked here.
    def side(p):
        return t.select(F.col(p + "_key").alias("acct_key"), F.col(p + "_acct").alias("acct_id"),
                        F.col(p + "_party").alias("party_key"), F.col(p + "_entity").alias("entity_id"),
                        F.col(p + "_internal").alias("is_internal"), "day")
    sides = side("orig").unionByName(side("bene")).where(F.col("acct_key").isNotNull())
    d = sides.groupBy("acct_key").agg(
        F.min("acct_id").alias("acct_id"), (F.min("acct_id") != F.max("acct_id")).alias("id_collision"),
        F.min("party_key").alias("party_key"), (F.min("party_key") != F.max("party_key")).alias("party_changed"),
        F.min("entity_id").alias("entity_id"), (F.max(F.col("is_internal").cast("int")) > 0).alias("is_internal"),
        F.min("day").alias("first_day"), F.max("day").alias("last_day"))
    _write(store, log, "ingest", d.withColumn("month", F.lit(month)), "directory", ["month"], {"month": month})
    d = store.read("directory").where(F.col("month") == month)
    dq = d.agg(F.count(F.lit(1)).alias("accounts"), _s(F.col("is_internal")).alias("internal_accounts"),
               _s(F.col("id_collision")).alias("key_collisions"),
               _s(F.col("party_changed")).alias("accounts_with_several_parties")).first().asDict()
    pc = (sides.where(F.col("entity_id").isNotNull()).groupBy("party_key")
          .agg((F.min("entity_id") != F.max("entity_id")).alias("c")).where("c").count())
    log.info("ingest", "directory_checks", month=month, party_key_collisions=pc, **dq)
    if dq["key_collisions"] or pc:
        log.error("ingest", "key_collision", month=month, accounts=dq["key_collisions"], parties=pc)
        if cfg["run"]["fail_on_key_collision"]:
            raise ContractError("64-bit key collision in month %s; see directory.id_collision" % month)
    if dq["accounts_with_several_parties"]:
        log.warn("ingest", "account_party_changed", month=month, accounts=dq["accounts_with_several_parties"])

    _write(store, log, "ingest", _legs(t, cfg).withColumn("month", F.lit(month)), "legs", ["month"],
           {"month": month})


def _legs(t, cfg):
    """One row per account side of each transaction (cash rows have one side)."""
    f = cfg["features"]
    common = ["txn_id", "day", "m_idx", "ccy", "amt_usd", "amt_orig", "txn_type", "is_xb", "is_cash"]

    def side(own, other, d):
        return t.where(F.col(own + "_party").isNotNull()).select(
            F.lit(d).alias("dir"),
            F.col(own + "_key").alias("acct"), F.col(own + "_party").alias("party"),
            F.col(other + "_key").alias("cp_acct"), F.col(other + "_party").alias("cp_party"),
            F.col(own + "_ctry").alias("own_ctry"), F.col(other + "_ctry").alias("cp_ctry"),
            F.col(own + "_internal").alias("own_internal"), F.col(other + "_internal").alias("cp_internal"),
            *common)

    legs = side("orig", "bene", "O").unionByName(side("bene", "orig", "I"))
    a = F.col("amt_orig")
    attn = _or([(a >= F.lit(float(x) * f["attention_band"])) & (a < F.lit(float(x))) for x in f["attention_amounts"]])
    hr = [str(c).strip().upper() for c in f["high_risk_countries"]]
    out_side = F.col("dir") == "O"
    return (legs
            .withColumn("is_round1k", (a >= 1000) & (F.expr("pmod(amt_orig, 1000)") == 0))
            .withColumn("is_round100", (a >= 100) & (F.expr("pmod(amt_orig, 100)") == 0))
            .withColumn("is_attn", attn)
            .withColumn("cp_hr", F.coalesce(F.col("cp_ctry").isin(hr), F.lit(False)) if hr else F.lit(False))
            .withColumn("amt_bin", F.when(F.col("amt_usd") >= 1, F.least(F.lit(11), F.floor(F.log10("amt_usd") * 2)))
                        .otherwise(F.lit(0)).cast("int"))
            .withColumn("first_digit", F.regexp_extract(a.cast("string"), "[1-9]", 0).cast("int"))
            .withColumn("corr_o", F.coalesce(F.when(out_side, F.col("own_ctry")).otherwise(F.col("cp_ctry")), F.lit("??")))
            .withColumn("corr_b", F.coalesce(F.when(out_side, F.col("cp_ctry")).otherwise(F.col("own_ctry")), F.lit("??")))
            .withColumn("self_acct", F.coalesce(F.col("acct") == F.col("cp_acct"), F.lit(False)))
            .withColumn("self_party", F.coalesce(F.col("party") == F.col("cp_party"), F.lit(False))))


# --------------------------------------------------------------------------- stage: base

LEVEL_COLS = {"account": ("acct", "cp_acct", "self_acct"), "party": ("party", "cp_party", "self_party")}

AM_COLS = (["n_in", "n_out", "v_in", "v_out", "v2_in", "v2_out", "lv_in", "lv2_in", "lv_out", "lv2_out",
            "max_in", "max_out", "n_cash_in", "n_cash_out", "v_cash_in", "v_cash_out",
            "n_xb_in", "n_xb_out", "v_xb_in", "v_xb_out", "v_hr_in", "v_hr_out",
            "n_attn_in", "n_attn_out", "n_round1k_in", "n_round1k_out", "n_round100", "n_self", "v_self",
            "v_rare_in", "v_rare_out", "v_rarity_in", "v_rarity_out", "v_known_in", "v_known_out"]
           + ["lb%d" % b for b in range(12)] + ["fd%d" % d for d in range(1, 10)])


def _am_exprs():
    amt = F.col("amt_usd")
    la = F.log10(amt + 1)
    selfc = F.col("is_self")
    I = (F.col("dir") == "I") & ~selfc
    O = (F.col("dir") == "O") & ~selfc
    cash, xb, hr = F.col("is_cash"), F.col("is_xb"), F.col("cp_hr")
    rare = F.coalesce(F.col("rare"), F.lit(False))
    known = F.col("rarity").isNotNull()
    rarity = F.coalesce(F.col("rarity"), F.lit(0.0))
    ex = {
        "n_in": _s(I), "n_out": _s(O), "v_in": _s(I, amt), "v_out": _s(O, amt),
        "v2_in": _s(I, amt * amt), "v2_out": _s(O, amt * amt),
        "lv_in": _s(I, la), "lv2_in": _s(I, la * la), "lv_out": _s(O, la), "lv2_out": _s(O, la * la),
        "max_in": F.max(F.when(I, amt)), "max_out": F.max(F.when(O, amt)),
        "n_cash_in": _s(I & cash), "n_cash_out": _s(O & cash),
        "v_cash_in": _s(I & cash, amt), "v_cash_out": _s(O & cash, amt),
        "n_xb_in": _s(I & xb), "n_xb_out": _s(O & xb), "v_xb_in": _s(I & xb, amt), "v_xb_out": _s(O & xb, amt),
        "v_hr_in": _s(I & hr, amt), "v_hr_out": _s(O & hr, amt),
        "n_attn_in": _s(I & F.col("is_attn")), "n_attn_out": _s(O & F.col("is_attn")),
        "n_round1k_in": _s(I & F.col("is_round1k")), "n_round1k_out": _s(O & F.col("is_round1k")),
        "n_round100": _s(~selfc & F.col("is_round100")),
        "n_self": _s(selfc & (F.col("dir") == "O")), "v_self": _s(selfc & (F.col("dir") == "O"), amt),
        "v_rare_in": _s(I & rare, amt), "v_rare_out": _s(O & rare, amt),
        "v_rarity_in": _s(I & known, amt * rarity), "v_rarity_out": _s(O & known, amt * rarity),
        "v_known_in": _s(I & known, amt), "v_known_out": _s(O & known, amt),
    }
    for b in range(12):
        ex["lb%d" % b] = _s(~selfc & (F.col("amt_bin") == b))
    for d in range(1, 10):
        ex["fd%d" % d] = _s(~selfc & (F.col("first_digit") == d))
    return [ex[c].alias(c) for c in AM_COLS]


def stage_base(spark, store, cfg, log, month, source=None):
    f = cfg["features"]
    if cfg["sample"]["mode"] == "account_hash":
        log.warn("base", "sample_outputs_not_valid", month=month,
                 columns=",".join(SAMPLE_NOT_VALID["base"]),
                 note="corridor counts see only sampled parties; rare_corridor_max_txns over-fires on a sample")
    t = store.read("txn").where(F.col("month") == month)
    corr = (t.groupBy(F.coalesce("orig_ctry", F.lit("??")).alias("ctry_o"),
                      F.coalesce("bene_ctry", F.lit("??")).alias("ctry_b"),
                      F.coalesce("txn_type", F.lit("??")).alias("txn_type"))
             .agg(F.count(F.lit(1)).alias("n"), F.sum("amt_usd").alias("v")))
    _write(store, log, "base", corr.withColumn("month", F.lit(month)), "corridor", ["month"], {"month": month})

    # corridor rarity over the trailing 12 loaded months (population-level, broadcast: <= countries^2 rows).
    # AML-38: scale rare_corridor_max_txns by months_loaded / 12 during ramp-up so early months are not compared
    # against a 12-month count threshold.
    win12 = _months_back(month, 12)
    present_corr = set(store.months_present("corridor"))
    nc = max(1, sum(1 for m in win12 if m in present_corr))
    eff_rare_max = float(f["rare_corridor_max_txns"]) * (nc / 12.0)
    if nc < 12:
        log.info("base", "corridor_ramp_scaled", month=month, months_loaded=nc,
                 threshold_12m=int(f["rare_corridor_max_txns"]), effective_threshold=round(eff_rare_max, 2),
                 note="rare_corridor_max_txns scaled by months_loaded/12")
    c12 = (store.read("corridor").where(F.col("month").isin(win12))
           .groupBy("ctry_o", "ctry_b").agg(F.sum("n").alias("n")))
    total = c12.agg(F.sum("n")).first()[0] or 1
    rar = (c12.where((F.col("ctry_o") != "??") & (F.col("ctry_b") != "??"))
           .select(F.col("ctry_o").alias("corr_o"), F.col("ctry_b").alias("corr_b"),
                   (-F.log10(F.col("n") / F.lit(float(total)))).alias("rarity"),
                   (F.col("n") < F.lit(eff_rare_max)).alias("rare")))
    legs = store.read("legs").where(F.col("month") == month).join(F.broadcast(rar), ["corr_o", "corr_b"], "left")

    for level in cfg["levels"]:
        node, cp, selfc = LEVEL_COLS[level]
        L = (legs.where(F.col(node).isNotNull())
             .select(F.col(node).alias("node"), F.col(cp).alias("cp"), F.col(selfc).alias("is_self"),
                     "dir", "day", "m_idx", "amt_usd", "ccy", "txn_type", "own_ctry", "cp_ctry", "is_cash", "is_xb",
                     "cp_hr", "is_attn", "is_round1k", "is_round100", "amt_bin", "first_digit", "rarity", "rare"))
        part = {"level": level, "month": month}
        tag = lambda df: df.withColumn("level", F.lit(level)).withColumn("month", F.lit(month))
        pc = ["level", "month"]

        _write(store, log, "base", tag(L.groupBy("node", "m_idx").agg(*_am_exprs())), "am", pc, part)

        Lf = L.where(~F.col("is_self"))
        I, O = F.col("dir") == "I", F.col("dir") == "O"
        amt = F.col("amt_usd")
        ad = Lf.groupBy("node", "day", "m_idx").agg(
            F.count(F.lit(1)).alias("n_d"), _s(I, amt).alias("in_d"), _s(O, amt).alias("out_d"),
            _s(I & F.col("is_cash"), amt).alias("cash_in_d"), _s(O & F.col("is_cash"), amt).alias("cash_out_d"),
            _s(O & F.col("is_xb"), amt).alias("xb_out_d"), F.max(F.when(I & F.col("is_cash"), amt)).alias("max_cash_in_d"))
        _write(store, log, "base", tag(ad), "ad", pc, part)

        out = Lf.where(O & F.col("cp").isNotNull())
        pm = out.groupBy(F.col("node").alias("src"), F.col("cp").alias("dst"), "m_idx").agg(
            F.count(F.lit(1)).alias("n"), F.sum(amt).alias("v"), F.sum(amt * amt).alias("v2"),
            F.min("day").alias("d0"), F.max("day").alias("d1"))
        _write(store, log, "base", tag(pm), "pm", pc, part)
        pdy = out.groupBy(F.col("node").alias("src"), F.col("cp").alias("dst"), "day", "m_idx").agg(
            F.count(F.lit(1)).alias("n"), F.sum(amt).alias("v"))
        _write(store, log, "base", tag(pdy), "pd", pc, part)

        kv = F.explode(F.array(
            F.struct(F.when(O, F.lit("co")).otherwise(F.lit("ci")).alias("k"), F.coalesce("cp_ctry", F.lit("??")).alias("a")),
            F.struct(F.lit("oc").alias("k"), F.coalesce("own_ctry", F.lit("??")).alias("a")),
            F.struct(F.lit("cy").alias("k"), F.coalesce("ccy", F.lit("??")).alias("a")),
            F.struct(F.lit("ty").alias("k"), F.coalesce("txn_type", F.lit("??")).alias("a"))))
        attr = (Lf.select("node", "m_idx", "amt_usd", kv.alias("x"))
                .groupBy("node", "m_idx", F.col("x.k").alias("k"), F.col("x.a").alias("a"))
                .agg(F.count(F.lit(1)).alias("n"), F.sum("amt_usd").alias("v")))
        _write(store, log, "base", tag(attr), "attr", pc, part)


# --------------------------------------------------------------------------- stage: snapshot

WINDOWED = ["n_in", "n_out", "v_in", "v_out", "v_cash_in", "v_xb_out"]
ZCOLS = ["v_in", "v_out", "n_in", "n_out", "v_cash_in", "v_xb_out"]


def _z(c):
    m = F.col(c + "__bm")
    var = F.greatest(F.col(c + "__bs") - m * m, F.lit(0.0))
    return (F.col(c + "__1") - m) / F.greatest(F.sqrt(var), m * 0.1, F.lit(1.0))


def _cv(v, v2, n):
    v, v2, n = F.col(v), F.col(v2), F.col(n)
    mean = v / n
    return F.when((n > 1) & (v > 0), F.sqrt(F.greatest(v2 / n - mean * mean, F.lit(0.0))) / mean)


def _sd(lv, lv2, n):
    lv, lv2, n = F.col(lv), F.col(lv2), F.col(n)
    return F.when(n > 1, F.sqrt(F.greatest(lv2 / n - (lv / n) * (lv / n), F.lit(0.0))))


def _check_inputs(store, log, stage, name, level, months, cfg):
    start = _m_idx(cfg["months"]["start"])
    present = set(store.months_present(name, level))
    missing = [m for m in months if m not in present and _m_idx(m) >= start]
    if missing:
        log.warn(stage, "missing_input_months", table=name, level=level, months=",".join(missing))


def stage_snapshot(spark, store, cfg, log, level, asof):
    f = cfg["features"]
    A = _m_idx(asof)
    B, H = int(f["baseline_months"]), max(int(f["history_months"]), 13)
    hist, win = _months_back(asof, H), _months_back(asof, 12)
    start_idx = _m_idx(cfg["months"]["start"])
    first_day_a, end_day = _month_days(asof)
    start_day = _month_days(cfg["months"]["start"])[0]
    censored_new = (A - start_idx) < 3          # "new counterparty/country" needs some history
    lvl = F.col("level") == level
    _check_inputs(store, log, "snapshot", "am", level, win, cfg)
    if A - start_idx + 1 < 12:
        log.warn("snapshot", "partial_history", level=level, as_of=asof, months=A - start_idx + 1)

    # AML-37: the baseline mean and mean square divide by the baseline months actually present (not by a fixed B);
    # with fewer than min_baseline_months they are null, so z-scores, lifts and the spike flags stay empty.
    present = set(store.months_present("am", level))
    nb = sum(1 for k in range(1, B + 1) if _month(A - k) in present)
    min_b = int(f["min_baseline_months"])
    if nb < B:
        (log.warn if nb < min_b else log.info)(
            "snapshot", "short_baseline", level=level, as_of=asof, baseline_months=nb, wanted=B, minimum=min_b,
            note="z-scores and lifts are null" if nb < min_b else "baseline averaged over the months present")

    am = (store.read("am").where(lvl & F.col("month").isin(hist))
          .groupBy("node", "m_idx")
          .agg(*[(F.max(c) if c.startswith("max_") else F.sum(c)).alias(c) for c in AM_COLS])
          .where(F.col("m_idx") <= A))
    lag = F.lit(A) - F.col("m_idx")

    def inw(n):
        return (lag >= 0) & (lag < n)

    base = (lag >= 1) & (lag <= B)

    def ws(c, cond):
        return F.sum(F.when(cond, F.col(c)).otherwise(0))

    act = (F.col("n_in") + F.col("n_out") + F.col("n_self")) > 0
    aggs = [ws(c, inw(12)).alias(c + "__12") for c in AM_COLS if not c.startswith("max_")]
    aggs += [F.max(F.when(inw(12), F.col(c))).alias(c + "__12") for c in ("max_in", "max_out")]
    for c in WINDOWED:
        aggs += [ws(c, inw(1)).alias(c + "__1"), ws(c, inw(3)).alias(c + "__3")]
    for c in ZCOLS:
        if nb >= min_b:
            aggs += [(ws(c, base) / nb).alias(c + "__bm"),
                     (F.sum(F.when(base, F.col(c) * F.col(c)).otherwise(0)) / nb).alias(c + "__bs")]
        else:
            aggs += [F.lit(None).cast("double").alias(c + "__bm"), F.lit(None).cast("double").alias(c + "__bs")]
    aggs.append(F.sum(F.when(inw(12) & act, 1).otherwise(0)).alias("months_active__12"))
    g = am.groupBy("node").agg(*aggs).where((F.col("n_in__12") + F.col("n_out__12") + F.col("n_self__12")) > 0)

    fd_tot = reduce(operator.add, [F.col("fd%d__12" % d) for d in range(1, 10)])
    benford = reduce(operator.add, [F.abs(F.col("fd%d__12" % d) / fd_tot - math.log10(1 + 1.0 / d))
                                    for d in range(1, 10)]) / 9
    lb_tot = reduce(operator.add, [F.col("lb%d__12" % b) for b in range(12)])
    lb_p = [F.col("lb%d__12" % b) / lb_tot for b in range(12)]
    lb_h = reduce(operator.add, [F.when(p > 0, -p * F.log(p)).otherwise(0.0) for p in lb_p])
    c = F.col
    snap = g.select(
        "node",
        *[c("%s__%d" % (k, n)).alias("flow_%s_%dm" % (k, n)) for k in ("n_in", "n_out", "v_in", "v_out")
          for n in (1, 3, 12)],
        (c("v_in__12") - c("v_out__12")).alias("flow_net_12m"),
        _div(F.least("v_in__12", "v_out__12"), F.greatest("v_in__12", "v_out__12")).alias("flow_passthru_12m"),
        _div(F.least("v_in__3", "v_out__3"), F.greatest("v_in__3", "v_out__3")).alias("flow_passthru_3m"),
        c("max_in__12").alias("flow_max_in_12m"), c("max_out__12").alias("flow_max_out_12m"),
        _div(_div(c("v_out__12"), c("n_out__12")), _div(c("v_in__12"), c("n_in__12"))).alias("flow_size_ratio_out_in_12m"),
        _z("v_in").alias("flow_z_v_in_1m"), _z("v_out").alias("flow_z_v_out_1m"),
        _z("n_in").alias("flow_z_n_in_1m"), _z("n_out").alias("flow_z_n_out_1m"),
        (c("v_in__1") / (c("v_in__bm") + 1)).alias("flow_lift_v_in_1m"),
        (c("v_out__1") / (c("v_out__bm") + 1)).alias("flow_lift_v_out_1m"),
        _div(c("v_in__12"), c("n_in__12")).alias("amt_mean_in_12m"),
        _div(c("v_out__12"), c("n_out__12")).alias("amt_mean_out_12m"),
        _cv("v_in__12", "v2_in__12", "n_in__12").alias("amt_cv_in_12m"),
        _cv("v_out__12", "v2_out__12", "n_out__12").alias("amt_cv_out_12m"),
        _sd("lv_in__12", "lv2_in__12", "n_in__12").alias("amt_logsd_in_12m"),
        _sd("lv_out__12", "lv2_out__12", "n_out__12").alias("amt_logsd_out_12m"),
        _div(c("n_attn_in__12") + c("n_attn_out__12"), c("n_in__12") + c("n_out__12")).alias("amt_attn_share_12m"),
        _div(c("n_attn_in__12"), c("n_in__12")).alias("amt_attn_share_in_12m"),
        _div(c("n_attn_out__12"), c("n_out__12")).alias("amt_attn_share_out_12m"),
        _div(c("n_round1k_in__12"), c("n_in__12")).alias("amt_round1k_share_in_12m"),
        _div(c("n_round1k_out__12"), c("n_out__12")).alias("amt_round1k_share_out_12m"),
        _div(c("n_round100__12"), c("n_in__12") + c("n_out__12")).alias("amt_round100_share_12m"),
        F.when(fd_tot >= int(f["benford_min_n"]), benford).alias("amt_benford_mad_12m"),
        F.when(lb_tot > 0, lb_h).alias("amt_bin_entropy_12m"),
        F.when(lb_tot > 0, F.greatest(*lb_p)).alias("amt_bin_top_share_12m"),
        c("v_cash_in__1").alias("cash_v_in_1m"), c("v_cash_in__3").alias("cash_v_in_3m"),
        c("v_cash_in__12").alias("cash_v_in_12m"), c("v_cash_out__12").alias("cash_v_out_12m"),
        c("n_cash_in__12").alias("cash_n_in_12m"), c("n_cash_out__12").alias("cash_n_out_12m"),
        _div(c("v_cash_in__12"), c("v_in__12")).alias("cash_share_in_12m"),
        _div(c("v_cash_out__12"), c("v_out__12")).alias("cash_share_out_12m"),
        _div(c("v_cash_in__12"), c("n_cash_in__12")).alias("cash_mean_in_12m"),
        _z("v_cash_in").alias("cash_z_v_in_1m"),
        c("v_xb_in__12").alias("geo_xb_v_in_12m"), c("v_xb_out__12").alias("geo_xb_v_out_12m"),
        c("v_xb_out__1").alias("geo_xb_v_out_1m"),
        _div(c("v_xb_in__12"), c("v_in__12")).alias("geo_xb_share_in_12m"),
        _div(c("v_xb_out__12"), c("v_out__12")).alias("geo_xb_share_out_12m"),
        _z("v_xb_out").alias("geo_z_v_xb_out_1m"),
        _div(c("v_hr_in__12"), c("v_in__12")).alias("geo_hr_share_in_12m"),
        _div(c("v_hr_out__12"), c("v_out__12")).alias("geo_hr_share_out_12m"),
        _div(c("v_rare_in__12"), c("v_in__12")).alias("geo_rare_share_in_12m"),
        _div(c("v_rare_out__12"), c("v_out__12")).alias("geo_rare_share_out_12m"),
        _div(c("v_rarity_in__12"), c("v_known_in__12")).alias("geo_rarity_mean_in_12m"),
        _div(c("v_rarity_out__12"), c("v_known_out__12")).alias("geo_rarity_mean_out_12m"),
        c("n_self__12").alias("self_n_12m"), c("v_self__12").alias("self_v_12m"),
        _div(c("v_self__12"), c("v_self__12") + c("v_out__12")).alias("self_share_12m"),
        c("months_active__12").alias("time_months_active_12m"),
    )

    # dormancy: idle months before this month (partition = one node, <= history_months rows)
    wn = Window.partitionBy("node").orderBy("m_idx")
    gaps = (am.where(act).select("node", "m_idx")
            .withColumn("idle", F.col("m_idx") - F.lag("m_idx").over(wn) - 1))
    dorm = gaps.groupBy("node").agg(
        F.max("idle").alias("time_max_idle_hist"),
        F.max(F.when(F.col("m_idx") == A, F.col("idle"))).alias("time_idle_before_1m"))

    # account-day: at most one row per node per day, so node windows cannot blow up on hubs
    ad = (store.read("ad").where(lvl & F.col("month").isin(win))
          .where((F.col("day") >= _month_days(win[0])[0]) & (F.col("day") <= end_day))
          .groupBy("node", "day").agg(*[F.sum(x).alias(x) for x in
                                        ("n_d", "in_d", "out_d", "cash_in_d", "cash_out_d", "xb_out_d")],
                                      F.max("max_cash_in_d").alias("max_cash_in_d")))
    rd, xd, cw = int(f["rapid_days"]), int(f["cash_xb_days"]), int(f["cash_window_days"])
    attention = float(min(f["attention_amounts"])) if f["attention_amounts"] else float("inf")
    wd = Window.partitionBy("node").orderBy("day")
    ad = (ad.withColumn("out_fwd", F.sum("out_d").over(wd.rangeBetween(0, rd)))
            .withColumn("xb_fwd", F.sum("xb_out_d").over(wd.rangeBetween(0, xd)))
            .withColumn("cash_bk", F.sum("cash_in_d").over(wd.rangeBetween(-(cw - 1), 0)))
            .withColumn("cashmax_bk", F.max("max_cash_in_d").over(wd.rangeBetween(-(cw - 1), 0))))
    ok_r, ok_x = F.col("day") <= end_day - rd, F.col("day") <= end_day - xd
    adf = ad.groupBy("node").agg(
        F.count(F.lit(1)).alias("time_active_days_12m"),
        F.max("n_d").alias("time_max_txn_day_12m"),
        (F.max("n_d") / F.avg("n_d")).alias("time_burst_ratio_12m"),
        _div(F.sum(F.when(ok_r, F.least("in_d", "out_fwd")).otherwise(0)),
             F.sum(F.when(ok_r, F.col("in_d")).otherwise(0))).alias("speed_rapid_share_12m"),
        _div(F.sum(F.least("in_d", "out_d")), F.sum("in_d")).alias("speed_same_day_share_12m"),
        _div(F.sum(F.when(ok_x, F.least("cash_in_d", "xb_fwd")).otherwise(0)),
             F.sum(F.when(ok_x, F.col("cash_in_d")).otherwise(0))).alias("cash_then_xb_share_12m"),
        _s((F.col("cash_in_d") > 0) & (F.col("cash_bk") >= attention) & (F.col("cashmax_bk") < attention))
        .alias("cash_split_days_12m"),
        F.max("cash_bk").alias("cash_max_7d_12m"))

    # counterparties (pair-month table)
    pm = (store.read("pm").where(lvl & F.col("month").isin(hist))
          .groupBy("src", "dst", "m_idx").agg(F.sum("n").alias("n"), F.sum("v").alias("v"), F.sum("v2").alias("v2"))
          .where(F.col("m_idx") <= A))
    p12 = (pm.where(F.col("m_idx") > A - 12).groupBy("src", "dst")
           .agg(F.sum("n").alias("n"), F.sum("v").alias("v"), F.sum("v2").alias("v2"),
                F.count(F.lit(1)).alias("months")))
    p12 = store.checkpoint(p12)
    first = pm.groupBy("src", "dst").agg(F.min("m_idx").alias("first_m"))
    cur = (pm.where(F.col("m_idx") == A).join(first, ["src", "dst"])
           .withColumn("new", F.col("first_m") == A))
    reg_m, reg_cv = int(f["regular_min_months"]), float(f["regular_max_cv"])

    def side(me, other, sfx):
        x = p12.select(F.col(me).alias("node"), F.col(other).alias("cp"), "n", "v", "v2", "months")
        mean = F.col("v") / F.col("n")
        cv = F.sqrt(F.greatest(F.col("v2") / F.col("n") - mean * mean, F.lit(0.0))) / mean
        ls = F.col("months") >= reg_m
        return x.groupBy("node").agg(
            F.count(F.lit(1)).alias("cp_n_%s_12m" % sfx),
            _div(F.sum(F.col("v") * F.col("v")), F.sum("v") * F.sum("v")).alias("cp_hhi_%s_12m" % sfx),
            _div(F.max("v"), F.sum("v")).alias("cp_top1_share_%s_12m" % sfx),
            F.max_by("cp", "v").alias("cp_top_%s_12m" % sfx),
            (_s(F.col("n") == 1) / F.count(F.lit(1))).alias("cp_oneoff_share_%s_12m" % sfx),
            F.sum("v").alias("_cpv_%s" % sfx),
            _s(ls, F.col("v")).alias("_lsv_%s" % sfx),
            _s(ls & (cv <= reg_cv), F.col("v")).alias("_regv_%s" % sfx))

    def newside(me, sfx):
        x = cur.withColumnRenamed(me, "node")
        return x.groupBy("node").agg(
            F.count(F.lit(1)).alias("cp_n_%s_1m" % sfx),
            _s(F.col("new")).alias("cp_new_n_%s_1m" % sfx),
            _div(_s(F.col("new"), F.col("v")), F.sum("v")).alias("cp_new_v_share_%s_1m" % sfx))

    und = p12.select(F.least("src", "dst").alias("a"), F.greatest("src", "dst").alias("b"),
                     (F.col("src") < F.col("dst")).alias("fwd"), "v")
    rec = (und.groupBy("a", "b").agg(_s(F.col("fwd"), F.col("v")).alias("v_ab"), _s(~F.col("fwd"), F.col("v")).alias("v_ba"))
           .where((F.col("v_ab") > 0) & (F.col("v_ba") > 0))
           .withColumn("rv", F.least("v_ab", "v_ba"))
           .withColumn("ratio", F.col("rv") / F.greatest("v_ab", "v_ba")))
    rec = (rec.select(F.col("a").alias("node"), "rv", "ratio").unionByName(rec.select(F.col("b").alias("node"), "rv", "ratio"))
           .groupBy("node").agg(_s(F.col("ratio") >= float(f["recip_min_ratio"])).alias("cp_recip_n_12m"),
                                F.sum("rv").alias("cp_recip_v_12m")))

    # countries, currencies, types (attribute-month table)
    at = (store.read("attr").where(lvl & F.col("month").isin(hist))
          .groupBy("node", "m_idx", "k", "a").agg(F.sum("n").alias("n"), F.sum("v").alias("v"))
          .where(F.col("m_idx") <= A))
    a12 = at.where(F.col("m_idx") > A - 12).groupBy("node", "k", "a").agg(F.sum("n").alias("n"), F.sum("v").alias("v"))
    a12 = store.checkpoint(a12)
    known = F.col("a") != "??"
    k = F.col("k")
    af = a12.groupBy("node").agg(
        _s((k == "co") & known).alias("geo_n_cty_out_12m"), _s((k == "ci") & known).alias("geo_n_cty_in_12m"),
        _s((k == "cy") & known).alias("ccy_n_12m"), _s((k == "ty") & known).alias("type_n_12m"),
        _s(k == "ty", F.col("v")).alias("_tyv"),
        _s((k == "ty") & (F.col("v") > 0), F.col("v") * F.log(F.col("v"))).alias("_tyvlv"))
    home = a12.where((k == "oc") & known).groupBy("node").agg(F.max_by("a", "n").alias("geo_home_cty"))
    rt = (a12.where(k.isin("co", "ci") & known).groupBy("node", "a")
          .agg(_s(k == "co", F.col("v")).alias("vo"), _s(k == "ci", F.col("v")).alias("vi"))
          .join(home, "node", "left").where(F.col("geo_home_cty").isNull() | (F.col("a") != F.col("geo_home_cty")))
          .groupBy("node").agg(F.sum(F.least("vo", "vi")).alias("_rtv"), F.sum("vo").alias("_fov")))
    newc = (at.where(k.isin("co", "ci") & known).groupBy("node", "a").agg(F.min("m_idx").alias("fm"))
            .where(F.col("fm") == A).groupBy("node").agg(F.count(F.lit(1)).alias("geo_new_cty_1m")))

    # directory: first seen across all loaded months, internal flag, number of accounts
    d = store.read("directory").where(F.col("month") <= asof)
    key = "acct_key" if level == "account" else "party_key"
    dn = d.groupBy(F.col(key).alias("node")).agg(
        F.min("first_day").alias("time_first_day"),
        (F.max(F.col("is_internal").cast("int")) > 0).alias("node_internal"),
        F.countDistinct("acct_key").alias("node_n_accounts"),
        F.min("party_key").alias("_pk"))

    out = snap
    am_g, dn_g = am, dn
    if cfg["sample"]["mode"] == "account_hash" and (f["shell_like"] or f["peer_group"]):
        # AML-37: parties outside the sample are only stubs (their transactions with sampled parties), so peer groups
        # and shell-like cohorts are built from sampled parties alone; their counts are counts within the sample.
        keep = dn.where(F.expr("pmod(coalesce(_pk, node), 1000) < %d" % int(cfg["sample"]["per_mille"]))).select("node")
        keep = store.checkpoint(keep)
        am_g, dn_g = am.join(keep, "node", "left_semi"), dn.join(keep, "node", "left_semi")
        log.info("snapshot", "sample_network_groups", level=level, as_of=asof, parties=keep.count(),
                 note="peer groups and shell-like cohorts use sampled parties only; cohort counts are within the sample")
    groups = _shell_like(store, log, cfg, level, asof, am_g, dn_g) if f["shell_like"] else []
    if f["peer_group"]:   # AML-27
        groups.append(_peer_group(store, log, cfg, level, asof, am_g, dn_g))
    for part in (dorm, adf, side("src", "dst", "out"), side("dst", "src", "in"), newside("src", "out"),
                 newside("dst", "in"), rec, af, home, rt, newc, dn, *groups):
        out = out.join(part, "node", "left")
    zero = ["cp_n_out_12m", "cp_n_in_12m", "cp_recip_n_12m", "cp_recip_v_12m", "cp_n_out_1m", "cp_n_in_1m",
            "cp_new_n_out_1m", "cp_new_n_in_1m", "geo_n_cty_out_12m", "geo_n_cty_in_12m", "ccy_n_12m",
            "type_n_12m", "geo_new_cty_1m", "time_active_days_12m", "cash_split_days_12m"]
    for z in zero:
        out = out.withColumn(z, F.coalesce(F.col(z), F.lit(0)))
    nulls_if_censored = ["cp_new_n_out_1m", "cp_new_n_in_1m", "cp_new_v_share_out_1m", "cp_new_v_share_in_1m",
                         "geo_new_cty_1m"]
    if censored_new:
        for z in nulls_if_censored:
            out = out.withColumn(z, F.lit(None).cast(out.schema[z].dataType))
    if f["shell_like"]:   # AML-25: recurring payees (payroll, rent, taxes, suppliers paid on a cycle)
        out = out.withColumn("sl_recurring_out_share_12m", _div(F.col("_regv_out"), F.col("_cpv_out")))
    out = (out
           .withColumn("cp_new_share_out_1m", _div(F.col("cp_new_n_out_1m"), F.col("cp_n_out_1m")))
           .withColumn("cp_new_share_in_1m", _div(F.col("cp_new_n_in_1m"), F.col("cp_n_in_1m")))
           .withColumn("cp_recip_share_12m", _div(F.col("cp_recip_v_12m"), F.col("_cpv_out")))
           .withColumn("cp_regular_in_share_12m", _div(F.col("_regv_in"), F.col("_cpv_in")))
           .withColumn("cp_longstanding_share_12m",
                       _div(F.coalesce("_lsv_out", F.lit(0.0)) + F.coalesce("_lsv_in", F.lit(0.0)),
                            F.coalesce("_cpv_out", F.lit(0.0)) + F.coalesce("_cpv_in", F.lit(0.0))))
           .withColumn("type_entropy_12m", F.when(F.col("_tyv") > 0, F.log(F.col("_tyv")) - F.col("_tyvlv") / F.col("_tyv")))
           .withColumn("geo_roundtrip_share_12m", _div(F.col("_rtv"), F.col("_fov")))
           .withColumn("time_reactivated_1m", F.coalesce(F.col("time_idle_before_1m") >= int(f["dormant_months"]), F.lit(False)))
           .withColumn("time_first_seen", F.expr("date_add(DATE'1970-01-01', time_first_day)"))
           .withColumn("time_age_days", F.lit(end_day) - F.col("time_first_day"))
           .withColumn("time_age_censored", F.coalesce(F.col("time_first_day") < start_day + 31, F.lit(True)))
           .withColumn("time_new_1m", F.coalesce(F.col("time_first_day") >= first_day_a, F.lit(False)))
           .withColumn("time_history_months", F.lit(min(12, A - start_idx + 1)))
           .withColumn("node_internal", F.coalesce(F.col("node_internal"), F.lit(False))))
    if cfg["sample"]["mode"] == "account_hash":   # keep only sampled parties: their activity is complete
        out = out.where(F.expr("pmod(coalesce(_pk, node), 1000) < %d" % int(cfg["sample"]["per_mille"])))
    out = out.drop(*[x for x in out.columns if x.startswith("_")])
    _write(store, log, "snapshot", out.withColumn("level", F.lit(level)).withColumn("as_of", F.lit(asof)),
           "snapshot", ["level", "as_of"], {"level": level, "as_of": asof})


def _shell_like(store, log, cfg, level, asof, am, dn):
    """Feature group `shell_like` (AML-25): transaction-only behaviours that look like a conduit with no operating
    life at this bank. Measurements for a reader, not findings; no thresholds are set here. Built-in Spark
    functions only. Returns node-keyed frames to left-join onto the snapshot.

    am: node x month additive table (history months up to as-of); dn: node -> time_first_day (all loaded months)."""
    f = cfg["features"]
    A = _m_idx(asof)
    c = F.col
    lvl = c("level") == level
    hist = _months_back(asof, max(int(f["history_months"]), 13))
    win_first_day = _month_days(_months_back(asof, 12)[0])[0]
    start_day = _month_days(cfg["months"]["start"])[0]
    min_new_day = max(win_first_day, start_day + 31)      # first seen inside the 12-month window, not censored
    S, cap = int(f["shell_cohort_days"]), int(f["shell_cp_new_cap"])
    min_act = max(2, int(f["shell_min_active_months"]))
    parts = []

    # sl_start_ratio_12m: first active month's value / mean value of the later active months
    act = (c("n_in") + c("n_out") + c("n_self")) > 0
    a = am.where(act).withColumn("v", c("v_in") + c("v_out"))
    st = a.groupBy("node").agg(F.min("m_idx").alias("fm"), F.min_by("v", "m_idx").alias("v_first"),
                               F.count(F.lit(1)).alias("n_act"), F.sum("v").alias("v_all"))
    later = c("v_all") - c("v_first")
    ratio = (st.join(dn.select("node", "time_first_day"), "node")
             .where((c("time_first_day") >= min_new_day) & (c("n_act") >= min_act))
             .select("node", F.when(later > 0, c("v_first") / (later / (c("n_act") - 1))).alias("sl_start_ratio_12m")))
    parts.append(ratio)

    # sl_xb_transit_share_12m: value that crosses the border both ways / larger of total in and out
    xt = (am.where(c("m_idx") > A - 12).groupBy("node")
          .agg(F.sum("v_xb_in").alias("xi"), F.sum("v_xb_out").alias("xo"),
               F.sum("v_in").alias("vi"), F.sum("v_out").alias("vo"))
          .select("node", _div(F.least("xi", "xo"), F.greatest("vi", "vo")).alias("sl_xb_transit_share_12m")))
    parts.append(xt)

    # set-level columns, on pair-day edges among parties first seen in the 12-month window.
    # AML-38: newp only holds parties first seen inside win12 (time_first_day >= win_first_day), so scanning 12
    # months of pd is exact and avoids reading 24 months of history.
    win12 = _months_back(asof, 12)
    pdm = (store.read("pd").where(lvl & c("month").isin(win12))
           .where((c("m_idx") <= A) & (c("m_idx") > A - 12))
           .groupBy("src", "dst", "day").agg(F.sum("v").alias("v")))
    newp = store.checkpoint(dn.where(c("time_first_day") >= min_new_day)
                            .select("node", c("time_first_day").alias("d0")))
    ein = (pdm.join(newp.withColumnRenamed("node", "dst"), "dst")
           .select(c("src").alias("cp"), c("dst").alias("node"), "d0", "day"))
    eout = (pdm.join(newp.withColumnRenamed("node", "src"), "src")
            .select(c("dst").alias("cp"), c("src").alias("node"), "d0", "day"))

    # sl_first_funder_fanout_12m: other new parties whose first funder is the same counterparty
    ff = ein.groupBy("node").agg(F.min_by("cp", F.struct("day", "cp")).alias("ff"))
    k = ff.groupBy("ff").agg(F.count(F.lit(1)).alias("k"))
    parts.append(ff.join(k, "ff").select("node", (c("k") - 1).alias("sl_first_funder_fanout_12m")))

    # sl_cohort_funder_n_12m / sl_cohort_bene_n_12m: other new parties first seen within S days of this one that
    # share at least one funder (incoming) or beneficiary (outgoing). Counterparties linked to more than `cap`
    # new parties are dropped as hubs, and the self-join is checked against graph.max_predicted_rows (AML-38).
    def cohort(e, name):
        e = e.select("cp", "node", "d0").distinct()
        deg = e.groupBy("cp").agg(F.count(F.lit(1)).alias("d"))
        dq = deg.agg(_s(c("d") > cap).alias("hubs"),
                     F.sum(F.when(c("d") <= cap, c("d") * (c("d") - 1))).alias("pairs")).first()
        predicted = int(dq["pairs"] or 0)
        log.info("snapshot", "shell_like_cohort", column=name, level=level, as_of=asof,
                 hub_counterparties_dropped=dq["hubs"], predicted_pairs=predicted)
        if not _budget(log, cfg, "shell_like_" + name, predicted, stage="snapshot"):
            log.warn("snapshot", "shell_like_cohort_skipped", column=name, level=level, as_of=asof,
                     predicted_pairs=predicted, budget=cfg["graph"]["max_predicted_rows"],
                     note="%s is null" % name)
            return newp.select("node").withColumn(name, F.lit(None).cast("bigint"))
        eo = e.join(deg.where((c("d") >= 2) & (c("d") <= cap)).select("cp"), "cp")
        x = eo.select("cp", c("node").alias("a"), c("d0").alias("da"))
        y = eo.select("cp", c("node").alias("b"), c("d0").alias("db"))
        pr = x.join(y, "cp").where((c("a") != c("b")) & (F.abs(c("da") - c("db")) <= S))
        cnt = pr.groupBy(c("a").alias("node")).agg(F.countDistinct("b").alias(name))
        return newp.select("node").join(cnt, "node", "left").withColumn(name, F.coalesce(c(name), F.lit(0)))

    parts.append(cohort(ein, "sl_cohort_funder_n_12m"))
    parts.append(cohort(eout, "sl_cohort_bene_n_12m"))
    return parts


def _hash_planes(seed, n_planes, n_dims):
    """Deterministic Gaussian hyperplanes for sign-of-random-projection hashing (driver-side constants)."""
    import random
    r = random.Random(int(seed))
    return [[r.gauss(0.0, 1.0) for _ in range(n_dims)] for _ in range(n_planes)]


PG_COLS = {
    "pg_activity_band": "int", "pg_n_peers": "bigint", "pg_peer_dist": "double",
    "pg_t_v_out_1m": "double", "pg_t_v_in_1m": "double",
    "pg_max_abs_t_monitor": "double", "pg_max_t_signed_monitor": "double",
    "pg_max_t_side": "string", "pg_max_t_months_back": "int",
    "pg_peers_silent_cells": "int", "pg_peers_silent_flag": "boolean",
    "pg_peers_silent_value_max": "double", "pg_max_abs_t_incl_silent": "double",
    "pg_track_months": "int", "pg_ratio_v_out_1m": "double", "pg_ratio_v_in_1m": "double",
    "pg_peer_lift_v_out_1m": "double", "pg_peer_lift_v_in_1m": "double",
}


def _peer_group(store, log, cfg, level, asof, am, dn, debug=False):
    """Feature group `peer_group` (AML-27): peer group analysis after Weston, Hand et al. Each party gets the pg_k
    parties whose monthly in/out values and transaction counts were closest over pg_baseline_months, and is then
    compared with them, month by month, over the pg_monitor_months that end at the as-of month. A party that moves
    while its peers stay put stands out; a whole segment moving together does not. Measurements, no thresholds.

    Peer search is blocked and bounded: blocks are internal/external x activity band; inside a block, parties are
    hashed by the sign of random projections (pg_hash_bands independent bands); each band's key uses just enough
    bits for buckets near pg_bucket_target; a bucket still above pg_bucket_cap gets 4 more bits and is then split
    at random. Exact distances are computed only inside buckets, so pairs compared stay near parties x bands x cap / 2.
    Built-in Spark functions only. am: node x month additive table; dn: node -> node_internal. Returns one
    node-keyed frame (parties with enough baseline activity; others get nulls when joined). debug=True (scale
    checks only) also returns the peer pairs (p, q, d2) and the hashed vectors (node, _blk, vec)."""
    f = cfg["features"]
    c = F.col
    A = _m_idx(asof)
    B, M, K = int(f["pg_baseline_months"]), int(f["pg_monitor_months"]), int(f["pg_k"])
    min_act = int(f["pg_min_active_months"])
    T = B + M
    m0 = A - T + 1
    # AML-38: track which baseline months are actually loaded in `am`. Unloaded baseline months never enter the
    # bvo/bvi divisor, peer distance, or pg_track_months; below pg_min_active_months loaded baseline months, pg_*
    # columns are returned null.
    present = set(store.months_present("am", level))
    loaded_b = [j for j in range(B) if _month(m0 + j) in present]
    nb_loaded = len(loaded_b)
    if nb_loaded < B or any(_month(m0 + j) not in present for j in range(B, T)):
        too_short = nb_loaded == 0 or nb_loaded < min_act
        log.warn("snapshot", "peer_group_short_history", level=level, as_of=asof, months_needed=T,
                 baseline_loaded=nb_loaded, baseline_wanted=B,
                 note="pg_* columns are null (fewer loaded baseline months than pg_min_active_months)" if too_short
                      else "baseline mean, peer distance and pg_track_months use loaded baseline months only")
        if too_short:
            empty_res = store.spark.createDataFrame(
                [], "node bigint, " + ", ".join("%s %s" % (k, t) for k, t in PG_COLS.items()))
            if debug:
                return (empty_res,
                        store.spark.createDataFrame([], "p bigint, q bigint, d2 double"),
                        store.spark.createDataFrame([], "node bigint, _blk int, vec array<double>"))
            return empty_res
    x = am.where((c("m_idx") >= m0) & (c("m_idx") <= A))
    aggs = []
    for j in range(T):
        sel = c("m_idx") == m0 + j
        aggs += [F.sum(F.when(sel, F.log1p("v_in")).otherwise(0.0)).alias("i%d" % j),
                 F.sum(F.when(sel, F.log1p("v_out")).otherwise(0.0)).alias("o%d" % j),
                 F.sum(F.when(sel, F.log1p(c("n_in") + c("n_out"))).otherwise(0.0)).alias("n%d" % j)]
    W = x.groupBy("node").agg(*aggs)
    active_b = reduce(operator.add, [(c("n%d" % j) > 0).cast("int") for j in loaded_b])
    act = reduce(operator.add, [c("i%d" % j) + c("o%d" % j) for j in loaded_b])
    W = (W.where(active_b >= min_act)
         .join(dn.select("node", F.coalesce(c("node_internal"), F.lit(False)).alias("_int")), "node", "left")
         .withColumn("_int", F.coalesce(c("_int"), F.lit(False)))
         .withColumn("_act", act))
    W = store.checkpoint(W)

    # blocks: internal/external x activity band (quantiles of baseline activity within internal/external)
    nb = max(1, int(f["pg_activity_bands"]))
    if nb > 1:
        bp = W.groupBy("_int").agg(F.percentile_approx("_act", [i / float(nb) for i in range(1, nb)], 1000).alias("_bp"))
        W = W.join(F.broadcast(bp), "_int", "left").withColumn("pg_activity_band", F.expr("size(filter(_bp, t -> t <= _act))")).drop("_bp")
    else:
        W = W.withColumn("pg_activity_band", F.lit(0))
    W = W.withColumn("_blk", c("_int").cast("int") * 1000 + c("pg_activity_band"))

    # standardised baseline vector and banded hash keys (loaded baseline months only)
    dims = ["%s%d" % (k, j) for j in loaded_b for k in ("i", "o", "n")]
    st = W.agg(*[F.avg(d).alias("m_" + d) for d in dims], *[F.stddev(d).alias("s_" + d) for d in dims]).first()
    z = [((c(d) - F.lit(float(st["m_" + d] or 0.0))) / F.lit(float(st["s_" + d] or 1.0) or 1.0)) for d in dims]
    H, maxb = int(f["pg_hash_bands"]), int(f["pg_max_bits"])
    planes = _hash_planes(f["pg_seed"], H * maxb, len(dims))

    def bit(p):
        dot = reduce(operator.add, [F.lit(float(w)) * zc for w, zc in zip(p, z)])
        return F.when(dot >= 0, F.lit("1")).otherwise(F.lit("0"))

    Z = W.select("node", "_blk", F.array(*z).alias("vec"),
                 *[F.concat(*[bit(planes[b * maxb + i]) for i in range(maxb)]).alias("k%d" % b) for b in range(H)])
    Z = store.checkpoint(Z)
    tgt, cap = int(f["pg_bucket_target"]), int(f["pg_bucket_cap"])
    bsz = Z.groupBy("_blk").agg(F.count(F.lit(1)).alias("_bn"))
    nbits = F.least(F.lit(maxb), F.greatest(F.lit(0), F.ceil(F.log2(c("_bn") / F.lit(float(tgt)))))).cast("int")
    Hl = (Z.join(F.broadcast(bsz.select("_blk", nbits.alias("_nb"))), "_blk")
          .select("node", "_blk", "_nb", "vec", F.explode(F.array(*[F.struct(F.lit(b).alias("band"), c("k%d" % b).alias("bits"))
                                                                      for b in range(H)])).alias("h"))
          .select("node", "_blk", "_nb", "vec", "h.band", "h.bits")
          .withColumn("key", F.expr("substring(bits, 1, _nb)")))
    w1 = Window.partitionBy("_blk", "band", "key")
    Hl = (Hl.withColumn("_s1", F.count(F.lit(1)).over(w1))
          .withColumn("key", F.when(c("_s1") > cap, F.expr("substring(bits, 1, least(_nb + 4, %d))" % maxb)).otherwise(c("key"))))
    w2 = Window.partitionBy("_blk", "band", "key")
    Hl = (Hl.withColumn("_s2", F.count(F.lit(1)).over(w2))
          .withColumn("chunk", F.when(c("_s2") > cap, F.expr("pmod(xxhash64(node, band, 'pg_chunk'), cast(ceil(_s2 / %d.0) as int))" % cap))
                      .otherwise(F.lit(0)))
          .select("node", "_blk", "band", "key", "chunk", "vec"))
    Hl = store.checkpoint(Hl)
    bq = (Hl.groupBy("_blk", "band", "key", "chunk").agg(F.count(F.lit(1)).alias("s"))
          .agg(F.sum(c("s") * (c("s") - 1) / 2).alias("pairs"), F.max("s").alias("max_bucket"),
               F.count(F.lit(1)).alias("buckets")).first())
    blq = bsz.agg(F.sum(c("_bn")).alias("parties"), F.sum(c("_bn") * (c("_bn") - 1) / 2).alias("pairs_in_blocks"),
                  F.count(F.lit(1)).alias("blocks")).first()
    log.info("snapshot", "peer_group_pairs", level=level, as_of=asof, parties=int(blq["parties"] or 0),
             blocks=blq["blocks"], pairs_in_blocks=int(blq["pairs_in_blocks"] or 0), buckets=bq["buckets"],
             max_bucket=bq["max_bucket"], pairs_compared=int(bq["pairs"] or 0))

    a = Hl.select(c("node").alias("p"), "_blk", "band", "key", "chunk", c("vec").alias("va"))
    b = Hl.select(c("node").alias("q"), "_blk", "band", "key", "chunk", c("vec").alias("vb"))
    d2 = F.expr("aggregate(zip_with(va, vb, (x, y) -> (x - y) * (x - y)), 0D, (s, x) -> s + x)")
    pairs = (a.join(b, ["_blk", "band", "key", "chunk"]).where(c("p") < c("q"))
             .select("p", "q", d2.alias("d2")).groupBy("p", "q").agg(F.min("d2").alias("d2")))
    both = pairs.unionByName(pairs.select(c("q").alias("p"), c("p").alias("q"), "d2"))
    peers = (both.withColumn("_r", F.row_number().over(Window.partitionBy("p").orderBy("d2", "q")))
             .where(c("_r") <= K).drop("_r"))
    peers = store.checkpoint(peers)

    # monitoring: own monthly log values against the peers' mean and spread, every month of baseline + monitor
    mv = F.array(*[c(k + str(j)) for j in range(T) for k in ("o", "i")])       # index 2j = out, 2j + 1 = in
    bvo = reduce(operator.add, [F.expm1(c("o%d" % j)) for j in loaded_b]) / float(nb_loaded)
    bvi = reduce(operator.add, [F.expm1(c("i%d" % j)) for j in loaded_b]) / float(nb_loaded)
    V = store.checkpoint(W.select("node", "pg_activity_band", mv.alias("mv"), bvo.alias("bvo"), bvi.alias("bvi")))
    J = peers.join(V.select(c("node").alias("q"), "mv", "bvo", "bvi"), "q").repartition("p")
    last_o, last_i = 2 * (T - 1), 2 * (T - 1) + 1
    pa = [F.count(F.lit(1)).alias("pg_n_peers"), F.avg("d2").alias("_d2"), F.avg("bvo").alias("_pbvo"),
          F.avg("bvi").alias("_pbvi"), F.avg(F.expm1(c("mv")[last_o])).alias("_pvo1"),
          F.avg(F.expm1(c("mv")[last_i])).alias("_pvi1")]
    for i in range(2 * T):
        pa += [F.avg(c("mv")[i]).alias("_m%d" % i), F.stddev(c("mv")[i]).alias("_s%d" % i)]
    for i in range(2 * B, 2 * T):                                              # share of peers with any value (AML-28)
        pa += [F.avg((c("mv")[i] > 0).cast("double")).alias("_a%d" % i)]
    P = J.groupBy("p").agg(*pa).withColumnRenamed("p", "node")
    floor = float(f["pg_sd_floor"])
    Q = V.join(P, "node")
    t = {i: (c("mv")[i] - c("_m%d" % i)) / F.greatest(F.coalesce(c("_s%d" % i), F.lit(floor)), F.lit(floor))
         for i in range(2 * T)}
    tt = float(f["pg_track_t"])
    track = reduce(operator.add, [((F.abs(t[2 * j]) <= tt) & (F.abs(t[2 * j + 1]) <= tt)).cast("int") for j in loaded_b])
    # AML-28: a monitored month/side in which (almost) none of the peers had any value has no meaningful spread, so
    # the party is not scored there; "active while the peers were silent" is reported by its own columns instead.
    share = float(f["pg_silent_share"])
    mcells = [(2 * j + s, "out" if s == 0 else "in", T - 1 - j) for j in range(B, T) for s in (0, 1)]
    silent = {i: c("_a%d" % i) < F.lit(share) for i, _, _ in mcells}
    for i, _, _ in mcells:
        t[i] = F.when(~silent[i], t[i])                                        # null where the peers were silent
    # the largest monitored deviation with its sign, side and month (structs compare field by field)
    mon = [F.abs(t[i]) for i, _, _ in mcells]
    top = F.greatest(*[F.when(~silent[i], F.struct(F.abs(t[i]).alias("a"), t[i].alias("t"), F.lit(lag).alias("lag"),
                                                  F.lit(side).alias("side"))) for i, side, lag in mcells])
    # the AML-27 reading (silent cells scored against the spread floor), kept for comparison
    raw_t = [(c("mv")[i] - c("_m%d" % i)) / F.greatest(F.coalesce(c("_s%d" % i), F.lit(floor)), F.lit(floor)) for i, _, _ in mcells]
    cell_flag = [(silent[i] & (c("mv")[i] > 0)).cast("int") for i, _, _ in mcells]
    silent_vals = [F.when(silent[i] & (c("mv")[i] > 0), c("mv")[i]) for i, _, _ in mcells]
    res = Q.select(
        "node", "pg_activity_band", "pg_n_peers",
        F.sqrt(c("_d2") / F.lit(float(len(dims)))).alias("pg_peer_dist"),
        t[last_o].alias("pg_t_v_out_1m"), t[last_i].alias("pg_t_v_in_1m"),
        (F.greatest(*mon) if len(mon) > 1 else mon[0]).alias("pg_max_abs_t_monitor"),
        top["t"].alias("pg_max_t_signed_monitor"), top["side"].alias("pg_max_t_side"),
        top["lag"].cast("int").alias("pg_max_t_months_back"),
        reduce(operator.add, cell_flag).alias("pg_peers_silent_cells"),
        (reduce(operator.add, cell_flag) > 0).alias("pg_peers_silent_flag"),
        F.expm1(F.greatest(*silent_vals)).alias("pg_peers_silent_value_max"),
        F.greatest(*[F.abs(x) for x in raw_t]).alias("pg_max_abs_t_incl_silent"),
        track.alias("pg_track_months"),
        _div(F.expm1(c("mv")[last_o]), c("_pvo1")).alias("pg_ratio_v_out_1m"),
        _div(F.expm1(c("mv")[last_i]), c("_pvi1")).alias("pg_ratio_v_in_1m"),
        _div(c("_pvo1"), c("_pbvo")).alias("pg_peer_lift_v_out_1m"),
        _div(c("_pvi1"), c("_pbvi")).alias("pg_peer_lift_v_in_1m"))
    return (res, peers, Z.select("node", "_blk", "vec")) if debug else res


# --------------------------------------------------------------------------- stage: graph

def _drop_hubs(e, hubs, a="src", b="dst"):
    h = F.broadcast(hubs)
    return (e.join(h.withColumnRenamed("node", a), a, "left_anti")
             .join(h.withColumnRenamed("node", b), b, "left_anti"))


def _hub_keys(spark, store, cfg, level):
    ids = cfg["graph"]["hub_accounts"]
    if not ids:
        return None
    df = spark.createDataFrame([(_norm_py(x, cfg),) for x in ids], "acct_id string")
    keys = df.select(_akey(F.col("acct_id")).alias("acct_key"))
    if level == "account":
        return keys.select(F.col("acct_key").alias("node"))
    d = store.read("directory").select("acct_key", "party_key").distinct()
    return keys.join(d, "acct_key").select(F.col("party_key").alias("node")).distinct()


def _components(store, log, se, max_iter):
    """Min-label propagation on the undirected significant graph (hubs already removed)."""
    e2 = se.select("src", "dst").unionByName(se.select(F.col("dst").alias("src"), F.col("src").alias("dst"))).distinct()
    e2 = store.checkpoint(e2)
    lab = store.checkpoint(e2.select(F.col("src").alias("node")).distinct().withColumn("lbl", F.col("node")))
    for i in range(max_iter):
        nl = (e2.join(lab.withColumnRenamed("node", "src"), "src")
              .groupBy(F.col("dst").alias("node")).agg(F.min("lbl").alias("nl")))
        new = lab.join(nl, "node", "left").select("node", F.least("lbl", F.coalesce("nl", "lbl")).alias("lbl"))
        new = store.checkpoint(new)
        changed = new.join(lab.withColumnRenamed("lbl", "old"), "node").where(F.col("lbl") < F.col("old")).count()
        log.info("graph", "cc_iteration", iteration=i + 1, changed=changed)
        lab = new
        if changed == 0:
            break
    else:
        log.warn("graph", "cc_not_converged", iterations=max_iter,
                 note="long chains need more rounds; raise graph.cc_max_iter")
    return lab


def _communities(store, log, se, iters):
    """Weighted label propagation, semi-synchronous (half the nodes update per round) to avoid oscillation."""
    w = (se.select("src", "dst", "v").unionByName(se.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "v"))
         .groupBy("src", "dst").agg(F.sum("v").alias("w")))
    w = store.checkpoint(w)
    lab = store.checkpoint(w.select(F.col("src").alias("node")).distinct().withColumn("lbl", F.col("node")))
    for i in range(iters):
        cand = (w.join(lab.withColumnRenamed("node", "dst"), "dst")
                .groupBy(F.col("src").alias("node"), "lbl").agg(F.sum("w").alias("w")))
        best = cand.groupBy("node").agg(F.max_by("lbl", F.struct(F.col("w"), -F.col("lbl"))).alias("nl"))
        upd = F.expr("pmod(xxhash64(node, %d), 2) = 0" % i) & F.col("nl").isNotNull()
        new = lab.join(best, "node", "left").select("node", F.when(upd, F.col("nl")).otherwise(F.col("lbl")).alias("lbl"))
        new = store.checkpoint(new)
        changed = new.join(lab.withColumnRenamed("lbl", "old"), "node").where(F.col("lbl") != F.col("old")).count()
        log.info("graph", "lpa_iteration", iteration=i + 1, changed=changed)
        lab = new
    nbl = (w.join(lab.select(F.col("node").alias("dst"), F.col("lbl").alias("nlbl")), "dst")
           .join(lab.select(F.col("node").alias("src"), "lbl"), "src"))
    other = F.col("nlbl") != F.col("lbl")
    bridge = nbl.groupBy(F.col("src").alias("node")).agg(
        F.countDistinct(F.when(other, F.col("nlbl"))).alias("net_bridge_n_comms"),
        _div(_s(other, F.col("w")), F.sum("w")).alias("net_bridge_share"))
    return lab, bridge


def _pairs_estimate(left, right):
    """Rows a bucketed join would emit: sum over (node, bucket) of left x (right same + next bucket)."""
    same = left.join(right, ["b", "bk"]).agg(F.sum(F.col("i") * F.col("o"))).first()[0] or 0
    nxt = left.withColumn("bk", F.col("bk") + 1).join(right, ["b", "bk"]).agg(F.sum(F.col("i") * F.col("o"))).first()[0] or 0
    return int(same + nxt)


def _budget(log, cfg, what, predicted, stage="graph"):
    g = cfg["graph"]
    ok = predicted <= g["max_predicted_rows"]
    (log.info if ok else log.error)(stage, "join_budget", step=what, predicted_rows=predicted,
                                    budget=g["max_predicted_rows"])
    if not ok and g["on_budget_exceeded"] == "fail":
        raise ContractError("%s would emit ~%.2e rows (budget %.2e)" % (what, predicted, g["max_predicted_rows"]))
    return ok


def stage_graph(spark, store, cfg, log, level, asof):
    g = cfg["graph"]
    A = _m_idx(asof)
    lvl = F.col("level") == level
    Wd, lo, hi = int(g["motif_days"]), float(g["conserve_lo"]), float(g["conserve_hi"])
    _check_inputs(store, log, "graph", "pm", level, _months_back(asof, g["window_months"]), cfg)
    if cfg["sample"]["mode"] == "account_hash":
        log.warn("graph", "sample_outputs_not_valid", level=level, as_of=asof,
                 columns=",".join(SAMPLE_NOT_VALID["graph"]),
                 note="need parties outside the sample (missing edges, understated hub degrees); valid: net_deg*, net_is_hub")

    e = (store.read("pm").where(lvl & F.col("month").isin(_months_back(asof, g["window_months"])))
         .where((F.col("m_idx") <= A) & (F.col("m_idx") > A - int(g["window_months"])))
         .groupBy("src", "dst").agg(F.sum("n").alias("n"), F.sum("v").alias("v")))
    e = store.checkpoint(e)
    nb = (e.select(F.col("src").alias("node"), F.col("dst").alias("cp"))
          .unionByName(e.select(F.col("dst").alias("node"), F.col("src").alias("cp"))).distinct())
    nb = store.checkpoint(nb)
    deg = nb.groupBy("node").agg(F.count(F.lit(1)).alias("net_deg"))
    hubs = deg.where(F.col("net_deg") >= int(g["hub_degree_cap"])).select("node")
    extra = _hub_keys(spark, store, cfg, level)
    if extra is not None:
        hubs = hubs.unionByName(extra).distinct()
    hubs = store.checkpoint(hubs)
    hq = deg.join(hubs, "node").agg(F.count(F.lit(1)).alias("n"), F.max("net_deg").alias("max_deg")).first()
    log.info("graph", "hubs", level=level, as_of=asof, hubs=hq["n"], max_degree=hq["max_deg"],
             cap=g["hub_degree_cap"])
    feats = (deg.join(e.groupBy(F.col("src").alias("node")).agg(F.count(F.lit(1)).alias("net_deg_out")), "node", "left")
             .join(e.groupBy(F.col("dst").alias("node")).agg(F.count(F.lit(1)).alias("net_deg_in")), "node", "left")
             .join(hubs.withColumn("net_is_hub", F.lit(True)), "node", "left"))

    se = _drop_hubs(e.where((F.col("v") >= float(g["min_edge_usd"])) | (F.col("n") >= int(g["min_edge_txns"]))), hubs)
    se = store.checkpoint(se)
    cc = _components(store, log, se, int(g["cc_max_iter"]))
    csize = cc.groupBy("lbl").agg(F.count(F.lit(1)).alias("net_comp_size"))
    cq = csize.agg(F.max("net_comp_size").alias("largest"), F.count(F.lit(1)).alias("components")).first()
    log.info("graph", "components", level=level, as_of=asof, components=cq["components"], largest=cq["largest"])
    feats = feats.join(cc.join(csize, "lbl").select("node", F.col("lbl").alias("net_comp_id"), "net_comp_size"),
                       "node", "left")
    if g["communities"]:
        lab, bridge = _communities(store, log, se, int(g["lpa_iter"]))
        msize = lab.groupBy("lbl").agg(F.count(F.lit(1)).alias("net_comm_size"))
        feats = (feats.join(lab.join(msize, "lbl").select("node", F.col("lbl").alias("net_comm_id"), "net_comm_size"),
                            "node", "left").join(bridge, "node", "left"))
    else:
        for x, t in (("net_comm_id", "bigint"), ("net_comm_size", "bigint"), ("net_bridge_n_comms", "bigint"),
                     ("net_bridge_share", "double")):
            feats = feats.withColumn(x, F.lit(None).cast(t))

    # ---- time-ordered motifs on pair-day edges
    mw = int(g["motif_window_months"])
    pdm = (store.read("pd").where(lvl & F.col("month").isin(_months_back(asof, mw)))
           .where((F.col("m_idx") <= A) & (F.col("m_idx") > A - mw))
           .groupBy("src", "dst", "day").agg(F.sum("n").alias("n"), F.sum("v").alias("v")))
    pdm = _drop_hubs(pdm.where(F.col("v") >= float(g["motif_min_usd"])), hubs)
    pdm = store.checkpoint(pdm.withColumn("bk", F.floor(F.col("day") / Wd)))

    fin = pdm.select("dst", "bk", "src").distinct().groupBy(F.col("dst").alias("node"), "bk").agg(F.count(F.lit(1)).alias("nin"))
    fout = pdm.select("src", "bk", "dst").distinct().groupBy(F.col("src").alias("node"), "bk").agg(F.count(F.lit(1)).alias("nout"))
    vin = pdm.groupBy(F.col("dst").alias("node"), "bk").agg(F.sum("v").alias("vin"))
    vout = pdm.groupBy(F.col("src").alias("node"), "bk").agg(F.sum("v").alias("vout"))
    fb = (fin.join(vin, ["node", "bk"]).join(fout.join(vout, ["node", "bk"]), ["node", "bk"], "full")
          .na.fill(0, ["nin", "nout", "vin", "vout"]))
    bal = _div(F.least("vin", "vout"), F.greatest("vin", "vout"))
    fans = fb.groupBy("node").agg(F.max("nin").alias("net_fan_in_max_w"), F.max("nout").alias("net_fan_out_max_w"),
                                  F.max(F.when(bal >= lo, F.least("nin", "nout"))).alias("net_gs_max_w"))
    feats = feats.join(fans, "node", "left")

    ic = pdm.groupBy(F.col("dst").alias("b"), "bk").agg(F.count(F.lit(1)).alias("i"))
    oc = pdm.groupBy(F.col("src").alias("b"), "bk").agg(F.count(F.lit(1)).alias("o"))
    oc = store.checkpoint(oc)
    motif_cols = {"net_sg_src_n": "bigint", "net_sg_dst_n": "bigint", "net_sg_mid_n": "bigint",
                  "net_pt_mid_n": "bigint", "net_pt_mid_v": "double", "net_cyc3_n": "bigint",
                  "net_chain_max_hops": "int", "net_chain_n": "bigint"}
    matches = None
    if _budget(log, cfg, "two_hop", _pairs_estimate(ic, oc)):
        e1 = (pdm.select(F.col("src").alias("a"), F.col("dst").alias("b"), F.col("day").alias("d1"), F.col("v").alias("v1"), "bk")
              .withColumn("bk", F.explode(F.array(F.col("bk"), F.col("bk") + 1))))
        e2 = pdm.select(F.col("src").alias("b"), F.col("dst").alias("c"), F.col("day").alias("d2"), F.col("v").alias("v2"), "bk")
        p2 = (e1.join(e2, ["b", "bk"])
              .where((F.col("d2") >= F.col("d1")) & (F.col("d2") - F.col("d1") <= Wd) & (F.col("a") != F.col("c")))
              .drop("bk"))
        p2 = store.checkpoint(p2)
        log.info("graph", "two_hop_paths", level=level, as_of=asof, rows=p2.count())

        sg = (p2.groupBy("a", "c").agg(F.countDistinct("b").alias("n_mid"), F.sum(F.least("v1", "v2")).alias("score"),
                                       F.min("d1").alias("d_first"), F.max("d2").alias("d_last"),
                                       F.slice(F.array_sort(F.collect_set("b")), 1, 50).alias("mids"))
              .where(F.col("n_mid") >= int(g["min_fan"])))
        sg = store.checkpoint(sg)
        sg_mid = sg.select(F.explode("mids").alias("node")).groupBy("node").agg(F.count(F.lit(1)).alias("net_sg_mid_n"))
        sg_src = sg.groupBy(F.col("a").alias("node")).agg(F.count(F.lit(1)).alias("net_sg_src_n"))
        sg_dst = sg.groupBy(F.col("c").alias("node")).agg(F.count(F.lit(1)).alias("net_sg_dst_n"))

        p2c = (p2.where((F.col("v2") >= F.col("v1") * lo) & (F.col("v2") <= F.col("v1") * hi))
               .groupBy("a", "b", "c").agg(F.min(F.struct("d1", "d2", "v1", "v2")).alias("s"))
               .select("a", "b", "c", "s.d1", "s.d2", "s.v1", "s.v2"))
        p2c = store.checkpoint(p2c)
        pt = p2c.groupBy(F.col("b").alias("node")).agg(F.count(F.lit(1)).alias("net_pt_mid_n"),
                                                       F.sum("v2").alias("net_pt_mid_v"))

        e3 = pdm.select(F.col("src").alias("c"), F.col("dst").alias("a"), F.col("day").alias("d3"), F.col("v").alias("v3"))
        cyc = (p2c.join(e3, ["c", "a"])
               .where((F.col("d3") >= F.col("d2")) & (F.col("d3") - F.col("d2") <= Wd)
                      & (F.col("v3") >= F.col("v2") * lo) & (F.col("v3") <= F.col("v2") * hi))
               .groupBy("a", "b", "c").agg(F.min("d1").alias("d_first"), F.max("d3").alias("d_last"),
                                           F.max(F.least("v1", "v2", "v3")).alias("score"))
               .withColumn("nodes", F.array("a", "b", "c")))
        cyc = store.checkpoint(cyc)
        cyc_n = cyc.select(F.explode("nodes").alias("node")).groupBy("node").agg(F.count(F.lit(1)).alias("net_cyc3_n"))

        # chains: extend conserved 2-hop paths one hop at a time, budget-checked before each join
        paths = store.checkpoint(p2c.where(F.col("v1") >= float(g["chain_min_usd"]))
                                 .select(F.array("a", "b", "c").alias("path"), F.col("d2").alias("dl"),
                                         F.col("v2").alias("vl"), F.col("d1").alias("d_first")))
        en = pdm.select(F.col("src").alias("b"), F.col("dst").alias("c"), F.col("day").alias("d"), F.col("v").alias("v"), "bk")
        chain_levels = [paths.withColumn("hops", F.lit(2))]
        for hops in range(3, int(g["chain_max_hops"]) + 1):
            x = paths.withColumn("b", F.element_at("path", -1)).withColumn("bk", F.floor(F.col("dl") / Wd))
            pc = x.groupBy("b", "bk").agg(F.count(F.lit(1)).alias("i"))
            if not _budget(log, cfg, "chain_hop_%d" % hops, _pairs_estimate(pc, oc)):
                break
            x = x.withColumn("bk", F.explode(F.array(F.col("bk"), F.col("bk") + 1)))
            nxt = (x.join(en, ["b", "bk"])
                   .where((F.col("d") >= F.col("dl")) & (F.col("d") - F.col("dl") <= Wd)
                          & (F.col("v") >= F.col("vl") * lo) & (F.col("v") <= F.col("vl") * hi)
                          & ~F.expr("array_contains(path, c)"))
                   .select(F.concat("path", F.array("c")).alias("path"), F.col("d").alias("dl"),
                           F.col("v").alias("vl"), "d_first")
                   .groupBy("path").agg(F.min(F.struct("dl", "vl", "d_first")).alias("s"))
                   .select("path", "s.dl", "s.vl", "s.d_first"))
            nxt = store.checkpoint(nxt)
            cnt = nxt.count()
            log.info("graph", "chain_level", level=level, as_of=asof, hops=hops, paths=cnt)
            if cnt == 0:
                break
            chain_levels.append(nxt.withColumn("hops", F.lit(hops)))
            paths = nxt
        chains = reduce(lambda a, b: a.unionByName(b), chain_levels)
        ch = (chains.select(F.explode("path").alias("node"), "hops").groupBy("node")
              .agg(F.max("hops").alias("net_chain_max_hops"), _s(F.col("hops") >= 3).alias("net_chain_n")))

        for part in (sg_src, sg_dst, sg_mid, pt, cyc_n, ch):
            feats = feats.join(part, "node", "left")
        for x in motif_cols:
            feats = feats.withColumn(x, F.coalesce(F.col(x), F.lit(0)).cast(motif_cols[x]))

        mm = (sg.select(F.lit("scatter_gather").alias("pattern"), F.concat(F.array("a", "c"), F.col("mids")).alias("nodes"),
                        "score", "d_first", "d_last")
              .unionByName(cyc.select(F.lit("cycle3").alias("pattern"), "nodes", "score", "d_first", "d_last"))
              .unionByName(chains.where(F.col("hops") >= 3).select(F.lit("chain").alias("pattern"), F.col("path").alias("nodes"),
                                                                    F.col("vl").alias("score"), "d_first", F.col("dl").alias("d_last"))))
        rk = Window.partitionBy("pattern").orderBy(F.desc("score"))
        matches = (mm.withColumn("_r", F.row_number().over(rk)).where(F.col("_r") <= int(g["motif_max_matches"])).drop("_r")
                   .withColumn("match_id", F.concat(F.col("pattern"), F.lit("-"), F.substring(
                       F.sha2(F.concat_ws("|", F.array_sort("nodes").cast("array<string>")), 256), 1, 12)))
                   .withColumn("n_nodes", F.size("nodes"))
                   .withColumn("d_first", F.expr("date_add(DATE'1970-01-01', d_first)"))
                   .withColumn("d_last", F.expr("date_add(DATE'1970-01-01', d_last)")))
    else:
        for x in motif_cols:
            feats = feats.withColumn(x, F.lit(None).cast(motif_cols[x]))
        log.warn("graph", "motifs_skipped", level=level, as_of=asof)

    sim, sim_pairs = _similarity(store, log, cfg, nb, hubs, level, asof)
    feats = feats.join(sim, "node", "left")
    if cfg["features"]["oddball"]:      # AML-27
        feats = feats.join(_oddball(store, log, cfg, level, asof, e, hubs), "node", "left")
    if cfg["features"]["flowscope"]:    # AML-27
        feats = feats.join(_flowscope(spark, store, log, cfg, level, asof, e, hubs), "node", "left")
    feats = (feats.withColumn("net_is_hub", F.coalesce(F.col("net_is_hub"), F.lit(False)))
             .withColumn("net_deg_out", F.coalesce(F.col("net_deg_out"), F.lit(0)))
             .withColumn("net_deg_in", F.coalesce(F.col("net_deg_in"), F.lit(0))))
    part = {"level": level, "as_of": asof}
    tag = lambda df: df.withColumn("level", F.lit(level)).withColumn("as_of", F.lit(asof))
    _write(store, log, "graph", tag(feats), "graph", ["level", "as_of"], part)
    if matches is not None:
        _write(store, log, "graph", tag(matches.select("match_id", "pattern", "nodes", "n_nodes", "score", "d_first", "d_last")),
               "motifs", ["level", "as_of"], part)
    if sim_pairs is not None:
        _write(store, log, "graph", tag(sim_pairs), "similar_pairs", ["level", "as_of"], part)


def _similarity(store, log, cfg, nb, hubs, level, asof):
    """Shared-counterparty similarity. Exact via an inverted index when the pair count fits the budget,
    otherwise MinHash + banding with built-in xxhash64 (no UDF), then exact verification of candidates."""
    g = cfg["graph"]
    cols = {"net_sim_max_jaccard": "double", "net_sim_max_shared": "bigint", "net_sim_max_aa": "double",
            "net_sim_n_partners": "bigint", "net_sim_top_partner": "bigint"}
    empty = nb.select("node").distinct()
    if not g["similarity"]:
        for x, t in cols.items():
            empty = empty.withColumn(x, F.lit(None).cast(t))
        return empty, None
    cap = int(g["sim_cp_degree_cap"])
    nbx = nb.join(F.broadcast(hubs.withColumnRenamed("node", "cp")), "cp", "left_anti")
    cdeg = nbx.groupBy("cp").agg(F.count(F.lit(1)).alias("d"))
    nbo = store.checkpoint(nbx.join(cdeg.where(F.col("d") <= cap), "cp"))         # informative counterparties
    k = nbo.groupBy("node").agg(F.count(F.lit(1)).alias("k"))
    shared_src = nbo.where(F.col("d") >= 2)
    predicted = int(cdeg.where((F.col("d") >= 2) & (F.col("d") <= cap))
                    .agg(F.sum(F.col("d") * (F.col("d") - 1) / 2)).first()[0] or 0)
    log.info("graph", "similarity_budget", level=level, as_of=asof, predicted_pairs=predicted, budget=g["sim_max_pairs"])
    x = shared_src.select(F.col("node").alias("a"), "cp", "d")
    y = shared_src.select(F.col("node").alias("b"), "cp")
    if predicted <= g["sim_max_pairs"]:
        method = "exact"
        pairs = (x.join(y, "cp").where(F.col("a") < F.col("b"))
                 .groupBy("a", "b").agg(F.count(F.lit(1)).alias("shared"), F.sum(1 / F.log(F.col("d"))).alias("aa")))
    else:
        method = "minhash"
        K, R = int(g["minhash_k"]), int(g["minhash_rows_per_band"])
        sig = nbo.groupBy("node").agg(*[F.min(F.xxhash64(F.col("cp"), F.lit(i))).alias("h%d" % i) for i in range(K)])
        bands = (sig.select("node", F.explode(F.array(*[
            F.struct(F.lit(b).alias("band"), F.xxhash64(*[F.col("h%d" % (b * R + j)) for j in range(R)]).alias("bk"))
            for b in range(K // R)])).alias("z")).select("node", "z.band", "z.bk"))
        bands = store.checkpoint(bands)
        ok = bands.groupBy("band", "bk").agg(F.count(F.lit(1)).alias("m")).where(
            (F.col("m") >= 2) & (F.col("m") <= int(g["minhash_bucket_cap"])))
        bb = bands.join(ok.select("band", "bk"), ["band", "bk"])
        cand = (bb.select(F.col("node").alias("a"), "band", "bk").join(bb.select(F.col("node").alias("b"), "band", "bk"), ["band", "bk"])
                .where(F.col("a") < F.col("b")).select("a", "b").distinct())
        cand = store.checkpoint(cand)
        log.info("graph", "minhash_candidates", level=level, as_of=asof, pairs=cand.count())
        pairs = (cand.join(x, "a").join(y, ["b", "cp"])
                 .groupBy("a", "b").agg(F.count(F.lit(1)).alias("shared"), F.sum(1 / F.log(F.col("d"))).alias("aa")))
    pairs = (pairs.where(F.col("shared") >= int(g["sim_min_shared"]))
             .join(k.select(F.col("node").alias("a"), F.col("k").alias("ka")), "a")
             .join(k.select(F.col("node").alias("b"), F.col("k").alias("kb")), "b")
             .withColumn("jaccard", F.col("shared") / (F.col("ka") + F.col("kb") - F.col("shared"))))
    pairs = store.checkpoint(pairs)
    log.info("graph", "similarity", level=level, as_of=asof, method=method, pairs=pairs.count())
    both = (pairs.select(F.col("a").alias("node"), F.col("b").alias("partner"), "shared", "aa", "jaccard")
            .unionByName(pairs.select(F.col("b").alias("node"), F.col("a").alias("partner"), "shared", "aa", "jaccard")))
    sim = both.groupBy("node").agg(
        F.max("jaccard").alias("net_sim_max_jaccard"), F.max("shared").alias("net_sim_max_shared"),
        F.max("aa").alias("net_sim_max_aa"),
        _s(F.col("jaccard") >= float(g["sim_partner_min_jaccard"])).alias("net_sim_n_partners"),
        F.max_by("partner", F.struct("jaccard", "shared")).alias("net_sim_top_partner"))
    keep = pairs.where(F.col("jaccard") >= float(g["sim_store_min_jaccard"])).select(
        F.col("a").alias("node_a"), F.col("b").alias("node_b"), "shared", "aa", "jaccard", "ka", "kb")
    return sim, keep


OB_COLS = {"ob_n_cp": "bigint", "ob_cp_links": "bigint", "ob_cp_links_expected": "double", "ob_edpl_score": "double",
           "ob_shape": "string", "ob_w_ego": "double", "ob_w_expected": "double", "ob_ewpl_score": "double"}


def _loglog_fit(store, log, pts, what, min_bin, level, asof):
    """Least-squares line through the medians of half-octave logarithmic bins of x (as in the OddBall paper).
    pts: DataFrame (x, y), both > 0. Returns (log C, theta) or None. The bin medians are a few dozen rows."""
    lx, ly = F.log(F.col("x")), F.log(F.col("y"))
    bins = (pts.select(F.floor(F.log2(F.col("x")) * 2).alias("bin"), lx.alias("lx"), ly.alias("ly"))
            .groupBy("bin").agg(F.count(F.lit(1)).alias("n"), F.percentile_approx("lx", 0.5, 10000).alias("mx"),
                                F.percentile_approx("ly", 0.5, 10000).alias("my"))
            .where(F.col("n") >= int(min_bin)))
    med = [(r["mx"], r["my"]) for r in bins.orderBy("bin").collect()]  # portability-ok: <= ~80 bin medians
    if len(med) < 2 or len({m[0] for m in med}) < 2:
        log.warn("graph", "oddball_fit_skipped", law=what, level=level, as_of=asof, bins=len(med))
        return None
    n = float(len(med))
    sx, sy = sum(m[0] for m in med), sum(m[1] for m in med)
    sxx, sxy = sum(m[0] * m[0] for m in med), sum(m[0] * m[1] for m in med)
    theta = (n * sxy - sx * sy) / (n * sxx - sx * sx)
    logc = (sy - theta * sx) / n
    log.info("graph", "oddball_fit", law=what, level=level, as_of=asof, bins=len(med), exponent=theta, log_c=logc)
    return logc, theta


def _outline(y, fit):
    """OddBall out-line score: max(y, Cx^t) / min(y, Cx^t) * ln(|y - Cx^t| + 1); returns (prediction, score)."""
    pred = F.exp(F.lit(fit[0]) + F.lit(fit[1]) * F.log(F.col("_x")))
    score = F.greatest(y, pred) / F.least(y, pred) * F.log(F.abs(y - pred) + 1)
    return pred, score


def _oddball(store, log, cfg, level, asof, e, hubs):
    """Feature group `oddball` (AML-27): egonet shape against bank-wide power laws, after Akoglu, McGlohon and
    Faloutsos (OddBall, PAKDD 2010). Per party: N = distinct counterparties and the value of its own edges, on the
    full graph over graph.window_months (hubs included, so the largest stars stay visible); links among its
    counterparties and their value, on the hub-free graph only (the expensive triangle-style join). E = N + links,
    W = own value + value among counterparties. Two laws are fitted on bin medians: E ~ C N^a (EDPL: star-like
    below, clique-like above) and W ~ C E^b (EWPL: heavy neighbourhood above). Deviations from the paper: no LOF
    term (scores are the paper's out-line score only) and no eigenvalue law (ELWPL), which needs an eigenvalue
    per neighbourhood. Measurements for a reader; no thresholds. Built-in Spark functions only."""
    f, g = cfg["features"], cfg["graph"]
    c = F.col
    und = (e.select(F.least("src", "dst").alias("a"), F.greatest("src", "dst").alias("b"), "v")
           .where(c("a") != c("b")).groupBy("a", "b").agg(F.sum("v").alias("w")))
    und = store.checkpoint(und)
    own = (und.select(c("a").alias("node"), "w").unionByName(und.select(c("b").alias("node"), "w"))
           .groupBy("node").agg(F.count(F.lit(1)).alias("ob_n_cp"), F.sum("w").alias("_wown")))
    own = store.checkpoint(own)
    adj = und.select(c("a").alias("u"), c("b").alias("i")).unionByName(und.select(c("b").alias("u"), c("a").alias("i")))
    hf = _drop_hubs(und.select(c("a").alias("src"), c("b").alias("dst"), "w"), hubs)
    d = own.select("node", "ob_n_cp")
    hf = (hf.join(d.select(c("node").alias("src"), c("ob_n_cp").alias("ds")), "src")
          .join(d.select(c("node").alias("dst"), c("ob_n_cp").alias("dd")), "dst"))
    lo = (c("ds") < c("dd")) | ((c("ds") == c("dd")) & (c("src") < c("dst")))   # orient each edge from its lower-degree end
    U = store.checkpoint(hf.select(F.when(lo, c("src")).otherwise(c("dst")).alias("u"),
                                   F.when(lo, c("dst")).otherwise(c("src")).alias("v"),
                                   F.when(lo, c("ds")).otherwise(c("dd")).alias("du"), "w"))
    predicted = int(U.agg(F.sum("du")).first()[0] or 0)        # wedge rows: each oriented edge x neighbours of its low end
    out = own
    if _budget(log, cfg, "oddball_wedges", predicted):
        wedge = U.join(adj, "u").where(c("i") != c("v"))
        tri = wedge.join(adj.select(c("u").alias("v"), "i"), ["v", "i"], "left_semi")
        lk = tri.groupBy(c("i").alias("node")).agg(F.count(F.lit(1)).alias("ob_cp_links"), F.sum("w").alias("_wlk"))
        out = (own.join(lk, "node", "left")
               .withColumn("ob_cp_links", F.coalesce(c("ob_cp_links"), F.lit(0)).cast("bigint"))
               .withColumn("ob_w_ego", c("_wown") + F.coalesce(c("_wlk"), F.lit(0.0))))
    else:
        log.warn("graph", "oddball_links_skipped", level=level, as_of=asof, note="counterparty links and scores are null")
        out = out.withColumn("ob_cp_links", F.lit(None).cast("bigint")).withColumn("ob_w_ego", F.lit(None).cast("double"))
    out = store.checkpoint(out.withColumn("_e", c("ob_n_cp") + c("ob_cp_links")))
    scored = out.where((c("ob_n_cp") >= int(f["ob_min_cp"])) & c("_e").isNotNull())
    mb = int(f["ob_min_bin_nodes"])
    edpl = _loglog_fit(store, log, scored.select(c("ob_n_cp").alias("x"), c("_e").alias("y")), "edpl", mb, level, asof)
    ewpl = _loglog_fit(store, log, scored.select(c("_e").alias("x"), c("ob_w_ego").alias("y")), "ewpl", mb, level, asof)
    ok = (c("ob_n_cp") >= int(f["ob_min_cp"])) & c("_e").isNotNull()
    out = out.withColumn("_x", c("ob_n_cp").cast("double"))
    if edpl:
        pe, se = _outline(c("_e").cast("double"), edpl)
        out = (out.withColumn("_pe", F.when(ok, pe))
               .withColumn("ob_cp_links_expected", F.greatest(c("_pe") - c("ob_n_cp"), F.lit(0.0)))
               .withColumn("_on", F.abs(c("_e") - c("_pe")) < 0.5)   # links are whole numbers: under half a link is on the law
               .withColumn("ob_edpl_score", F.when(ok, F.when(c("_on"), F.lit(0.0)).otherwise(se)))
               .withColumn("ob_shape", F.when(ok & c("_on"), F.lit("as_predicted"))
                           .when(ok & (c("_e") < c("_pe")), F.lit("star_like"))
                           .when(ok & (c("_e") > c("_pe")), F.lit("clique_like"))))
    out = out.withColumn("_x", c("_e").cast("double"))
    if ewpl:
        pw, sw = _outline(c("ob_w_ego"), ewpl)
        out = out.withColumn("ob_w_expected", F.when(ok, pw)).withColumn("ob_ewpl_score", F.when(ok, sw))
    for k, t in OB_COLS.items():
        if k not in out.columns:
            out = out.withColumn(k, F.lit(None).cast(t))
    return out.select("node", *[c(k).cast(t).alias(k) for k, t in OB_COLS.items()])


FS_COLS = {"fs_block": "int", "fs_role": "string", "fs_block_parties": "int", "fs_block_score": "double",
           "fs_block_v": "double", "fs_v_in": "double", "fs_v_out": "double", "fs_kept_share": "double"}


def _fs_peel(am, mc, lam):
    """FlowScope's greedy peel (Li et al., AAAI 2020, Algorithm 1) for k = 3 layers, plain Python on the driver.

    am: [(source, middle, value)], mc: [(middle, destination, value)]. Sources and destinations are copies, so one
    account can sit in several layers. Node weight (the paper's Eq. 5): for a middle f - lambda/(1+lambda) q, with
    f/q the smaller/larger of its in- and out-value inside S; for a source or destination its value to or from
    middles in S. Each step removes the node with the smallest weight, updates its neighbours, and tracks
    g(S) = sum over middles of ((1+lambda) f - lambda q) / |S|; the S with the largest g seen is returned.
    Returns (g, {"A": set, "M": set, "C": set}) or (None, None) for an empty input."""
    import heapq
    if not am or not mc:
        return None, None
    am, mc = sorted(am), sorted(mc)
    ids, lay = {}, []

    def nid(layer, k):
        key = (layer, k)
        i = ids.get(key)
        if i is None:
            i = ids[key] = len(lay)
            lay.append(key)
        return i

    nbr, ins, outs = {}, {}, {}
    din, dout, deg = {}, {}, {}
    for a, m, v in am:
        ia, im = nid("A", a), nid("M", m)
        nbr.setdefault(ia, []).append((im, v))
        ins.setdefault(im, []).append((ia, v))
        deg[ia] = deg.get(ia, 0.0) + v
        din[im] = din.get(im, 0.0) + v
    for m, cc, v in mc:
        im, ic = nid("M", m), nid("C", cc)
        nbr.setdefault(ic, []).append((im, v))
        outs.setdefault(im, []).append((ic, v))
        deg[ic] = deg.get(ic, 0.0) + v
        dout[im] = dout.get(im, 0.0) + v
    n = len(lay)
    k1 = lam / (1.0 + lam)

    def fq(i):
        x, y = din.get(i, 0.0), dout.get(i, 0.0)
        return (x, y) if x <= y else (y, x)

    def weight(i):
        if lay[i][0] == "M":
            fi, qi = fq(i)
            return fi - k1 * qi
        return deg[i]

    def term(i):
        fi, qi = fq(i)
        return (1.0 + lam) * fi - lam * qi

    alive = [True] * n
    ver = [0] * n
    cnt = {"A": 0, "M": 0, "C": 0}
    num = 0.0
    for i in range(n):
        cnt[lay[i][0]] += 1
        if lay[i][0] == "M":
            num += term(i)
    heap = [(weight(i), i, 0) for i in range(n)]
    heapq.heapify(heap)
    size = n
    best_g, best_step = num / size, 0
    removed = []
    while min(cnt.values()) > 0 and heap:
        w, i, vv = heapq.heappop(heap)
        if not alive[i] or vv != ver[i]:
            continue
        alive[i] = False
        removed.append(i)
        size -= 1
        layer = lay[i][0]
        cnt[layer] -= 1
        if layer in ("A", "C"):
            side = din if layer == "A" else dout
            for m, v in nbr.get(i, ()):
                if alive[m]:
                    t0 = term(m)
                    side[m] -= v
                    num += term(m) - t0
                    ver[m] += 1
                    heapq.heappush(heap, (weight(m), m, ver[m]))
        else:
            num -= term(i)
            for j, v in ins.get(i, []) + outs.get(i, []):
                if alive[j]:
                    deg[j] -= v
                    ver[j] += 1
                    heapq.heappush(heap, (deg[j], j, ver[j]))
        if min(cnt.values()) == 0:
            break
        gs = num / size
        if gs > best_g:
            best_g, best_step = gs, len(removed)
    gone = set(removed[:best_step])
    S = {"A": set(), "M": set(), "C": set()}
    for i in range(n):
        if i not in gone:
            S[lay[i][0]].add(lay[i][1])
    return best_g, S


def _fs_refine(am, mc, S, lam, max_moves):
    """Local search after the greedy peel. NOT part of the paper (an AML-27 addition, switch fs_refine): one node
    at a time, add a neighbour of the set or drop a member, in any layer, taking the move that raises g most,
    until no move raises g or max_moves is reached. g is exact after every move. Motivation: the paper's greedy
    weighs sources and destinations by their degree, so when a middle's camouflage payers go first the middle
    looks like it pays out more than it receives and is peeled with them (AML-27 findings). Returns (g, S, moves)."""
    term = lambda x, y: (1.0 + lam) * min(x, y) - lam * max(x, y)  # noqa: E731
    outA, inM, outM, inC = {}, {}, {}, {}
    for a, m, v in am:
        outA.setdefault(a, []).append((m, v))
        inM.setdefault(m, []).append((a, v))
    for m, cc, v in mc:
        outM.setdefault(m, []).append((cc, v))
        inC.setdefault(cc, []).append((m, v))
    A, Mi, C = set(S["A"]), set(S["M"]), set(S["C"])
    din = {m: sum(v for a, v in inM.get(m, ()) if a in A) for m in Mi}
    dout = {m: sum(v for cc, v in outM.get(m, ()) if cc in C) for m in Mi}
    num = sum(term(din[m], dout[m]) for m in Mi)
    moves = 0
    while moves < max_moves:
        size = len(A) + len(Mi) + len(C)
        best_g, best = num / size, None
        near_m = {m for a in A for m, _ in outA.get(a, ())} | {m for cc in C for m, _ in inC.get(cc, ())}
        for m in sorted(near_m - Mi):
            x = sum(v for a, v in inM.get(m, ()) if a in A)
            y = sum(v for cc, v in outM.get(m, ()) if cc in C)
            d = term(x, y)
            if (num + d) / (size + 1) > best_g:
                best_g, best = (num + d) / (size + 1), ("+M", m, d, x, y)
        if len(Mi) > 1:
            for m in sorted(Mi):
                d = -term(din[m], dout[m])
                if (num + d) / (size - 1) > best_g:
                    best_g, best = (num + d) / (size - 1), ("-M", m, d, 0, 0)
        for layer, members, edges, side in (("A", A, outA, 0), ("C", C, inC, 1)):
            near = {n for m in Mi for n, _ in (inM if side == 0 else outM).get(m, ())}
            for n in sorted(near | members):
                inside = n in members
                if inside and len(members) == 1:
                    continue
                sgn = -1.0 if inside else 1.0
                d = 0.0
                for m, v in edges.get(n, ()):
                    if m in Mi:
                        x, y = din[m], dout[m]
                        d += (term(x + sgn * v, y) if side == 0 else term(x, y + sgn * v)) - term(x, y)
                ng = (num + d) / (size - 1 if inside else size + 1)
                if ng > best_g:
                    best_g, best = ng, (("-" if inside else "+") + layer, n, d, 0, 0)
        if best is None:
            break
        op, n, d, x, y = best
        num += d
        if op == "+M":
            Mi.add(n)
            din[n], dout[n] = x, y
        elif op == "-M":
            Mi.discard(n)
            din.pop(n, None)
            dout.pop(n, None)
        else:
            members, edges, side = (A, outA, 0) if op[1] == "A" else (C, inC, 1)
            sgn = 1.0 if op[0] == "+" else -1.0
            (members.add if sgn > 0 else members.discard)(n)
            for m, v in edges.get(n, ()):
                if m in Mi:
                    if side == 0:
                        din[m] += sgn * v
                    else:
                        dout[m] += sgn * v
        moves += 1
    return num / (len(A) + len(Mi) + len(C)), {"A": A, "M": Mi, "C": C}, moves


def _fs_blocks(am, mc, lam, k, refine=True, max_moves=200):
    """Up to k flows: peel (plus the optional refinement), keep the best set if g > 0, remove it, peel the rest
    (as the paper suggests). Returns [(g, S, stats, flow, moves)]: stats[node] = {"roles", "v_in", "v_out", "kept"};
    flow = sum of min(in, out) over middles; moves = refinement moves taken."""
    blocks = []
    for _ in range(int(k)):
        g, S = _fs_peel(am, mc, lam)
        moves = 0
        if S is not None and refine:
            g, S, moves = _fs_refine(am, mc, S, lam, max_moves)
        if S is None or g is None or g <= 0:
            break
        A, Mi, C = S["A"], S["M"], S["C"]
        st, mid_in, mid_out = {}, {}, {}

        def rec(node, role, vin=0.0, vout=0.0):
            s = st.setdefault(node, {"roles": set(), "v_in": 0.0, "v_out": 0.0, "kept": None})
            s["roles"].add(role)
            s["v_in"] += vin
            s["v_out"] += vout

        for a, m, v in am:
            if a in A and m in Mi:
                rec(a, "source", vout=v)
                mid_in[m] = mid_in.get(m, 0.0) + v
        for m, cc, v in mc:
            if m in Mi and cc in C:
                rec(cc, "destination", vin=v)
                mid_out[m] = mid_out.get(m, 0.0) + v
        flow = 0.0
        for m in Mi:
            vi, vo = mid_in.get(m, 0.0), mid_out.get(m, 0.0)
            rec(m, "middle", vin=vi, vout=vo)
            st[m]["kept"] = (vi - vo) / vi if vi > 0 else None
            flow += min(vi, vo)
        blocks.append((g, S, st, flow, moves))
        am = [x for x in am if x[0] not in A and x[1] not in Mi]
        mc = [x for x in mc if x[0] not in Mi and x[1] not in C]
        if not am or not mc:
            break
    return blocks


def _flowscope(spark, store, log, cfg, level, asof, e, hubs):
    """Feature group `flowscope` (AML-27): dense source -> pass-through -> destination flows (FlowScope, Li et al.,
    AAAI 2020, k = 3). Spark builds the candidate subgraph: hub-free edges over graph.window_months into and out of
    candidate middles (in and out value both >= fs_min_mid_usd, min/max >= fs_min_passthru). If it has at most
    fs_max_edges edges it is collected and peeled exactly on the driver (_fs_peel). Above the cap, Spark removes
    the lowest fs_prepeel_share of each layer by the paper's node weight per round (an adaptation, logged as
    flowscope_prepeel) until the candidate fits; if it still does not fit after fs_prepeel_max_rounds, the group
    is skipped with an ERROR event. With fs_refine (default on, not in the paper) a local search follows the greedy
    (_fs_refine). Up to fs_blocks flows are returned, best first; a party gets the first flow it belongs to.
    Measurements for a reader: the flow and each member's role and values, no thresholds."""
    f = cfg["features"]
    c = F.col
    lam, cap, share = float(f["fs_lambda"]), int(f["fs_max_edges"]), float(f["fs_prepeel_share"])
    e2 = _drop_hubs(e.select("src", "dst", "v"), hubs).where(c("src") != c("dst"))
    vin = e2.groupBy(c("dst").alias("node")).agg(F.sum("v").alias("vin"))
    vout = e2.groupBy(c("src").alias("node")).agg(F.sum("v").alias("vout"))
    lo, hi = F.least("vin", "vout"), F.greatest("vin", "vout")
    mids = (vin.join(vout, "node").where((lo >= float(f["fs_min_mid_usd"])) & (lo / hi >= float(f["fs_min_passthru"])))
            .select("node"))
    mids = store.checkpoint(mids)
    am = e2.join(mids.select(c("node").alias("dst")), "dst").select(F.lit("AM").alias("t"), c("src").alias("x"), c("dst").alias("y"), "v")
    mc = e2.join(mids.select(c("node").alias("src")), "src").select(F.lit("MC").alias("t"), c("src").alias("x"), c("dst").alias("y"), "v")
    E = store.checkpoint(am.unionByName(mc))
    n_e = E.count()
    log.info("graph", "flowscope_candidate", level=level, as_of=asof, middles=mids.count(), edges=n_e, cap=cap)
    rounds = 0
    while n_e > cap and rounds < int(f["fs_prepeel_max_rounds"]):
        rounds += 1
        AM, MC = E.where(c("t") == "AM"), E.where(c("t") == "MC")
        mi = AM.groupBy(c("y").alias("n")).agg(F.sum("v").alias("vi"))
        mo = MC.groupBy(c("x").alias("n")).agg(F.sum("v").alias("vo"))
        wm = (mi.join(mo, "n", "full").fillna(0.0, ["vi", "vo"])
              .select(F.lit("M").alias("layer"), "n", (F.least("vi", "vo") - F.lit(lam / (1 + lam)) * F.greatest("vi", "vo")).alias("w")))
        wa = AM.groupBy(c("x").alias("n")).agg(F.sum("v").alias("w")).select(F.lit("A").alias("layer"), "n", "w")
        wc = MC.groupBy(c("y").alias("n")).agg(F.sum("v").alias("w")).select(F.lit("C").alias("layer"), "n", "w")
        Wt = store.checkpoint(wm.unionByName(wa).unionByName(wc))
        cq = Wt.groupBy("layer").agg(F.percentile_approx("w", share, 10000).alias("cut"))
        cuts = {r["layer"]: r["cut"] for r in cq.collect()}  # portability-ok: three cut values
        # AML-37: when many weights tie at the layer's minimum the share-quantile equals it and `<=` would drop the
        # whole layer; such a layer is cut strictly (`<`) instead, which removes nothing when all weights are equal.
        above = _or([(c("layer") == k) & (c("w") > float(v)) for k, v in cuts.items()])
        kept = {r["layer"]: r["n"] for r in Wt.groupBy("layer").agg(_s(above).alias("n")).collect()}  # portability-ok: three counts
        strict = sorted(k for k in cuts if not kept.get(k))
        if strict:
            log.info("graph", "flowscope_prepeel_strict_cut", level=level, as_of=asof, round=rounds,
                     layers=",".join(strict), note="<= would empty the layer")
        cond = _or([(c("layer") == k) & ((c("w") < float(v)) if k in strict else (c("w") <= float(v)))
                    for k, v in cuts.items()])
        drop = Wt.where(cond)
        da = F.broadcast(drop.where(c("layer") == "A").select(c("n").alias("x")))
        dm = drop.where(c("layer") == "M").select("n")
        dc = F.broadcast(drop.where(c("layer") == "C").select(c("n").alias("y")))
        AM = AM.join(da, "x", "left_anti").join(dm.select(c("n").alias("y")), "y", "left_anti")
        MC = MC.join(dm.select(c("n").alias("x")), "x", "left_anti").join(dc, "y", "left_anti")
        E2 = store.checkpoint(AM.unionByName(MC))
        n2 = E2.count()
        log.info("graph", "flowscope_prepeel", level=level, as_of=asof, round=rounds, edges=n2, share=share)
        if n2 >= n_e:
            break
        E, n_e = E2, n2
    if n_e > cap:
        log.error("graph", "flowscope_skipped", level=level, as_of=asof, edges=n_e, cap=cap,
                  note="candidate subgraph above fs_max_edges after pre-peel; fs_* columns are null")
        return spark.createDataFrame([], "node bigint").select("node", *[F.lit(None).cast(t).alias(k) for k, t in FS_COLS.items()])
    t0 = time.time()
    rows = E.select("t", "x", "y", "v").collect()  # portability-ok: candidate subgraph capped at fs_max_edges
    am_l = [(r[1], r[2], float(r[3])) for r in rows if r[0] == "AM"]
    mc_l = [(r[1], r[2], float(r[3])) for r in rows if r[0] == "MC"]
    blocks = _fs_blocks(am_l, mc_l, lam, int(f["fs_blocks"]), bool(f["fs_refine"]), int(f["fs_refine_max_moves"]))
    out = {}
    for bi, (g, S, st, flow, moves) in enumerate(blocks, 1):
        parties = len(st)
        log.info("graph", "flowscope_block", level=level, as_of=asof, block=bi, score=g, sources=len(S["A"]),
                 middles=len(S["M"]), destinations=len(S["C"]), parties=parties, value=flow, refine_moves=moves)
        for node, s in st.items():
            if node not in out:
                out[node] = (int(node), bi, "+".join(sorted(s["roles"])), parties, float(g), float(flow),
                             float(s["v_in"]), float(s["v_out"]), s["kept"])
    log.info("graph", "flowscope_driver", level=level, as_of=asof, edges=len(rows), blocks=len(blocks),
             prepeel_rounds=rounds, secs=round(time.time() - t0, 2))
    schema = "node bigint, " + ", ".join("%s %s" % (k, t) for k, t in FS_COLS.items())
    return spark.createDataFrame(sorted(out.values()), schema)


# --------------------------------------------------------------------------- stage: score

def _eval_flags(df, defs, log, prefix_note):
    names = []
    for fl in defs:
        col = "flag_" + fl["name"]
        try:
            df = df.withColumn(col, F.coalesce(F.expr(fl["expr"]).cast("boolean"), F.lit(False)))
        except Exception as e:  # missing column (stage not run) or bad SQL: skip this flag, keep the run
            log.warn("score", "flag_skipped", flag=fl["name"], reason=str(e).split("\n")[0][:300], note=prefix_note)
            df = df.withColumn(col, F.lit(None).cast("boolean"))
        names.append(col)
    return df, names


def stage_score(spark, store, cfg, log, level, asof):
    sc = cfg["score"]
    A = _m_idx(asof)
    part = {"level": level, "as_of": asof}
    if cfg["sample"]["mode"] == "account_hash":
        log.warn("score", "sample_outputs_not_valid", level=level, as_of=asof,
                 columns=",".join(SAMPLE_NOT_VALID["score"]),
                 note="counterparties outside the sample carry no flags; network flags use graph columns not valid here")
    pf = (F.col("level") == level) & (F.col("as_of") == asof)
    df = store.read("snapshot").where(pf).drop("level", "as_of")
    if store.exists("graph") and asof in store.months_present("graph", level):
        df = df.join(store.read("graph").where(pf).drop("level", "as_of"), "node", "left")
    else:
        log.warn("score", "graph_missing", level=level, as_of=asof, note="net_* flags will be skipped")

    tot = F.col("flow_v_in_12m") + F.col("flow_v_out_12m")
    bands = df.groupBy("node_internal").agg(F.percentile_approx(tot, [i / 10.0 for i in range(1, 10)], 1000).alias("_bbp"))
    df = (df.join(F.broadcast(bands), "node_internal", "left")
          .withColumn("score_peer_band", F.expr("size(filter(_bbp, x -> x <= flow_v_in_12m + flow_v_out_12m))"))
          .drop("_bbp"))
    feats = [x for x in sc["percentile_features"] if x in df.columns]
    skipped = [x for x in sc["percentile_features"] if x not in df.columns]
    if skipped:
        log.warn("score", "percentile_features_missing", features=",".join(skipped))
    probs = [i / 100.0 for i in range(1, 100)]
    peer = ["node_internal", "score_peer_band"]
    bp = df.groupBy(*peer).agg(*[F.percentile_approx(F.col(x).cast("double"), probs, 1000).alias("_bp_" + x) for x in feats])
    bp = store.checkpoint(bp)
    df = df.join(F.broadcast(bp), peer, "left")
    for x in feats:   # mid-rank: a value tied with a mass of breakpoints (e.g. all zeros) lands mid-way, not at p99
        df = df.withColumn("p_" + x, F.when(F.col(x).isNotNull(), F.expr(
            "(size(filter(_bp_{0}, t -> t < {0})) + size(filter(_bp_{0}, t -> t <= {0}))) / 200D".format(x))))
    ext = float(sc["extreme_pctl"])
    df = df.withColumn("score_n_extreme", reduce(operator.add, [F.coalesce((F.col("p_" + x) >= ext).cast("int"), F.lit(0))
                                                                for x in feats]) if feats else F.lit(0))
    df = df.drop(*["_bp_" + x for x in feats])
    df, f1 = _eval_flags(df, sc["flags"], log, "round 1")
    df = df.withColumn("score_flag_count", reduce(operator.add, [F.coalesce(F.col(x).cast("int"), F.lit(0)) for x in f1])
                       if f1 else F.lit(0))
    df = store.checkpoint(df)

    # one-hop exposure to flagged counterparties, plus flag density of the party's component/community
    pm = (store.read("pm").where((F.col("level") == level) & F.col("month").isin(_months_back(asof, 12)))
          .where(F.col("m_idx") <= A).groupBy("src", "dst").agg(F.sum("v").alias("v")))
    flagged = df.where(F.col("score_flag_count") > 0).select(F.col("node").alias("cp"))
    und = (pm.select(F.col("src").alias("node"), F.col("dst").alias("cp"), "v")
           .unionByName(pm.select(F.col("dst").alias("node"), F.col("src").alias("cp"), "v")))
    exp = (und.join(flagged.withColumn("_f", F.lit(True)), "cp", "left")
           .groupBy("node").agg(F.countDistinct(F.when(F.col("_f"), F.col("cp"))).alias("exp_n_flagged_cp_12m"),
                                _s(F.col("_f").isNotNull(), F.col("v")).alias("exp_v_flagged_12m"),
                                _div(_s(F.col("_f").isNotNull(), F.col("v")), F.sum("v")).alias("exp_share_flagged_12m")))
    df = df.join(exp, "node", "left")
    for grp, name in (("net_comp_id", "exp_comp_flag_density"), ("net_comm_id", "exp_comm_flag_density")):
        if grp in df.columns:
            dens = (df.where(F.col(grp).isNotNull()).groupBy(grp)
                    .agg(F.avg((F.col("score_flag_count") > 0).cast("double")).alias(name)))
            df = df.join(dens, grp, "left")
        else:
            df = df.withColumn(name, F.lit(None).cast("double"))
    df = (df.withColumn("exp_n_flagged_cp_12m", F.coalesce(F.col("exp_n_flagged_cp_12m"), F.lit(0)))
          .withColumn("exp_v_flagged_12m", F.coalesce(F.col("exp_v_flagged_12m"), F.lit(0.0))))
    df, f2 = _eval_flags(df, sc["exposure_flags"], log, "round 2")
    df = df.withColumn("score_flag_count_total", F.col("score_flag_count") + (
        reduce(operator.add, [F.coalesce(F.col(x).cast("int"), F.lit(0)) for x in f2]) if f2 else F.lit(0)))

    keep = (["node", "score_peer_band"] + ["p_" + x for x in feats] + ["score_n_extreme"] + f1 + ["score_flag_count"]
            + ["exp_n_flagged_cp_12m", "exp_v_flagged_12m", "exp_share_flagged_12m", "exp_comp_flag_density",
               "exp_comm_flag_density"] + f2 + ["score_flag_count_total"])
    scores = df.select(*keep)
    tag = lambda d: d.withColumn("level", F.lit(level)).withColumn("as_of", F.lit(asof))
    _write(store, log, "score", tag(scores), "scores", ["level", "as_of"], part)

    bpl = bp.select(*peer, F.explode(F.array(*[F.struct(F.lit(x).alias("feature"), F.col("_bp_" + x).alias("breakpoints"))
                                              for x in feats])).alias("z")).select(*peer, "z.feature", "z.breakpoints")
    _write(store, log, "score", tag(bpl), "peer_breakpoints", ["level", "as_of"], part)

    s = store.read("scores").where(pf)
    n_all = s.count()
    prev = s.agg(*[_s(F.col(x)).alias(x) for x in f1 + f2]).first().asDict() if f1 + f2 else {}
    rows = [(x[5:], int(prev[x] or 0), float(prev[x] or 0) / max(n_all, 1)) for x in f1 + f2]
    log.info("score", "flag_prevalence", level=level, as_of=asof, parties=n_all,
             **{x[5:]: int(prev[x] or 0) for x in f1 + f2})
    prevalence = spark.createDataFrame(rows, "flag string, n_parties bigint, share double")
    _write(store, log, "score", tag(prevalence), "flag_prevalence", ["level", "as_of"], part)


# --------------------------------------------------------------------------- stage: publish

KEY_COLS = ["node", "node_id", "node_internal", "node_n_accounts", "run_id", "feature_set_version", "level", "as_of"]
RESOLVE = ["cp_top_in_12m", "cp_top_out_12m", "net_sim_top_partner"]

_DOC_TEXT = """
node | key | 64-bit key of the party (internal entity, or external account) or of the account, by level
node_id | key | Readable id: entity id for internal parties, account id for external parties and at account level
node_internal | key | True when the party/account belongs to an internal entity (an entity id was present)
node_n_accounts | key | Number of accounts seen for this node across loaded months
run_id | key | Run that produced the row
feature_set_version | key | txnfeat version
level | key | party or account
as_of | key | Snapshot month (features use data up to the end of this month only)
flow_n_in_1m | flow | Incoming transactions, as-of month
flow_n_in_3m | flow | Incoming transactions, last 3 months
flow_n_in_12m | flow | Incoming transactions, last 12 months
flow_n_out_1m | flow | Outgoing transactions, as-of month
flow_n_out_3m | flow | Outgoing transactions, last 3 months
flow_n_out_12m | flow | Outgoing transactions, last 12 months
flow_v_in_1m | flow | Incoming value (USD), as-of month
flow_v_in_3m | flow | Incoming value (USD), last 3 months
flow_v_in_12m | flow | Incoming value (USD), last 12 months
flow_v_out_1m | flow | Outgoing value (USD), as-of month
flow_v_out_3m | flow | Outgoing value (USD), last 3 months
flow_v_out_12m | flow | Outgoing value (USD), last 12 months
flow_net_12m | flow | Incoming minus outgoing value, 12 months
flow_passthru_12m | flow | min(in, out) / max(in, out) over 12 months; 1 = everything that comes in goes out
flow_passthru_3m | flow | Same over 3 months
flow_max_in_12m | flow | Largest single incoming transaction, 12 months
flow_max_out_12m | flow | Largest single outgoing transaction, 12 months
flow_size_ratio_out_in_12m | flow | Average outgoing size / average incoming size (high = collects small, pays big)
flow_z_v_in_1m | flow | Incoming value this month vs the party's own previous baseline_months (robust z-score)
flow_z_v_out_1m | flow | Outgoing value this month vs own baseline (robust z-score)
flow_z_n_in_1m | flow | Incoming count this month vs own baseline (robust z-score)
flow_z_n_out_1m | flow | Outgoing count this month vs own baseline (robust z-score)
flow_lift_v_in_1m | flow | Incoming value this month / (own baseline monthly mean + 1)
flow_lift_v_out_1m | flow | Outgoing value this month / (own baseline monthly mean + 1). z-scores and lifts use the baseline months loaded (up to baseline_months) and are null below min_baseline_months (AML-37)
amt_mean_in_12m | amount | Mean incoming amount (USD)
amt_mean_out_12m | amount | Mean outgoing amount (USD)
amt_cv_in_12m | amount | Coefficient of variation of incoming amounts (low = uniform amounts)
amt_cv_out_12m | amount | Coefficient of variation of outgoing amounts
amt_logsd_in_12m | amount | Standard deviation of log10 incoming amounts
amt_logsd_out_12m | amount | Standard deviation of log10 outgoing amounts
amt_attn_share_12m | amount | Share of transactions just below an attention amount (original currency)
amt_attn_share_in_12m | amount | Same, incoming only
amt_attn_share_out_12m | amount | Same, outgoing only
amt_round1k_share_in_12m | amount | Share of incoming amounts that are whole thousands (original currency)
amt_round1k_share_out_12m | amount | Share of outgoing amounts that are whole thousands (original currency)
amt_round100_share_12m | amount | Share of all amounts that are whole hundreds (original currency)
amt_benford_mad_12m | amount | Mean absolute deviation of first digits from Benford's law (null below benford_min_n)
amt_bin_entropy_12m | amount | Entropy of the half-decade amount histogram (low = amounts concentrated in one size band)
amt_bin_top_share_12m | amount | Share of transactions in the most common amount size band
cash_v_in_1m | cash | Cash deposited, as-of month
cash_v_in_3m | cash | Cash deposited, last 3 months
cash_v_in_12m | cash | Cash deposited, last 12 months
cash_v_out_12m | cash | Cash withdrawn, last 12 months
cash_n_in_12m | cash | Cash deposits count, 12 months
cash_n_out_12m | cash | Cash withdrawals count, 12 months
cash_share_in_12m | cash | Cash share of incoming value
cash_share_out_12m | cash | Cash share of outgoing value
cash_mean_in_12m | cash | Mean cash deposit
cash_z_v_in_1m | cash | Cash deposited this month vs own baseline (robust z-score)
cash_then_xb_share_12m | cash | Share of cash deposited that is matched by cross-border outflows within cash_xb_days (upper-bound proxy)
cash_split_days_12m | cash | Days where cash_window_days of deposits sum above the lowest attention amount while each deposit is below it
cash_max_7d_12m | cash | Largest cash total over any cash_window_days window
geo_xb_v_in_12m | geography | Cross-border incoming value
geo_xb_v_out_12m | geography | Cross-border outgoing value
geo_xb_v_out_1m | geography | Cross-border outgoing value, as-of month
geo_xb_share_in_12m | geography | Cross-border share of incoming value
geo_xb_share_out_12m | geography | Cross-border share of outgoing value
geo_z_v_xb_out_1m | geography | Cross-border outgoing value this month vs own baseline (robust z-score)
geo_hr_share_in_12m | geography | Share of incoming value from configured high-risk countries
geo_hr_share_out_12m | geography | Share of outgoing value to configured high-risk countries
geo_rare_share_in_12m | geography | Share of incoming value through country pairs used fewer than rare_corridor_max_txns times bank-wide (12m, scaled by loaded_months/12 during ramp-up; not valid in sample mode)
geo_rare_share_out_12m | geography | Same for outgoing value (scaled by loaded_months/12 during ramp-up; not valid in sample mode)
geo_rarity_mean_in_12m | geography | Value-weighted mean corridor rarity, -log10(corridor share of all bank transactions), incoming
geo_rarity_mean_out_12m | geography | Same, outgoing
geo_n_cty_out_12m | geography | Distinct counterparty countries, outgoing
geo_n_cty_in_12m | geography | Distinct counterparty countries, incoming
geo_new_cty_1m | geography | Counterparty countries first seen this month (null while history is under 3 months)
geo_home_cty | geography | Most frequent own-side country
geo_roundtrip_share_12m | geography | Share of foreign outflow value matched by inflows from the same foreign countries
ccy_n_12m | geography | Distinct currencies
type_n_12m | channel | Distinct transaction types
type_entropy_12m | channel | Value entropy across transaction types
self_n_12m | self | Transfers between the node's own accounts (party level; excluded from flows)
self_v_12m | self | Value of own-account transfers
self_share_12m | self | Own-account transfer value / (own-account + outgoing value)
time_months_active_12m | time | Months with any activity in the last 12
time_max_idle_hist | time | Longest run of idle months between active months inside history_months
time_idle_before_1m | time | Idle months immediately before the as-of month (null if not active this month or first activity)
time_reactivated_1m | time | Active this month after at least dormant_months idle months
time_first_day | time | First day seen (days since 1970-01-01), across loaded months
time_first_seen | time | First date seen across loaded months
time_age_days | time | Days between first seen and the end of the as-of month
time_age_censored | time | True when first seen in the first loaded month (real age is unknown)
time_new_1m | time | First seen in the as-of month
time_history_months | time | Loaded months available for the 12-month window (12 = full)
time_active_days_12m | time | Days with any activity
time_max_txn_day_12m | time | Most transactions on a single day
time_burst_ratio_12m | time | Max transactions per day / mean per active day
speed_rapid_share_12m | speed | Share of incoming value matched by outflows within rapid_days (upper-bound proxy)
speed_same_day_share_12m | speed | Share of incoming value matched by outflows on the same day
cp_n_out_12m | counterparty | Distinct counterparties paid
cp_n_in_12m | counterparty | Distinct counterparties paying in
cp_hhi_out_12m | counterparty | Concentration (HHI) of outgoing value across counterparties
cp_hhi_in_12m | counterparty | Concentration (HHI) of incoming value across counterparties
cp_top1_share_out_12m | counterparty | Share of outgoing value going to the largest counterparty
cp_top1_share_in_12m | counterparty | Share of incoming value from the largest counterparty
cp_top_out_12m | counterparty | Key of the largest outgoing counterparty
cp_top_in_12m | counterparty | Key of the largest incoming counterparty
cp_top_out_12m_id | counterparty | Readable id of the largest outgoing counterparty
cp_top_in_12m_id | counterparty | Readable id of the largest incoming counterparty
cp_oneoff_share_out_12m | counterparty | Share of paid counterparties with a single transaction
cp_oneoff_share_in_12m | counterparty | Share of paying counterparties with a single transaction
cp_n_out_1m | counterparty | Counterparties paid in the as-of month
cp_n_in_1m | counterparty | Counterparties paying in during the as-of month
cp_new_n_out_1m | counterparty | Counterparties paid this month for the first time within history_months
cp_new_n_in_1m | counterparty | Counterparties paying in for the first time within history_months
cp_new_share_out_1m | counterparty | New / all counterparties paid this month
cp_new_share_in_1m | counterparty | New / all counterparties paying in this month
cp_new_v_share_out_1m | counterparty | Share of this month's outgoing value going to new counterparties
cp_new_v_share_in_1m | counterparty | Share of this month's incoming value from new counterparties
cp_recip_n_12m | counterparty | Counterparties with two-way flows where the smaller direction is at least recip_min_ratio of the larger
cp_recip_v_12m | counterparty | Sum over counterparties of min(value out, value in)
cp_recip_share_12m | counterparty | cp_recip_v_12m / outgoing counterparty value
cp_regular_in_share_12m | counterparty | Share of incoming value from regular payers (>= regular_min_months, amount CV <= regular_max_cv); reassuring
cp_longstanding_share_12m | counterparty | Share of counterparty value with counterparties active >= regular_min_months; reassuring
net_deg | network | Distinct counterparties over graph.window_months (both directions)
net_deg_out | network | Distinct counterparties paid over graph.window_months
net_deg_in | network | Distinct counterparties paying in over graph.window_months
net_is_hub | network | Degree >= hub_degree_cap or listed in hub_accounts; excluded from graph algorithms
net_comp_id | network | Connected component of the significant, hub-free graph (key of its smallest member)
net_comp_size | network | Size of that component
net_comm_id | network | Community from weighted label propagation
net_comm_size | network | Size of that community
net_bridge_n_comms | network | Distinct other communities among neighbours (bridge proxy for betweenness)
net_bridge_share | network | Share of edge value with other communities
net_fan_in_max_w | network | Most distinct senders within one motif_days bucket
net_fan_out_max_w | network | Most distinct recipients within one motif_days bucket
net_gs_max_w | network | Max over buckets of min(senders, recipients) where in/out value balance >= conserve_lo (gather-scatter)
net_sg_src_n | network | Scatter-gather matches where the node is the source
net_sg_dst_n | network | Scatter-gather matches where the node is the target
net_sg_mid_n | network | Scatter-gather matches where the node is a middle account
net_pt_mid_n | network | Time-ordered two-hop paths through the node with conserved amount (pass-through hops)
net_pt_mid_v | network | Value passed on in those hops
net_cyc3_n | network | Time-ordered three-party cycles with conserved amounts that include the node
net_chain_max_hops | network | Longest conserved, fast chain the node is part of (2 = only two-hop paths)
net_chain_n | network | Chains of 3+ hops that include the node
net_sim_max_jaccard | network | Highest Jaccard overlap of counterparties with any other node
net_sim_max_shared | network | Most counterparties shared with any other node
net_sim_max_aa | network | Highest Adamic-Adar score (rare shared counterparties weigh more)
net_sim_n_partners | network | Nodes with Jaccard >= sim_partner_min_jaccard
net_sim_top_partner | network | Key of the most similar node
net_sim_top_partner_id | network | Readable id of the most similar node
sl_start_ratio_12m | shell_like | First active month's value (in + out) / mean value of the later active months. Near or above 1 = no ramp-up. Only for parties first seen inside the 12-month window after the first loaded month, with at least shell_min_active_months active months; null otherwise
sl_xb_transit_share_12m | shell_like | min(cross-border in, cross-border out) / max(total in, total out), 12 months. High = value comes in from abroad and goes out abroad through this bank (foreign-to-foreign transit)
sl_recurring_out_share_12m | shell_like | Share of outgoing counterparty value going to payees paid in at least regular_min_months months with amount CV <= regular_max_cv (payroll, rent, tax and supplier-like cycles). Low = no recurring payees. Null without outgoing payments; 0 for parties younger than regular_min_months
sl_first_funder_fanout_12m | shell_like | Other parties first seen in the 12-month window whose first incoming counterparty is the same as this party's. Null for parties not new in the window or with no incoming counterparty
sl_cohort_funder_n_12m | shell_like | Other new parties first seen within shell_cohort_days of this one that share at least one funding counterparty (counterparties linked to more than shell_cp_new_cap new parties are ignored). Null for parties not new in the window
sl_cohort_bene_n_12m | shell_like | Same for beneficiaries: other new parties starting together that pay at least one common counterparty
fs_block | flowscope | Rank (1 = densest) of the first source -> pass-through -> destination flow found by FlowScope over graph.window_months that includes this party; null if in none. Members of one flow share the number
fs_role | flowscope | Role(s) in that flow: source, middle (pass-through) and/or destination, joined with '+' when the party appears in several layers
fs_block_parties | flowscope | Distinct parties in that flow
fs_block_score | flowscope | FlowScope's objective for the flow: sum over middles of (1 + fs_lambda) x min(in, out) - fs_lambda x max(in, out), divided by the flow's layer nodes (USD per node). Higher = more value passed through with less kept or topped up
fs_block_v | flowscope | Value that passes through the flow's middle layer: sum over middles of min(value in from the flow's sources, value out to its destinations), USD
fs_v_in | flowscope | Value this party received inside the flow (as middle: from the flow's sources; as destination: from its middles), USD
fs_v_out | flowscope | Value this party sent inside the flow (as source: to the flow's middles; as middle: to its destinations), USD
fs_kept_share | flowscope | Middles only: (value in from the flow's sources - value out to its destinations) / value in. Near 0 = passes everything on; negative = paid out more than it received from the flow
pg_activity_band | peer_group | Activity band (0 to pg_activity_bands - 1, within internal/external) used as the block for the peer search; null when the party had fewer than pg_min_active_months active baseline months
pg_n_peers | peer_group | Peers found (at most pg_k): parties whose monthly in/out values and counts over the pg_baseline_months before the monitored months were closest
pg_peer_dist | peer_group | Root mean squared standardised distance to the peers over the baseline (small = the peers really behaved alike)
pg_t_v_out_1m | peer_group | Outgoing value in the as-of month against the peers' outgoing value that month: (own log value - peers' mean) / peers' spread (at least pg_sd_floor). Null when the peers were silent that month (fewer than pg_silent_share of them had any outgoing value); see pg_peers_silent_flag
pg_t_v_in_1m | peer_group | Same for incoming value (null when the peers had no incoming value that month)
pg_max_abs_t_monitor | peer_group | Largest absolute peer deviation (incoming or outgoing value) over the pg_monitor_months ending at the as-of month, counting only months and sides in which the peers were active (AML-28: silent-peer months are left out, they are reported by pg_peers_silent_*); null when every monitored month had silent peers
pg_max_t_signed_monitor | peer_group | That largest deviation with its sign: positive = above the peers, negative = below (for example, went quiet while the peers stayed active)
pg_max_t_side | peer_group | Which value that largest deviation is on: out (outgoing) or in (incoming)
pg_max_t_months_back | peer_group | Month of that largest deviation: 0 = the as-of month, 1 = the month before, and so on
pg_peers_silent_cells | peer_group | Monitored month-and-side cells (incoming and outgoing value in each of the pg_monitor_months) in which this party had value while its peers were silent (fewer than pg_silent_share of them had any value). AML-28: such cells carry no peer deviation because the peers' spread there is only the floor
pg_peers_silent_flag | peer_group | True when pg_peers_silent_cells is above 0: the party was active in a monitored month when its peers had nothing. Different from drifting away from active peers (pg_max_abs_t_monitor); the peer set may be a poor comparison, or the party really started something its peers did not
pg_peers_silent_value_max | peer_group | Largest value (currency units) the party had in such a silent-peer cell; null when there was none
pg_max_abs_t_incl_silent | peer_group | The AML-27 reading of the largest peer deviation, silent-peer months included (scored against the spread floor, so it is inflated there); kept only to compare with pg_max_abs_t_monitor, do not rank on it
pg_track_months | peer_group | Loaded baseline months in which both incoming and outgoing value stayed within pg_track_t spreads of the peers (unloaded months excluded, AML-38)
pg_ratio_v_out_1m | peer_group | Outgoing value in the as-of month / the peers' mean outgoing value that month
pg_ratio_v_in_1m | peer_group | Incoming value in the as-of month / the peers' mean incoming value that month
pg_peer_lift_v_out_1m | peer_group | The peers' mean outgoing value in the as-of month / their mean monthly outgoing value over loaded baseline months (near 1 = the peers stayed put; AML-38)
pg_peer_lift_v_in_1m | peer_group | Same for incoming value
ob_n_cp | oddball | Distinct counterparties over graph.window_months on the full graph, hubs included (same count as net_deg)
ob_cp_links | oddball | Pairs of this party's counterparties that also transact with each other (hub-free graph; links through a hub are not counted)
ob_cp_links_expected | oddball | Links among counterparties that the bank-wide law (egonet edges ~ C x counterparties^a, fitted on bin medians) predicts for this many counterparties
ob_edpl_score | oddball | OddBall out-line score on that law: max(actual, predicted) / min(actual, predicted) x ln(|actual - predicted| + 1) for egonet edges (counterparties + links); 0 when actual is within half a link of predicted. Null below ob_min_cp counterparties
ob_shape | oddball | star_like (fewer links among counterparties than predicted), clique_like (more) or as_predicted (within half a link); null below ob_min_cp counterparties
ob_w_ego | oddball | Value of the party's own edges (full graph) plus value exchanged among its counterparties (hub-free graph), USD
ob_w_expected | oddball | Neighbourhood value that the bank-wide law (egonet value ~ C x egonet edges^b) predicts for this many edges
ob_ewpl_score | oddball | OddBall out-line score on that law (high = much heavier or much lighter neighbourhood than its link count predicts)
score_peer_band | score | Activity decile (0-9) within internal/external, the peer group for percentiles
score_n_extreme | score | Percentile features at or above extreme_pctl within the peer group
score_flag_count | score | Round-1 flags raised
exp_n_flagged_cp_12m | exposure | Counterparties (12m) carrying at least one round-1 flag
exp_v_flagged_12m | exposure | Value exchanged with flagged counterparties
exp_share_flagged_12m | exposure | Share of counterparty value exchanged with flagged counterparties
exp_comp_flag_density | exposure | Share of flagged nodes in the node's component
exp_comm_flag_density | exposure | Share of flagged nodes in the node's community
score_flag_count_total | score | All flags raised (round 1 + exposure round)
"""


def _doc():
    out = {}
    for line in _DOC_TEXT.strip().splitlines():
        name, group, desc = [x.strip() for x in line.split("|", 2)]
        out[name] = (group, desc)
    return out


DOC = _doc()


def dictionary_rows(cfg, columns):
    """(column, group, description) for every column of the features table; unknown columns raise."""
    flags = {"flag_" + fl["name"]: fl.get("description", fl["expr"]) for fl in cfg["score"]["flags"] + cfg["score"]["exposure_flags"]}
    rows, missing = [], []
    for c in columns:
        if c in DOC:
            rows.append((c,) + DOC[c])
        elif c in flags:
            rows.append((c, "flag", flags[c]))
        elif c.startswith("p_") and c[2:] in DOC:
            rows.append((c, "percentile", "Mid-rank percentile (0-0.99) of %s within the peer group "
                                          "(internal/external x activity decile)" % c[2:]))
        else:
            missing.append(c)
    return rows, missing


def stage_publish(spark, store, cfg, log, level, asof):
    part = {"level": level, "as_of": asof}
    pf = (F.col("level") == level) & (F.col("as_of") == asof)
    w = store.read("snapshot").where(pf).drop("level", "as_of")
    for name in ("graph", "scores"):
        if store.exists(name) and asof in store.months_present(name, level):
            w = w.join(store.read(name).where(pf).drop("level", "as_of"), "node", "left")
        else:
            log.warn("publish", "input_missing", table=name, level=level, as_of=asof)
    d = store.read("directory").where(F.col("month") <= asof)
    if level == "account":
        nd = d.groupBy(F.col("acct_key").alias("node")).agg(F.min("acct_id").alias("node_id"))
    else:
        nd = d.groupBy(F.col("party_key").alias("node")).agg(F.min(F.coalesce("entity_id", "acct_id")).alias("node_id"))
    nd = store.checkpoint(nd)
    w = w.join(nd, "node", "left")
    for c in RESOLVE:
        if c in w.columns:
            w = w.join(nd.select(F.col("node").alias(c), F.col("node_id").alias(c + "_id")), c, "left")
    w = w.withColumn("run_id", F.lit(log.run_id)).withColumn("feature_set_version", F.lit(VERSION))

    rows, missing = dictionary_rows(cfg, [c for c in w.columns] + ["level", "as_of"])
    if missing:
        (log.error if cfg["run"]["strict_dictionary"] else log.warn)("publish", "undocumented_columns", columns=",".join(missing))
        if cfg["run"]["strict_dictionary"]:
            raise ContractError("columns without a dictionary entry: %s" % missing)
    first = [c for c in KEY_COLS if c in w.columns and c not in ("level", "as_of")]
    w = w.select(*first, *sorted(c for c in w.columns if c not in first))
    tag = lambda df: df.withColumn("level", F.lit(level)).withColumn("as_of", F.lit(asof))
    _write(store, log, "publish", tag(w), "features", ["level", "as_of"], part)

    fdefs = {"flag_" + fl["name"]: fl for fl in cfg["score"]["flags"] + cfg["score"]["exposure_flags"]}
    wf = store.read("features").where(pf)
    flag_cols = [c for c in wf.columns if c in fdefs]
    if flag_cols:
        items = []
        for c in flag_cols:
            ev = fdefs[c].get("evidence") or "node_id"
            try:
                wf.select(F.expr(ev))
                evc = F.expr(ev).cast("string")
            except Exception:
                log.warn("publish", "evidence_invalid", flag=c, expr=ev)
                evc = F.lit(None).cast("string")
            items.append(F.when(F.col(c), F.struct(F.lit(c[5:]).alias("flag"), evc.alias("evidence"))))
        fl = (wf.select("node", "node_id", "score_flag_count_total", F.explode(F.array(*items)).alias("f"))
              .where(F.col("f").isNotNull()).select("node", "node_id", "f.flag", "f.evidence", "score_flag_count_total"))
        _write(store, log, "publish", tag(fl), "flags_long", ["level", "as_of"], part)
    dct = spark.createDataFrame(rows, "column_name string, feature_group string, description string")
    _write(store, log, "publish", dct.withColumn("feature_set_version", F.lit(VERSION)), "dictionary", [], {})


# --------------------------------------------------------------------------- runner

STAGE_FN = {"ingest": stage_ingest, "base": stage_base, "snapshot": stage_snapshot, "graph": stage_graph,
            "score": stage_score, "publish": stage_publish}


def run(spark, config, store=None, source=None):
    """Run the configured stages. Returns the run id. `store`/`source` are for local tests only."""
    cfg = resolve_config(config)
    digest = hashlib.sha1(json.dumps(cfg, sort_keys=True, default=str).encode("utf-8")).hexdigest()
    run_id = time.strftime("%Y%m%dT%H%M%S") + "-" + digest[:6]
    log = RunLog(cfg["run"]["log_prefix"], run_id)
    for k, v in cfg["run"]["spark_sql_conf"].items():
        spark.conf.set(k, str(v))
    if store is None:
        store = HiveStore(spark, cfg, log)
    months = cfg["run"]["only_months"] or _months(cfg["months"]["start"], cfg["months"]["end"])
    asofs = _as_of_list(cfg)
    log.info("run", "start", version=VERSION, spark_version=spark.version, config_hash=digest[:12],
             stages=",".join(s for s in STAGES if s in cfg["run"]["stages"]), months="%s..%s" % (months[0], months[-1]),
             as_of=",".join(asofs), levels=",".join(cfg["levels"]), sample=cfg["sample"]["mode"],
             output=store.label(""), shuffle_partitions=spark.conf.get("spark.sql.shuffle.partitions"))
    t0 = time.time()
    try:
        for stage in STAGES:
            if stage not in cfg["run"]["stages"]:
                continue
            if stage in ("ingest", "base"):
                units = [((spark, store, cfg, log, m, source), {"month": m}) for m in months]
            else:
                units = [((spark, store, cfg, log, lv, a), {"level": lv, "as_of": a}) for a in asofs for lv in cfg["levels"]]
            for args, ctx in units:
                t = time.time()
                log.info(stage, "stage_start", **ctx)
                STAGE_FN[stage](*args)
                log.info(stage, "stage_end", secs=round(time.time() - t, 1), **ctx)
                store.append_log(log.drain())
        log.info("run", "end", secs=round(time.time() - t0, 1))
    except Exception as e:
        log.error("run", "failed", error=(type(e).__name__ + ": " + str(e).split("\n")[0])[:800])
        raise
    finally:
        try:
            store.append_log(log.drain())
        except Exception as e:  # never hide the original error behind a log-table failure
            print("%s|ERROR|run=%s|stage=run|event=run_log_write_failed|error=%s" % (log.prefix, run_id, _clean(e)), flush=True)
    return run_id
