# PySpark code recipe: flow-pattern flags on a transaction table. Edit CONFIG only.
# Reads <database>.<table>, writes result tables for Spark SQL / Dataiku; nothing leaves the cluster except what you query.
from pyspark.sql import SparkSession, Window, functions as F

# ------------------------------------------------------------------ CONFIG
SOURCE = "mydb.transactions"
COLS = {                      # canonical name -> your column name (the only remapping step). Names with spaces are
                              # fine: aml_slice_tx keeps them, and a Parquet saveAsTable with spaced names ran on
                              # Spark 3.3.2 (in-memory and Hive catalogs) without renaming (AML-37).
    "orig": "ORIGINATOR ACCOUNT",
    "benef": "BENEFICIARY ACCOUNT",
    "value": "AMOUNT",        # single common currency (e.g. USD/EUR equivalent): flow_recipe sums amounts directly and does NOT group by currency (AML-38)
    "ts": "TRANSACTION DATE",
}
OUT_DB = "mydb"               # results are saved as <OUT_DB>.<name>
OUT = {"edges": "aml_edges", "flags": "aml_account_flags", "matches": "aml_matches",
       "members": "aml_match_members", "slice": "aml_slice_tx"}
START, END = None, None       # optional window, e.g. "2026-01-01", "2026-04-01"; set 3-6 months on a first run (degree counts the whole window)
HUB_PCT, HUB_FLOOR = 0.999, 100   # flag accounts above the percentile AND with degree at least this (degree = payees + payers, so a two-way partner counts twice)
HUB_CAP = 500                 # ... and always flag degree >= this. Hubs leave the cycle2 (pairs), cycle3 (loops), and scatter-gather searches: raise it (1,000-2,000) once a run shows the join is comfortable (AML-37 review, AML-38)
MIN_MULES = 3                 # scatter-gather: distinct middle accounts
MID_CAP = 50                  # scatter-gather: middle accounts kept per match (smallest IDs; `mules` counts them all)
CYCLE_ALLOW_SAME_TS = False   # cycle2/cycle3 default to strict '<' (so date-only timestamps drop same-day pairs/loops, whereas scatter_gather uses '>='); set True to use '<=' on cycle2/cycle3 too (AML-38)
TOP_N, ROWS_PER_MATCH = 25, 500   # review slice size per pattern / per match
REREAD_EDGES = True           # continue from the saved edge table (recommended on a cluster)


# ------------------------------------------------------------------ PIPELINE
def run(raw, save, cfg=None):
    """raw: source DataFrame. save(df, key): persists a result table under OUT[key]."""
    rows = (raw.withColumn("_o", F.col(COLS["orig"]).cast("string"))
               .withColumn("_b", F.col(COLS["benef"]).cast("string"))
               .withColumn("_v", F.col(COLS["value"]).cast("double"))
               .withColumn("_t", F.to_timestamp(F.col(COLS["ts"])))
               .filter("_o is not null and _b is not null and _o <> _b"))
    if START: rows = rows.filter(F.col("_t") >= START)
    if END: rows = rows.filter(F.col("_t") < END)
    # AML-37: the edge build drops rows without a positive amount or a timestamp (reversals, fees, broken rows);
    # the review slice below still shows them. One extra pass over the source counts what was dropped and checks
    # whether timestamps are all midnight / date-only (AML-38).
    q = rows.agg(*[F.sum(F.when(c, 1).otherwise(0)).alias(n) for n, c in (
        ("rows", F.lit(True)), ("null_amount", F.col("_v").isNull()), ("zero_amount", F.col("_v") == 0),
        ("negative_amount", F.col("_v") < 0), ("null_timestamp", F.col("_t").isNull()),
        ("_valid_ts", F.col("_t").isNotNull()),
        ("_midnight_ts", F.col("_t").isNotNull() & (F.hour("_t") == 0) & (F.minute("_t") == 0) & (F.second("_t") == 0))
    )]).first()
    drop_keys = ("rows", "null_amount", "zero_amount", "negative_amount", "null_timestamp")
    print("flow_recipe edge_build_dropped " + " ".join("%s=%s" % (k, q[k] or 0) for k in drop_keys), flush=True)
    if (q["_valid_ts"] or 0) > 0 and (q["_midnight_ts"] or 0) == (q["_valid_ts"] or 0) and not CYCLE_ALLOW_SAME_TS:
        print("flow_recipe warn_date_only_timestamps rows=%s note=all timestamps are 00:00:00 (date-only); "
              "cycle2/cycle3 use strict '<' and drop same-day pairs/loops (scatter_gather uses '>='); "
              "set CYCLE_ALLOW_SAME_TS=True to include same-day cycles" % (q["_valid_ts"] or 0), flush=True)
    tx = rows.filter("_v > 0 and _t is not null")

    e = tx.groupBy(F.col("_o").alias("orig"), F.col("_b").alias("benef")).agg(
        F.count("*").alias("n"), F.sum("_v").alias("v"), F.min("_t").alias("t0"), F.max("_t").alias("t1"))
    save(e, "edges")
    if REREAD_EDGES:      # cut the lineage on a cluster: continue from the saved table
        e = e.sparkSession.table(f"{OUT_DB}.{OUT['edges']}")

    o = e.groupBy("orig").agg(F.count("*").alias("out_deg"), F.sum("v").alias("out_v")).withColumnRenamed("orig", "acct")
    i = e.groupBy("benef").agg(F.count("*").alias("in_deg"), F.sum("v").alias("in_v")).withColumnRenamed("benef", "acct")
    nodes = o.join(i, "acct", "full").na.fill(0).withColumn("deg", F.col("out_deg") + F.col("in_deg"))
    # AML-37: approxQuantile's rank error is relErr x accounts; at 0.001 the 99.9th percentile could come back as the
    # single largest degree, leaving every other hub in the joins below. 0.0001 keeps the cut at rank <= 0.9991,
    # below the maximum from about 1,100 accounts up, and HUB_CAP makes any account with HUB_CAP counterparties a hub.
    qs = nodes.approxQuantile("deg", [HUB_PCT], 0.0001)
    thr = max(HUB_FLOOR, min(qs[0] if qs else HUB_FLOOR, HUB_CAP))
    nodes = nodes.withColumn("hub", F.col("deg") >= thr)
    hq = nodes.agg(F.sum(F.col("hub").cast("int")).alias("n"), F.max("deg").alias("m")).first()
    print("flow_recipe hubs cutoff=%s hubs=%s max_degree=%s" % (thr, hq["n"] or 0, hq["m"]), flush=True)
    hubs = nodes.filter("hub").select("acct")
    cap = (e.join(F.broadcast(hubs.withColumnRenamed("acct", "orig")), "orig", "left_anti")
             .join(F.broadcast(hubs.withColumnRenamed("acct", "benef")), "benef", "left_anti"))
    x, y, z = cap.alias("x"), cap.alias("y"), cap.alias("z")

    # Cycles: "time-ordered" means each hop's first transfer comes before the next hop's last transfer (strict '<' by
    # default, or '<=' when CYCLE_ALLOW_SAME_TS=True for date-only inputs; scatter_gather always uses '>=').
    # The ID order (smaller ID first) only removes duplicates; the money may start at any member (AML-31 fix).
    # cycle2: one row per pair, found whichever side pays first; the path starts with the side that paid first.
    op = "<=" if CYCLE_ALLOW_SAME_TS else "<"
    c2 = (x.join(y, (F.col("x.orig") == F.col("y.benef")) & (F.col("x.benef") == F.col("y.orig")))
           .filter(f"x.orig < x.benef and (x.t0 {op} y.t1 or y.t0 {op} x.t1)")
           .select(F.lit("cycle2").alias("pattern"), F.array("x.orig", "x.benef").alias("a"),
                   F.least("x.v", "y.v").alias("score"),
                   F.when(F.expr(f"x.t0 {op} y.t1"), F.concat_ws(">", "x.orig", "x.benef", "x.orig"))
                    .otherwise(F.concat_ws(">", "x.benef", "x.orig", "x.benef")).alias("path")))
    # cycle3: x = A>B, y = B>C, z = C>A with A the smallest ID (one row per directed loop); kept if any of the
    # three rotations is time-ordered; the path starts where the money starts. A loop present in both directions
    # (A>B>C>A and A>C>B>A) gives two rows; match_id hashes this canonical order, so their ids differ.
    r_a = f"x.t0 {op} y.t1 and y.t0 {op} z.t1"
    r_b = f"y.t0 {op} z.t1 and z.t0 {op} x.t1"
    r_c = f"z.t0 {op} x.t1 and x.t0 {op} y.t1"
    c3 = (x.join(y, F.col("x.benef") == F.col("y.orig"))
           .join(z, (F.col("y.benef") == F.col("z.orig")) & (F.col("z.benef") == F.col("x.orig")))
           .filter(f"x.orig < x.benef and x.orig < y.benef and (({r_a}) or ({r_b}) or ({r_c}))")
           .select(F.lit("cycle3").alias("pattern"), F.array("x.orig", "x.benef", "y.benef").alias("a"),
                   F.least("x.v", "y.v", "z.v").alias("score"),
                   F.when(F.expr(r_a), F.concat_ws(">", "x.orig", "x.benef", "y.benef", "x.orig"))
                    .when(F.expr(r_b), F.concat_ws(">", "x.benef", "y.benef", "x.orig", "x.benef"))
                    .otherwise(F.concat_ws(">", "y.benef", "x.orig", "x.benef", "y.benef")).alias("path")))
    # scatter-gather: s pays several middles m that pay t. AML-37: a middle counts only if its out-leg is not before
    # its in-leg (last m>t transfer at or after the first s>m transfer), and at most MID_CAP middles (smallest IDs)
    # are collected per (s, t), so one match cannot build an unbounded array; `mules` still counts all of them.
    sw = Window.partitionBy("s", "t")
    sg = (x.join(y, F.col("x.benef") == F.col("y.orig")).filter("x.orig <> y.benef and y.t1 >= x.t0")
           .select(F.col("x.orig").alias("s"), F.col("y.benef").alias("t"), F.col("x.benef").alias("m"),
                   F.least("x.v", "y.v").alias("w"))
           .withColumn("_n", F.count(F.lit(1)).over(sw))
           .withColumn("_r", F.row_number().over(sw.orderBy("m")))
           .filter(F.col("_n") >= MIN_MULES)
           .groupBy("s", "t")
           .agg(F.max("_n").alias("mules"), F.collect_list(F.when(F.col("_r") <= MID_CAP, F.col("m"))).alias("mid"),
                F.sum("w").alias("score"))
           .join(e.select(F.col("orig").alias("s"), F.col("benef").alias("t")), ["s", "t"], "left_anti"))
    sgm = sg.select(F.lit("scatter_gather").alias("pattern"),
                    F.concat(F.array("s", "t"), F.array_sort("mid")).alias("a"), "score",
                    F.concat_ws(">", "s", F.concat(F.lit("["), F.col("mules").cast("string"), F.lit(" mules]")), "t").alias("path"),
                    F.concat(F.array("s", "t"), F.array_sort("mid")).alias("key"))

    # match_id hashes a key that is unique per match: a cycle's canonical member order (for a pair and an ascending
    # loop this is the sorted list, so those ids are unchanged), and for scatter-gather source, target, then the
    # middle accounts sorted (so two scatter-gathers over the same set of accounts, e.g. s>t and t>s, differ; above
    # MID_CAP middles only the first MID_CAP enter the key, which (s, t) already makes unique).
    m = (c2.withColumn("key", F.col("a")).unionByName(c3.withColumn("key", F.col("a"))).unionByName(sgm)
           .withColumn("match_id", F.concat_ws("-", "pattern", F.substring(F.sha2(F.concat_ws("|", "key"), 256), 1, 10)))
           .withColumn("n_accts", F.size("a")))
    save(m.select("match_id", "pattern", "score", "path", "n_accts", F.concat_ws(" ", "a").alias("accts")), "matches")

    members = m.select("match_id", "pattern", "score", F.explode("a").alias("acct"))
    save(members, "members")

    ends = lambda p: (members.filter(F.col("pattern") == p).groupBy("acct")
                      .agg(F.count("*").alias(p)))
    flags = (nodes.join(ends("cycle2"), "acct", "left").join(ends("cycle3"), "acct", "left")
                  .join(ends("scatter_gather"), "acct", "left").na.fill(0)
                  .withColumn("passthru", F.when(F.greatest("in_v", "out_v") > 0,
                              F.least("in_v", "out_v") / F.greatest("in_v", "out_v")).otherwise(0.0)))
    save(flags, "flags")

    w = Window.partitionBy("pattern").orderBy(F.desc("score"))
    top = m.withColumn("rk", F.row_number().over(w)).filter(F.col("rk") <= TOP_N).select("match_id", "a")
    mem = top.select("match_id", F.explode("a").alias("acct")).distinct()
    pairs = (mem.alias("p").join(mem.alias("q"), "match_id")
                .select("match_id", F.col("p.acct").alias("_o"), F.col("q.acct").alias("_b")))
    sl = rows.join(pairs, ["_o", "_b"])     # all rows between members, including those the edge build dropped
    r = Window.partitionBy("match_id").orderBy(F.desc("_v"))
    sl = sl.withColumn("_r", F.row_number().over(r)).filter(F.col("_r") <= ROWS_PER_MATCH)
    save(sl.select("match_id", *raw.columns), "slice")      # original column names kept


# ------------------------------------------------------------------ RECIPE BODY
if __name__ == "__main__":
    spark = SparkSession.builder.getOrCreate()
    # Dataiku: replace spark.table(...) with dkuspark.get_dataframe(sqlContext, dataiku.Dataset("<name>")) and
    # the save() body with dkuspark.write_with_schema(dataiku.Dataset(OUT[key]), df).
    def save(df, key):
        df.write.mode("overwrite").saveAsTable(f"{OUT_DB}.{OUT[key]}")
    run(spark.table(SOURCE), save)
