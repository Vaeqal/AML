# AML — Portable PySpark Recipes, Graph/GNN Modules & Synthetic Typology Apps

A self-contained, privacy-clean collection of label-free anti-money laundering (AML) investigative tools:

1. **Portable PySpark Recipes (pure JVM / Catalyst SQL, zero executor-side Python)**
   - [`txnfeat/`](txnfeat/) — Wide per-party transaction feature table (~200 columns: flows, velocity, cash, geography, counterparties, network motifs, similarity, peer groups, FlowScope, OddBall, ReFeX, Personalized PageRank, CubeFlow, multilingual legal-form entity resolution, tiered FI/corporate stratification, and SQL-configurable flags). See [`docs/TXNFEAT_GUIDE.md`](docs/TXNFEAT_GUIDE.md).
   - [`flow_recipe/`](flow_recipe/) — Standalone PySpark flow-pattern detector (`cycle2`, `cycle3`, `scatter_gather`) with hub guards, currency/timestamp checks, and investigator review slices. See [`docs/FLOW_RECIPE.md`](docs/FLOW_RECIPE.md).
2. **Portable Python / PyTorch Graph & GNN Module**
   - [`gnn/`](gnn/) — Unsupervised `DominantGAE` (attribute + negative-sampled structure reconstruction), supervised `GraphSAGEClassifier` and `GATClassifier` baselines for known-typology hunts, leak-free connected-component chronological splits (`splits.py`), and node/edge attribution explanations (`explain.py`). Runs on PyTorch (`cuda` or CPU) with an automatic pure NumPy/SciPy fallback when `torch` is absent. See [`gnn/README.md`](gnn/README.md).
3. **Offline Interactive Synthetic Typology Apps**
   - [`apps/scheme_viewer.html`](apps/scheme_viewer.html) — Self-contained dark-theme interactive viewer covering 89 money-laundering typology schemes across 122 synthetic (`[SYN]`) placeholder institutions, with one-institution visibility lenses and localised subnetwork views.
   - [`apps/scheme_library.html`](apps/scheme_library.html) — Self-contained scheme library with search, side-by-side scheme comparison, and institution-across-library visibility tables.

## Repository Layout

```text
.
├── README.md
├── apps/
│   ├── scheme_library.html
│   └── scheme_viewer.html
├── docs/
│   ├── FLOW_RECIPE.md
│   └── TXNFEAT_GUIDE.md
├── flow_recipe/
│   └── flow_recipe.py
├── gnn/
│   ├── README.md
│   ├── __init__.py
│   ├── explain.py
│   ├── models.py
│   └── splits.py
└── txnfeat/
    ├── legal_forms.json
    ├── recipe_txnfeat.py
    └── txnfeat.py
```

## Portability & Safety Guarantees

- **Zero executor-side Python in Spark recipes:** `txnfeat/txnfeat.py`, `txnfeat/recipe_txnfeat.py`, and `flow_recipe/flow_recipe.py` contain zero `udf`, `pandas_udf`, `createDataFrame`, `parallelize`, `rdd`, `toPandas`, `mapPartitions`, or `foreach` calls. All distributed work executes in the Spark JVM via Catalyst expressions.
- **Offline interactive apps:** Both HTML apps are completely self-contained, make zero external network requests, and use `[SYN]`-prefixed placeholder institution names paired with public regulatory typology citations.
- **No private data:** This repository contains zero real customer, account, transaction, or internal cluster-sizing data.

## Claim Bounds

All features, flags, structural anomalies, and graph rankings produced by these tools are **investigative leads and prioritization signals**, not risk labels, compliance determinations, or evidence of wrongdoing. Ownership or common-control groupings are structural hypotheses that require human investigation.
