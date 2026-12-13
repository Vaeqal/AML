# `gnn/` — Portable Python / PyTorch GNN Module

Portable graph anomaly detection and supervised known-typology GNN baselines designed for
JupyterHub / Python / GPU workbenches consuming `txnfeat_features` and hub-pruned `txnfeat_pm`
edges.

## Components

- **`DominantGAE`** (`models.py`): Self-supervised / unsupervised Graph Autoencoder
  (DOMINANT-style attribute + $O(|E|)$ negative-sampled structure reconstruction) for proactive
  unknown-risk hunting without SAR labels.
- **`GraphSAGEClassifier` & `GATClassifier`** (`models.py`): Supervised 2-layer message-passing
  baselines strictly scoped to known-typology hunts (e.g., confirmed mules), benchmarked directly
  against tabular (`HistGradientBoostingClassifier`) + Spark-equivalent `ReFeX`.
- **`time_component_split` & `assert_no_component_or_time_leakage`** (`splits.py`): Enforces
  connected-component-grouped chronological splits so no connected component, edge, or time
  boundary leaks between train and test.
- **`explain_node_scores`** (`explain.py`): Emits schema-validated top-$k$ feature and
  neighbor-edge attributions plus investigator-readable evidence strings for every top-ranked node.

## Backend Note

- When `torch` is installed (e.g., JupyterHub/GPU workbench), `DominantGAE` and `GraphSAGEClassifier`
  automatically run pure PyTorch sparse-tensor message passing (`cuda` when available, zero
  PyTorch Geometric / DGL dependency bloat).
- When `torch` is absent (e.g., offline CPU `.venv`), the module automatically runs exact
  analytical-backprop NumPy/SciPy sparse message passing with Adam, preserving identical
  architectures, determinism, and attribution schemas.

## Claim Bounds

Outputs are investigative prioritization signals and structural anomaly rankings, never risk
labels or evidence of crime. Synthetic benchmark metrics do not represent production accuracy.
