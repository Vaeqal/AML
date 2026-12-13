"""AML-41 Track B: Portable Python / PyTorch GNN module for JupyterHub & GPU environments.

Consumes `txnfeat_features` + hub-pruned `txnfeat_pm` edges, enforces time + connected-component
grouped splits (never random node splits), and pairs every GNN score with top-k feature and
neighbor-edge investigator evidence strings.
"""
from .explain import ATTRIBUTION_SCHEMA, explain_node_scores, validate_attribution_records
from .models import (
    HAS_TORCH,
    DominantGAE,
    GATClassifier,
    GraphSAGEClassifier,
    compute_refex_features_local,
    get_backend,
)
from .splits import (
    GraphData,
    SplitLeakageError,
    assert_no_component_or_time_leakage,
    build_graph_from_tables,
    get_component_ids,
    standardize_features,
    time_component_split,
)

__all__ = [
    "ATTRIBUTION_SCHEMA",
    "HAS_TORCH",
    "DominantGAE",
    "GATClassifier",
    "GraphData",
    "GraphSAGEClassifier",
    "SplitLeakageError",
    "assert_no_component_or_time_leakage",
    "build_graph_from_tables",
    "compute_refex_features_local",
    "explain_node_scores",
    "get_backend",
    "get_component_ids",
    "standardize_features",
    "time_component_split",
    "validate_attribution_records",
]
