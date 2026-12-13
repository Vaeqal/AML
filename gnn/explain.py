"""AML-41 Track B: Top-k feature & neighbor-edge attribution with explicit output schema.

Every high-scoring node emits structured JSON-validatable attribution records AND a concise
investigator-readable evidence string (honoring docs/TEAM_CONTEXT.md: human-verifiable evidence,
never opaque black-box scores).
"""
from __future__ import annotations

from typing import Any, Optional

import numpy as np

from .models import DominantGAE, GATClassifier, GraphSAGEClassifier, _sigmoid, _undirected_edges
from .splits import GraphData

ATTRIBUTION_SCHEMA: dict[str, Any] = {
    "type": "array",
    "items": {
        "type": "object",
        "required": ["rank", "node_id", "score", "model_type", "top_features", "top_neighbors", "evidence_string"],
        "properties": {
            "rank": {"type": "integer", "minimum": 1},
            "node_id": {"type": "string", "minLength": 1},
            "score": {"type": "number"},
            "model_type": {"type": "string", "minLength": 1},
            "top_features": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["feature", "z_value", "contribution"],
                    "properties": {
                        "feature": {"type": "string"},
                        "z_value": {"type": "number"},
                        "contribution": {"type": "number"},
                    },
                },
            },
            "top_neighbors": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["neighbor_id", "edge_weight", "edge_attribution"],
                    "properties": {
                        "neighbor_id": {"type": "string"},
                        "edge_weight": {"type": "number"},
                        "edge_attribution": {"type": "number"},
                    },
                },
            },
            "evidence_string": {"type": "string", "minLength": 1},
        },
    },
}


def validate_attribution_records(records: list[dict[str, Any]]) -> None:
    """Validate attribution output against ATTRIBUTION_SCHEMA (no external dependency required)."""
    if not isinstance(records, list):
        raise ValueError("Attribution output must be a list of dicts.")
    req_top = {"rank", "node_id", "score", "model_type", "top_features", "top_neighbors", "evidence_string"}
    for i, rec in enumerate(records):
        if not isinstance(rec, dict):
            raise ValueError(f"Record {i} is not a dict.")
        missing = req_top - set(rec.keys())
        if missing:
            raise ValueError(f"Record {i} missing required keys: {sorted(missing)}")
        if not isinstance(rec["rank"], int) or rec["rank"] < 1:
            raise ValueError(f"Record {i} invalid rank: {rec['rank']!r}")
        if not isinstance(rec["node_id"], str) or not rec["node_id"]:
            raise ValueError(f"Record {i} invalid node_id: {rec['node_id']!r}")
        if not isinstance(rec["score"], (int, float)) or not np.isfinite(rec["score"]):
            raise ValueError(f"Record {i} non-finite score: {rec['score']!r}")
        if not isinstance(rec["evidence_string"], str) or not rec["evidence_string"].strip():
            raise ValueError(f"Record {i} empty evidence_string.")
        for tf in rec["top_features"]:
            if not {"feature", "z_value", "contribution"} <= set(tf.keys()):
                raise ValueError(f"Record {i} malformed top_features entry: {tf}")
        for tn in rec["top_neighbors"]:
            if not {"neighbor_id", "edge_weight", "edge_attribution"} <= set(tn.keys()):
                raise ValueError(f"Record {i} malformed top_neighbors entry: {tn}")


def explain_node_scores(
    graph: GraphData,
    scores: np.ndarray,
    model: Any,
    top_k_nodes: int = 20,
    top_k_features: int = 3,
    top_k_neighbors: int = 3,
    node_mask: Optional[np.ndarray] = None,
) -> list[dict[str, Any]]:
    """Generate top-k feature & neighbor-edge attributions and evidence strings for top-scoring nodes."""
    scores = np.asarray(scores, dtype=np.float64)
    n = graph.num_nodes
    cand = np.where(node_mask)[0] if node_mask is not None else np.arange(n)
    if len(cand) == 0:
        return []
    order = cand[np.argsort(-scores[cand], kind="mergesort")[:top_k_nodes]]

    # 1. Per-node feature attribution matrix (N, F)
    if isinstance(model, DominantGAE):
        if model._last_X_hat is None:
            model.score(graph)
        feat_attr = (graph.X - model._last_X_hat) ** 2
        model_type = "DominantGAE"
    elif isinstance(model, (GraphSAGEClassifier, GATClassifier)):
        grads = model.input_gradients(graph)
        feat_attr = np.abs(grads * graph.X)
        model_type = type(model).__name__
    else:
        feat_attr = np.abs(graph.X)
        model_type = type(model).__name__

    # 2. Per-edge neighbor attribution lookup
    u, v, w = _undirected_edges(graph)
    edge_score = np.zeros(len(u), dtype=np.float64)
    if len(u) > 0:
        if isinstance(model, DominantGAE) and model._last_Z is not None:
            Z = model._last_Z
            edge_score = -np.log(np.clip(_sigmoid(np.sum(Z[u] * Z[v], axis=1)), 1e-7, 1.0))
        elif isinstance(model, GATClassifier) and model._last_edge_alpha is not None:
            eu, ev, alpha = model._last_edge_alpha
            if len(alpha) == len(u):
                edge_score = alpha.astype(np.float64)
            else:
                edge_score = np.log1p(np.maximum(w, 0.0))
        else:
            # GraphSAGE / generic: neighbor score * log1p(edge_weight)
            edge_score = np.maximum(scores[v], 0.0) * np.log1p(np.maximum(w, 0.0))

    # Index outgoing edges only for the requested top_k_nodes
    target_set = set(int(i) for i in order)
    adj_list: dict[int, list[tuple[int, float, float]]] = {int(i): [] for i in order}
    for idx_e in range(len(u)):
        ui = int(u[idx_e])
        if ui in target_set:
            adj_list[ui].append((int(v[idx_e]), float(w[idx_e]), float(edge_score[idx_e])))

    records: list[dict[str, Any]] = []
    for rank, ni in enumerate(order, 1):
        ni_int = int(ni)
        fa = feat_attr[ni_int]
        f_idx = np.argsort(-fa, kind="mergesort")[:top_k_features]
        top_feats = [
            {
                "feature": graph.feature_names[int(j)],
                "z_value": round(float(graph.X[ni_int, int(j)]), 3),
                "contribution": round(float(fa[int(j)]), 4),
            }
            for j in f_idx
        ]

        # Deduplicate neighbors keeping highest attribution
        best_nb: dict[int, tuple[float, float]] = {}
        for nb_i, ew, ea in adj_list[ni_int]:
            prev = best_nb.get(nb_i)
            if prev is None or ea > prev[1]:
                best_nb[nb_i] = (ew, ea)
        sorted_nb = sorted(best_nb.items(), key=lambda kv: (-kv[1][1], kv[0]))[:top_k_neighbors]
        top_nbs = [
            {
                "neighbor_id": str(graph.node_ids[nb_i]),
                "edge_weight": round(float(ew), 2),
                "edge_attribution": round(float(ea), 4),
            }
            for nb_i, (ew, ea) in sorted_nb
        ]

        f_str = ", ".join(f"{tf['feature']} ({tf['z_value']:+.2f}s, attr={tf['contribution']:.2f})" for tf in top_feats)
        if top_nbs:
            n_str = ", ".join(
                f"{tn['neighbor_id']} (w={tn['edge_weight']:.0f}, attr={tn['edge_attribution']:.2f})"
                for tn in top_nbs
            )
        else:
            n_str = "none (isolated after hub pruning)"
        evidence = f"node={graph.node_ids[ni_int]} score={float(scores[ni_int]):.3f} | features: {f_str} | neighbors: {n_str}"

        records.append({
            "rank": rank,
            "node_id": str(graph.node_ids[ni_int]),
            "score": round(float(scores[ni_int]), 6),
            "model_type": model_type,
            "top_features": top_feats,
            "top_neighbors": top_nbs,
            "evidence_string": evidence,
        })

    validate_attribution_records(records)
    return records
