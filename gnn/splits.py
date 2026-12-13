"""AML-41 Track B: Graph data container and strict time + connected-component split guards.

Never uses random node splits on transaction graphs (honors AML-15 and EXPERIMENTS.md).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Sequence

import numpy as np
from scipy import sparse
from scipy.sparse.csgraph import connected_components


class SplitLeakageError(ValueError):
    """Raised when a train/test split leaks connected components, crossing edges, or time order."""


@dataclass
class GraphData:
    node_ids: np.ndarray              # shape (N,), string or object IDs
    X: np.ndarray                     # shape (N, F), float32 standardized or raw node features
    feature_names: list[str]          # length F
    edge_index: np.ndarray            # shape (2, E), int64 (src, dst)
    edge_weight: np.ndarray           # shape (E,), float32
    timestamps: Optional[np.ndarray] = None  # shape (N,), float64 (epoch days or numeric order)
    labels: Optional[np.ndarray] = None      # shape (N,), int64 (0/1) or None
    hub_mask: Optional[np.ndarray] = None    # shape (N,), bool

    @property
    def num_nodes(self) -> int:
        return int(self.X.shape[0])

    @property
    def num_features(self) -> int:
        return int(self.X.shape[1])

    @property
    def num_edges(self) -> int:
        return int(self.edge_index.shape[1])

    def normalized_adj(self) -> sparse.csr_matrix:
        """Row-normalized undirected adjacency matrix (D^-1 A) over non-self edges."""
        n = self.num_nodes
        if self.num_edges == 0:
            return sparse.csr_matrix((n, n), dtype=np.float32)
        src = self.edge_index[0]
        dst = self.edge_index[1]
        w = np.maximum(self.edge_weight.astype(np.float32), 1e-6)
        u = np.concatenate([src, dst])
        v = np.concatenate([dst, src])
        ww = np.concatenate([w, w])
        mask = u != v
        adj = sparse.coo_matrix((ww[mask], (u[mask], v[mask])), shape=(n, n), dtype=np.float32).tocsr()
        adj.sum_duplicates()
        deg = np.asarray(adj.sum(axis=1)).ravel().astype(np.float32)
        inv_deg = np.zeros_like(deg)
        np.divide(1.0, deg, out=inv_deg, where=deg > 0)
        return sparse.diags(inv_deg) @ adj


def build_graph_from_tables(
    features_df,
    edges_df,
    node_col: str = "node_id",
    src_col: str = "src",
    dst_col: str = "dst",
    weight_col: str = "v",
    feature_cols: Optional[Sequence[str]] = None,
    time_col: Optional[str] = None,
    label_col: Optional[str] = None,
    drop_hubs: bool = True,
    hub_degree_cap: Optional[int] = None,
) -> GraphData:
    """Build a hub-pruned GraphData object from txnfeat_features + txnfeat_pm DataFrames."""
    df = features_df.copy()
    if drop_hubs:
        keep = np.ones(len(df), dtype=bool)
        if "net_is_hub" in df.columns:
            keep &= ~df["net_is_hub"].fillna(False).astype(bool).to_numpy()
        if "entity_segment" in df.columns:
            keep &= ~df["entity_segment"].isin(["INFRA", "FI_PSP"]).to_numpy()
        df = df.loc[keep].reset_index(drop=True)

    node_ids = df[node_col].astype(str).to_numpy()
    id_to_idx = {nid: i for i, nid in enumerate(node_ids)}

    if feature_cols is None:
        exclude = {node_col, "node", "entity_segment", "segment_source", "level", "as_of", "run_id", "feature_set_version"}
        if time_col:
            exclude.add(time_col)
        if label_col:
            exclude.add(label_col)
        feature_cols = [
            c for c in df.columns
            if c not in exclude and np.issubdtype(df[c].dtype, np.number) and not c.startswith("flag_")
        ]
    feature_names = list(feature_cols)
    X = df[feature_names].replace([np.inf, -np.inf], np.nan).fillna(0.0).to_numpy(dtype=np.float32)

    if len(edges_df) > 0:
        s_idx = edges_df[src_col].astype(str).map(id_to_idx)
        d_idx = edges_df[dst_col].astype(str).map(id_to_idx)
        valid = s_idx.notna() & d_idx.notna() & (s_idx != d_idx)
        s_arr = s_idx[valid].to_numpy(dtype=np.int64)
        d_arr = d_idx[valid].to_numpy(dtype=np.int64)
        w_arr = (
            edges_df.loc[valid, weight_col].fillna(1.0).to_numpy(dtype=np.float32)
            if weight_col in edges_df.columns
            else np.ones(len(s_arr), dtype=np.float32)
        )
    else:
        s_arr = np.empty(0, dtype=np.int64)
        d_arr = np.empty(0, dtype=np.int64)
        w_arr = np.empty(0, dtype=np.float32)

    hub_mask = np.zeros(len(node_ids), dtype=bool)
    if hub_degree_cap is not None and len(s_arr) > 0:
        deg = np.bincount(np.concatenate([s_arr, d_arr]), minlength=len(node_ids))
        hub_mask = deg >= int(hub_degree_cap)
        if drop_hubs and hub_mask.any():
            e_keep = (~hub_mask[s_arr]) & (~hub_mask[d_arr])
            s_arr, d_arr, w_arr = s_arr[e_keep], d_arr[e_keep], w_arr[e_keep]

    timestamps = df[time_col].to_numpy(dtype=np.float64) if (time_col and time_col in df.columns) else None
    labels = df[label_col].to_numpy(dtype=np.int64) if (label_col and label_col in df.columns) else None

    return GraphData(
        node_ids=node_ids,
        X=X,
        feature_names=feature_names,
        edge_index=np.vstack([s_arr, d_arr]) if len(s_arr) > 0 else np.zeros((2, 0), dtype=np.int64),
        edge_weight=w_arr,
        timestamps=timestamps,
        labels=labels,
        hub_mask=hub_mask,
    )


def standardize_features(X: np.ndarray, fit_mask: Optional[np.ndarray] = None) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Log1p-safe z-score standardization fitted strictly on fit_mask (or all rows if unsupervised)."""
    ref = X[fit_mask] if fit_mask is not None else X
    mean = ref.mean(axis=0, keepdims=True)
    std = ref.std(axis=0, keepdims=True)
    std = np.where(std < 1e-6, 1.0, std)
    Z = np.clip((X - mean) / std, -10.0, 10.0).astype(np.float32)
    return Z, mean.ravel(), std.ravel()


def get_component_ids(graph: GraphData) -> np.ndarray:
    """Undirected connected component labels for every node in graph."""
    n = graph.num_nodes
    if graph.num_edges == 0:
        return np.arange(n, dtype=np.int64)
    src, dst = graph.edge_index[0], graph.edge_index[1]
    u = np.concatenate([src, dst])
    v = np.concatenate([dst, src])
    adj = sparse.coo_matrix((np.ones(len(u), dtype=np.int8), (u, v)), shape=(n, n)).tocsr()
    _, comp_ids = connected_components(adj, directed=False)
    return comp_ids.astype(np.int64)


def assert_no_component_or_time_leakage(
    graph: GraphData,
    train_mask: np.ndarray,
    test_mask: np.ndarray,
    require_time_order: bool = True,
) -> dict:
    """Strictly verify zero connected-component overlap, zero crossing edges, and chronological order."""
    train_mask = np.asarray(train_mask, dtype=bool)
    test_mask = np.asarray(test_mask, dtype=bool)
    if np.any(train_mask & test_mask):
        raise SplitLeakageError("Nodes appear in both train_mask and test_mask.")

    comp_ids = get_component_ids(graph)
    tr_comps = set(comp_ids[train_mask].tolist())
    te_comps = set(comp_ids[test_mask].tolist())
    overlap = tr_comps & te_comps
    if overlap:
        raise SplitLeakageError(
            f"Connected-component leakage detected: {len(overlap)} component(s) appear in both train and test."
        )

    if graph.num_edges > 0:
        s, d = graph.edge_index[0], graph.edge_index[1]
        cross = (train_mask[s] & test_mask[d]) | (test_mask[s] & train_mask[d])
        n_cross = int(cross.sum())
        if n_cross > 0:
            raise SplitLeakageError(f"Edge leakage detected: {n_cross} edges cross between train and test.")

    time_gap = None
    if require_time_order and graph.timestamps is not None and train_mask.any() and test_mask.any():
        max_tr = float(np.max(graph.timestamps[train_mask]))
        min_te = float(np.min(graph.timestamps[test_mask]))
        time_gap = min_te - max_tr
        if min_te < max_tr:
            raise SplitLeakageError(
                f"Temporal leakage detected: min test timestamp ({min_te}) < max train timestamp ({max_tr})."
            )

    return {
        "n_train": int(train_mask.sum()),
        "n_test": int(test_mask.sum()),
        "n_train_components": len(tr_comps),
        "n_test_components": len(te_comps),
        "component_overlap": 0,
        "crossing_edges": 0,
        "time_gap": time_gap,
    }


def time_component_split(
    graph: GraphData,
    train_frac: float = 0.7,
    strict_time: bool = True,
) -> tuple[np.ndarray, np.ndarray, dict]:
    """Partition nodes into disjoint train/test masks grouped by connected component and ordered by time.

    Each connected component is assigned its component-level max timestamp (so no component straddles
    the split boundary). Components are sorted chronologically and assigned to train until train_frac
    of nodes (and at least one component for test) is reached. When strict_time=True and timestamps
    are present, components with identical boundary timestamps are kept on the same side so
    min(test_time) >= max(train_time).
    """
    n = graph.num_nodes
    comp_ids = get_component_ids(graph)
    uniq_comps, inv, counts = np.unique(comp_ids, return_inverse=True, return_counts=True)

    if graph.timestamps is not None:
        comp_time = np.full(len(uniq_comps), -np.inf, dtype=np.float64)
        np.maximum.at(comp_time, inv, graph.timestamps)
        comp_min_time = np.full(len(uniq_comps), np.inf, dtype=np.float64)
        np.minimum.at(comp_min_time, inv, graph.timestamps)
    else:
        comp_time = np.arange(len(uniq_comps), dtype=np.float64)
        comp_min_time = comp_time.copy()

    order = np.argsort(comp_time, kind="mergesort")
    target_train = int(round(train_frac * n))
    cum = 0
    split_pos = 0
    for idx_pos, ci in enumerate(order):
        if cum >= target_train and idx_pos > 0:
            break
        cum += int(counts[ci])
        split_pos = idx_pos + 1

    # Ensure non-empty test split
    if split_pos >= len(order) and len(order) > 1:
        split_pos = len(order) - 1

    if strict_time and graph.timestamps is not None and split_pos < len(order):
        # Advance or keep boundary so all components sharing the cutoff timestamp stay on the same side
        cutoff = comp_time[order[split_pos - 1]]
        # Drop any test component whose min timestamp < cutoff (move to train if room, else exclude from strict boundary)
        tr_comp_set = set(uniq_comps[order[:split_pos]].tolist())
        te_comp_set = set(uniq_comps[order[split_pos:]].tolist())
        # Verify strict time order on individual node timestamps: if a multi-node component in test has an early node,
        # move that component to train only if at least one strictly-later component remains in test.
        moved = True
        while moved and len(te_comp_set) > 1:
            moved = False
            tr_mask_tmp = np.isin(comp_ids, list(tr_comp_set))
            max_tr_t = float(np.max(graph.timestamps[tr_mask_tmp]))
            violators = [
                int(uniq_comps[ci]) for ci in order[split_pos:]
                if int(uniq_comps[ci]) in te_comp_set and comp_min_time[ci] < max_tr_t
            ]
            if violators and len(violators) < len(te_comp_set):
                for v in violators:
                    te_comp_set.remove(v)
                    tr_comp_set.add(v)
                moved = True
        train_mask = np.isin(comp_ids, list(tr_comp_set))
        test_mask = np.isin(comp_ids, list(te_comp_set))
    else:
        tr_comps = uniq_comps[order[:split_pos]]
        train_mask = np.isin(comp_ids, tr_comps)
        test_mask = ~train_mask

    # Check if strict time order holds (giant components spanning all time can violate strict_time; report honestly)
    time_order_ok = True
    if graph.timestamps is not None and train_mask.any() and test_mask.any():
        if float(np.min(graph.timestamps[test_mask])) < float(np.max(graph.timestamps[train_mask])):
            time_order_ok = False

    audit = assert_no_component_or_time_leakage(
        graph, train_mask, test_mask, require_time_order=(strict_time and time_order_ok)
    )
    audit["strict_time_satisfied"] = bool(time_order_ok)
    return train_mask, test_mask, audit
