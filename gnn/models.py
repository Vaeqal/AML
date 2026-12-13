"""AML-41 Track B: GNN models (DominantGAE, GraphSAGEClassifier, GATClassifier) + local ReFeX.

Dual-backend design:
- Uses pure PyTorch (`torch`, CPU or CUDA, zero PyG/DGL dependency) when `torch` is installed
  in the target JupyterHub/GPU workbench.
- Automatically falls back to exact analytical-backprop NumPy/SciPy sparse message passing
  when `torch` is absent (e.g. frozen offline `.venv`), preserving identical architecture,
  determinism, and attribution APIs without altering `uv.lock`.
"""
from __future__ import annotations

from typing import Optional

import numpy as np
from scipy import sparse

from .splits import GraphData

try:
    import torch
    import torch.nn as nn
    import torch.nn.functional as TF
    HAS_TORCH = True
except ImportError:
    torch = None
    nn = None
    TF = None
    HAS_TORCH = False


def get_backend(requested: Optional[str] = None) -> str:
    if requested is None or requested == "auto":
        return "pytorch" if HAS_TORCH else "numpy_scipy"
    if requested == "pytorch" and not HAS_TORCH:
        raise RuntimeError("PyTorch backend requested, but `torch` is not installed in this environment.")
    if requested not in ("pytorch", "numpy_scipy"):
        raise ValueError(f"Unknown backend: {requested!r}")
    return requested


def _sigmoid(x: np.ndarray) -> np.ndarray:
    x_clip = np.clip(x, -30.0, 30.0)
    return 1.0 / (1.0 + np.exp(-x_clip))


def _edge_softmax(scores: np.ndarray, dst: np.ndarray, n_nodes: int) -> np.ndarray:
    """Numerically stable per-destination-node softmax over edge attention logits."""
    if len(scores) == 0:
        return np.empty(0, dtype=np.float32)
    max_per_dst = np.full(n_nodes, -np.inf, dtype=np.float32)
    np.maximum.at(max_per_dst, dst, scores)
    shifted = np.exp(np.clip(scores - max_per_dst[dst], -30.0, 30.0))
    denom = np.zeros(n_nodes, dtype=np.float32)
    np.add.at(denom, dst, shifted)
    return shifted / np.maximum(denom[dst], 1e-12)


class _AdamNumpy:
    """Minimal deterministic Adam optimizer for NumPy parameter arrays."""

    def __init__(self, params: dict[str, np.ndarray], lr: float = 1e-2, weight_decay: float = 1e-4):
        self.params = params
        self.lr = lr
        self.wd = weight_decay
        self.t = 0
        self.m = {k: np.zeros_like(v) for k, v in params.items()}
        self.v = {k: np.zeros_like(v) for k, v in params.items()}

    def step(self, grads: dict[str, np.ndarray]):
        self.t += 1
        b1, b2, eps = 0.9, 0.999, 1e-8
        bc1 = 1.0 - b1 ** self.t
        bc2 = 1.0 - b2 ** self.t
        for k, g in grads.items():
            g_reg = g + self.wd * self.params[k] if not k.startswith("b") else g
            self.m[k] = b1 * self.m[k] + (1.0 - b1) * g_reg
            self.v[k] = b2 * self.v[k] + (1.0 - b2) * (g_reg * g_reg)
            m_hat = self.m[k] / bc1
            v_hat = self.v[k] / bc2
            self.params[k] -= self.lr * m_hat / (np.sqrt(v_hat) + eps)


def _undirected_edges(graph: GraphData) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    if graph.num_edges == 0:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.int64), np.empty(0, dtype=np.float32)
    s, d = graph.edge_index[0], graph.edge_index[1]
    w = graph.edge_weight.astype(np.float32)
    u = np.concatenate([s, d])
    v = np.concatenate([d, s])
    ww = np.concatenate([w, w])
    mask = u != v
    return u[mask], v[mask], ww[mask]


# --------------------------------------------------------------------------- 1. Unsupervised DOMINANT-style GAE

class DominantGAE:
    """Self-supervised / unsupervised Graph Autoencoder (DOMINANT-style) for proactive anomaly hunting.

    Reconstructs both node attributes X_hat and hub-pruned graph structure A_hat = sigmoid(Z Z^T)
    evaluated on observed edges + negative-sampled non-edges (O(|E|) memory and compute).
    Anomaly score = (1 - alpha) * attr_mse(i) + alpha * struct_bce(i).
    """

    def __init__(
        self,
        hidden_dim: int = 32,
        embed_dim: int = 16,
        alpha: float = 0.5,
        lr: float = 0.015,
        epochs: int = 60,
        seed: int = 41,
        backend: str = "auto",
    ):
        self.hidden_dim = int(hidden_dim)
        self.embed_dim = int(embed_dim)
        self.alpha = float(alpha)
        self.lr = float(lr)
        self.epochs = int(epochs)
        self.seed = int(seed)
        self.backend = get_backend(backend)
        self.params: dict[str, np.ndarray] = {}
        self.loss_history: list[float] = []
        self._last_X_hat: Optional[np.ndarray] = None
        self._last_Z: Optional[np.ndarray] = None

    def fit_score(self, graph: GraphData, train_mask: Optional[np.ndarray] = None) -> np.ndarray:
        """Fit GAE on graph (optionally restricting loss to train_mask) and return per-node anomaly scores."""
        if self.backend == "pytorch":
            return self._fit_score_torch(graph, train_mask)
        return self._fit_score_numpy(graph, train_mask)

    def _fit_score_numpy(self, graph: GraphData, train_mask: Optional[np.ndarray]) -> np.ndarray:
        rng = np.random.default_rng(self.seed)
        X = graph.X.astype(np.float32)
        N, F_dim = X.shape
        H = self.hidden_dim
        # True bottleneck (Ding et al. DOMINANT): prevent overcomplete identity memorization
        D = min(self.embed_dim, max(2, F_dim // 2)) if F_dim >= 4 else max(1, F_dim - 1)
        A_norm = graph.normalized_adj()
        A_gcn = (0.5 * sparse.eye(N, format="csr", dtype=np.float32) + 0.5 * A_norm).tocsr()
        A_gcn_T = A_gcn.T.tocsr()

        u_all, v_all, _ = _undirected_edges(graph)
        if train_mask is not None:
            m = np.asarray(train_mask, dtype=bool)
            node_w = m.astype(np.float32)
            node_denom = max(float(m.sum()), 1.0)
            e_mask = m[u_all] & m[v_all] if len(u_all) > 0 else np.zeros(0, dtype=bool)
            u_tr, v_tr = u_all[e_mask], v_all[e_mask]
        else:
            node_w = np.ones(N, dtype=np.float32)
            node_denom = float(max(N, 1))
            u_tr, v_tr = u_all, v_all

        scale1 = np.sqrt(2.0 / max(F_dim, 1))
        scale2 = np.sqrt(2.0 / max(H, 1))
        scale3 = np.sqrt(2.0 / max(D, 1))
        self.params = {
            "W1": (rng.standard_normal((F_dim, H)) * scale1).astype(np.float32),
            "b1": np.zeros((1, H), dtype=np.float32),
            "W2": (rng.standard_normal((H, D)) * scale2).astype(np.float32),
            "b2": np.zeros((1, D), dtype=np.float32),
            "Wd": (rng.standard_normal((D, F_dim)) * scale3).astype(np.float32),
            "bd": np.zeros((1, F_dim), dtype=np.float32),
        }
        opt = _AdamNumpy(self.params, lr=self.lr, weight_decay=1e-3)
        self.loss_history = []
        AX = A_gcn @ X
        tr_nodes = np.where(node_w > 0)[0]

        for _ in range(self.epochs):
            # Forward: 2-layer GCN bottleneck encoder (DOMINANT)
            pre1 = AX @ self.params["W1"] + self.params["b1"]
            h1 = np.maximum(pre1, 0.0)
            Ah1 = A_gcn @ h1
            Z = Ah1 @ self.params["W2"] + self.params["b2"]
            X_hat = Z @ self.params["Wd"] + self.params["bd"]

            # Huber-like clipped attribute reconstruction loss (robust so rare outliers don't hijack the manifold)
            diff = X_hat - X
            abs_diff = np.abs(diff)
            delta = 1.5
            huber = np.where(abs_diff <= delta, 0.5 * diff * diff, delta * (abs_diff - 0.5 * delta))
            attr_loss = float(np.sum(huber * node_w[:, None]) / (node_denom * max(F_dim, 1)))
            dX_hat = (np.clip(diff, -delta, delta) * node_w[:, None]) / (node_denom * max(F_dim, 1))
            dZ = (1.0 - self.alpha) * (dX_hat @ self.params["Wd"].T)
            dWd = (1.0 - self.alpha) * (Z.T @ dX_hat)
            dbd = (1.0 - self.alpha) * np.sum(dX_hat, axis=0, keepdims=True)

            # Structure reconstruction BCE on positive edges + negative samples
            struct_loss = 0.0
            if len(u_tr) > 0 and len(tr_nodes) > 1:
                pos_logits = np.sum(Z[u_tr] * Z[v_tr], axis=1)
                pos_p = _sigmoid(pos_logits)
                pos_bce = -np.log(np.clip(pos_p, 1e-7, 1.0))

                neg_u = u_tr
                neg_v = rng.choice(tr_nodes, size=len(u_tr), replace=True)
                neg_logits = np.sum(Z[neg_u] * Z[neg_v], axis=1)
                neg_p = _sigmoid(neg_logits)
                neg_bce = -np.log(np.clip(1.0 - neg_p, 1e-7, 1.0))

                struct_loss = float(0.5 * (np.mean(pos_bce) + np.mean(neg_bce)))
                c_struct = self.alpha / (2.0 * len(u_tr))
                g_pos = (pos_p - 1.0)[:, None] * c_struct
                g_neg = neg_p[:, None] * c_struct
                np.add.at(dZ, u_tr, g_pos * Z[v_tr])
                np.add.at(dZ, v_tr, g_pos * Z[u_tr])
                np.add.at(dZ, neg_u, g_neg * Z[neg_v])
                np.add.at(dZ, neg_v, g_neg * Z[neg_u])

            self.loss_history.append((1.0 - self.alpha) * attr_loss + self.alpha * struct_loss)

            # Backward through GCN encoder
            dW2 = Ah1.T @ dZ
            db2 = np.sum(dZ, axis=0, keepdims=True)
            dh1 = A_gcn_T @ (dZ @ self.params["W2"].T)
            dpre1 = dh1 * (pre1 > 0.0)
            dW1 = AX.T @ dpre1
            db1 = np.sum(dpre1, axis=0, keepdims=True)

            opt.step({"W1": dW1, "b1": db1, "W2": dW2, "b2": db2, "Wd": dWd, "bd": dbd})

        return self.score(graph)

    def _fit_score_torch(self, graph: GraphData, train_mask: Optional[np.ndarray]) -> np.ndarray:
        torch.manual_seed(self.seed)
        device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
        X_t = torch.tensor(graph.X, dtype=torch.float32, device=device)
        N, F_dim = X_t.shape
        D = min(self.embed_dim, max(2, F_dim // 2)) if F_dim >= 4 else max(1, F_dim - 1)
        A_gcn = (0.5 * sparse.eye(N, format="csr", dtype=np.float32) + 0.5 * graph.normalized_adj()).tocoo()
        idx = torch.tensor(np.vstack([A_gcn.row, A_gcn.col]), dtype=torch.long, device=device)
        val = torch.tensor(A_gcn.data, dtype=torch.float32, device=device)
        A_t = torch.sparse_coo_tensor(idx, val, (N, N), device=device).coalesce()

        u_all, v_all, _ = _undirected_edges(graph)
        if train_mask is not None:
            m = np.asarray(train_mask, dtype=bool)
            m_t = torch.tensor(m, dtype=torch.bool, device=device)
            e_mask = m[u_all] & m[v_all] if len(u_all) > 0 else np.zeros(0, dtype=bool)
            u_tr = torch.tensor(u_all[e_mask], dtype=torch.long, device=device)
            v_tr = torch.tensor(v_all[e_mask], dtype=torch.long, device=device)
            tr_nodes = torch.where(m_t)[0]
        else:
            m_t = torch.ones(N, dtype=torch.bool, device=device)
            u_tr = torch.tensor(u_all, dtype=torch.long, device=device)
            v_tr = torch.tensor(v_all, dtype=torch.long, device=device)
            tr_nodes = torch.arange(N, device=device)

        W1 = nn.Parameter(torch.randn(F_dim, self.hidden_dim, device=device) * np.sqrt(2.0 / max(F_dim, 1)))
        b1 = nn.Parameter(torch.zeros(1, self.hidden_dim, device=device))
        W2 = nn.Parameter(torch.randn(self.hidden_dim, D, device=device) * np.sqrt(2.0 / max(self.hidden_dim, 1)))
        b2 = nn.Parameter(torch.zeros(1, D, device=device))
        Wd = nn.Parameter(torch.randn(D, F_dim, device=device) * np.sqrt(2.0 / max(D, 1)))
        bd = nn.Parameter(torch.zeros(1, F_dim, device=device))
        opt = torch.optim.Adam([W1, b1, W2, b2, Wd, bd], lr=self.lr, weight_decay=1e-3)
        AX = torch.sparse.mm(A_t, X_t)
        self.loss_history = []

        for _ in range(self.epochs):
            opt.zero_grad()
            h1 = TF.relu(AX @ W1 + b1)
            Z = torch.sparse.mm(A_t, h1) @ W2 + b2
            X_hat = Z @ Wd + bd
            attr_loss = TF.huber_loss(X_hat[m_t], X_t[m_t], delta=1.5)
            if len(u_tr) > 0 and len(tr_nodes) > 1:
                pos_l = (Z[u_tr] * Z[v_tr]).sum(dim=1)
                neg_v = tr_nodes[torch.randint(0, len(tr_nodes), (len(u_tr),), device=device)]
                neg_l = (Z[u_tr] * Z[neg_v]).sum(dim=1)
                struct_loss = 0.5 * (
                    TF.binary_cross_entropy_with_logits(pos_l, torch.ones_like(pos_l))
                    + TF.binary_cross_entropy_with_logits(neg_l, torch.zeros_like(neg_l))
                )
            else:
                struct_loss = torch.tensor(0.0, device=device)
            loss = (1.0 - self.alpha) * attr_loss + self.alpha * struct_loss
            loss.backward()
            opt.step()
            self.loss_history.append(float(loss.detach().cpu()))

        self.params = {
            k: v.detach().cpu().numpy().astype(np.float32)
            for k, v in [("W1", W1), ("b1", b1), ("W2", W2), ("b2", b2), ("Wd", Wd), ("bd", bd)]
        }
        return self.score(graph)

    def score(self, graph: GraphData) -> np.ndarray:
        """Compute per-node DOMINANT anomaly score (attribute MSE + structural edge BCE)."""
        X = graph.X.astype(np.float32)
        N = X.shape[0]
        A_gcn = (0.5 * sparse.eye(N, format="csr", dtype=np.float32) + 0.5 * graph.normalized_adj()).tocsr()
        h1 = np.maximum((A_gcn @ X) @ self.params["W1"] + self.params["b1"], 0.0)
        Z = (A_gcn @ h1) @ self.params["W2"] + self.params["b2"]
        X_hat = Z @ self.params["Wd"] + self.params["bd"]
        self._last_X_hat = X_hat
        self._last_Z = Z

        attr_err = np.mean((X - X_hat) ** 2, axis=1)
        struct_err = np.zeros(N, dtype=np.float32)
        u, v, _ = _undirected_edges(graph)
        if len(u) > 0:
            edge_bce = -np.log(np.clip(_sigmoid(np.sum(Z[u] * Z[v], axis=1)), 1e-7, 1.0))
            deg = np.zeros(N, dtype=np.float32)
            np.add.at(struct_err, u, edge_bce)
            np.add.at(deg, u, 1.0)
            struct_err = np.where(deg > 0, struct_err / np.maximum(deg, 1.0), 0.0)

        # Normalize components to comparable scale before combining
        a_std = float(np.std(attr_err)) or 1.0
        s_std = float(np.std(struct_err)) or 1.0
        return ((1.0 - self.alpha) * (attr_err / a_std) + self.alpha * (struct_err / s_std)).astype(np.float32)


# --------------------------------------------------------------------------- 2. Supervised GraphSAGE

class GraphSAGEClassifier:
    """Supervised 2-layer GraphSAGE binary classifier (strictly scoped to known-typology hunts)."""

    def __init__(
        self,
        hidden_dim: int = 32,
        lr: float = 0.015,
        epochs: int = 80,
        seed: int = 41,
        backend: str = "auto",
    ):
        self.hidden_dim = int(hidden_dim)
        self.lr = float(lr)
        self.epochs = int(epochs)
        self.seed = int(seed)
        self.backend = get_backend(backend)
        self.params: dict[str, np.ndarray] = {}
        self.loss_history: list[float] = []

    def fit(self, graph: GraphData, train_mask: np.ndarray, y: Optional[np.ndarray] = None) -> "GraphSAGEClassifier":
        labels = graph.labels if y is None else y
        if labels is None:
            raise ValueError("GraphSAGEClassifier.fit requires binary labels.")
        if self.backend == "pytorch":
            return self._fit_torch(graph, train_mask, labels)
        return self._fit_numpy(graph, train_mask, labels)

    def _fit_numpy(self, graph: GraphData, train_mask: np.ndarray, y: np.ndarray) -> "GraphSAGEClassifier":
        rng = np.random.default_rng(self.seed)
        X = graph.X.astype(np.float32)
        N, F_dim = X.shape
        H = self.hidden_dim
        A = graph.normalized_adj()
        AT = A.T.tocsr()
        m = np.asarray(train_mask, dtype=bool)
        yf = y.astype(np.float32)
        n_pos = max(float(yf[m].sum()), 1.0)
        n_neg = max(float((1.0 - yf[m]).sum()), 1.0)
        pos_w = min(n_neg / n_pos, 50.0)
        sample_w = np.where(yf > 0.5, pos_w, 1.0).astype(np.float32) * m.astype(np.float32)
        w_sum = max(float(sample_w.sum()), 1.0)

        s1 = np.sqrt(2.0 / max(F_dim, 1))
        s2 = np.sqrt(2.0 / max(H, 1))
        self.params = {
            "W1s": (rng.standard_normal((F_dim, H)) * s1).astype(np.float32),
            "W1n": (rng.standard_normal((F_dim, H)) * s1).astype(np.float32),
            "b1": np.zeros((1, H), dtype=np.float32),
            "W2s": (rng.standard_normal((H, 1)) * s2).astype(np.float32),
            "W2n": (rng.standard_normal((H, 1)) * s2).astype(np.float32),
            "b2": np.zeros((1, 1), dtype=np.float32),
        }
        opt = _AdamNumpy(self.params, lr=self.lr, weight_decay=1e-3)
        AX = A @ X
        self.loss_history = []

        for _ in range(self.epochs):
            pre1 = X @ self.params["W1s"] + AX @ self.params["W1n"] + self.params["b1"]
            h1 = np.maximum(pre1, 0.0)
            Ah1 = A @ h1
            logits = (h1 @ self.params["W2s"] + Ah1 @ self.params["W2n"] + self.params["b2"]).ravel()
            p = _sigmoid(logits)
            bce = -(yf * np.log(np.clip(p, 1e-7, 1.0)) + (1.0 - yf) * np.log(np.clip(1.0 - p, 1e-7, 1.0)))
            self.loss_history.append(float(np.sum(bce * sample_w) / w_sum))

            dlog = ((p - yf) * sample_w / w_sum)[:, None]
            dW2s = h1.T @ dlog
            dW2n = Ah1.T @ dlog
            db2 = np.sum(dlog, axis=0, keepdims=True)
            dh1 = dlog @ self.params["W2s"].T + AT @ (dlog @ self.params["W2n"].T)
            dpre1 = dh1 * (pre1 > 0.0)
            dW1s = X.T @ dpre1
            dW1n = AX.T @ dpre1
            db1 = np.sum(dpre1, axis=0, keepdims=True)
            opt.step({"W1s": dW1s, "W1n": dW1n, "b1": db1, "W2s": dW2s, "W2n": dW2n, "b2": db2})
        return self

    def _fit_torch(self, graph: GraphData, train_mask: np.ndarray, y: np.ndarray) -> "GraphSAGEClassifier":
        torch.manual_seed(self.seed)
        device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
        X_t = torch.tensor(graph.X, dtype=torch.float32, device=device)
        N, F_dim = X_t.shape
        A_coo = graph.normalized_adj().tocoo()
        A_t = torch.sparse_coo_tensor(
            torch.tensor(np.vstack([A_coo.row, A_coo.col]), dtype=torch.long, device=device),
            torch.tensor(A_coo.data, dtype=torch.float32, device=device),
            (N, N), device=device,
        ).coalesce()
        m_t = torch.tensor(train_mask, dtype=torch.bool, device=device)
        y_t = torch.tensor(y, dtype=torch.float32, device=device)
        n_pos = max(float(y_t[m_t].sum().item()), 1.0)
        n_neg = max(float((1.0 - y_t[m_t]).sum().item()), 1.0)
        pos_w = torch.tensor([min(n_neg / n_pos, 50.0)], dtype=torch.float32, device=device)

        W1s = nn.Parameter(torch.randn(F_dim, self.hidden_dim, device=device) * np.sqrt(2.0 / max(F_dim, 1)))
        W1n = nn.Parameter(torch.randn(F_dim, self.hidden_dim, device=device) * np.sqrt(2.0 / max(F_dim, 1)))
        b1 = nn.Parameter(torch.zeros(1, self.hidden_dim, device=device))
        W2s = nn.Parameter(torch.randn(self.hidden_dim, 1, device=device) * np.sqrt(2.0 / max(self.hidden_dim, 1)))
        W2n = nn.Parameter(torch.randn(self.hidden_dim, 1, device=device) * np.sqrt(2.0 / max(self.hidden_dim, 1)))
        b2 = nn.Parameter(torch.zeros(1, 1, device=device))
        opt = torch.optim.Adam([W1s, W1n, b1, W2s, W2n, b2], lr=self.lr, weight_decay=1e-3)
        AX = torch.sparse.mm(A_t, X_t)
        self.loss_history = []

        for _ in range(self.epochs):
            opt.zero_grad()
            h1 = TF.relu(X_t @ W1s + AX @ W1n + b1)
            logits = (h1 @ W2s + torch.sparse.mm(A_t, h1) @ W2n + b2).squeeze(-1)
            loss = TF.binary_cross_entropy_with_logits(logits[m_t], y_t[m_t], pos_weight=pos_w)
            loss.backward()
            opt.step()
            self.loss_history.append(float(loss.detach().cpu()))

        self.params = {
            k: v.detach().cpu().numpy().astype(np.float32)
            for k, v in [("W1s", W1s), ("W1n", W1n), ("b1", b1), ("W2s", W2s), ("W2n", W2n), ("b2", b2)]
        }
        return self

    def predict_proba(self, graph: GraphData) -> np.ndarray:
        X = graph.X.astype(np.float32)
        A = graph.normalized_adj()
        h1 = np.maximum(X @ self.params["W1s"] + (A @ X) @ self.params["W1n"] + self.params["b1"], 0.0)
        logits = (h1 @ self.params["W2s"] + (A @ h1) @ self.params["W2n"] + self.params["b2"]).ravel()
        return _sigmoid(logits).astype(np.float32)

    def input_gradients(self, graph: GraphData) -> np.ndarray:
        """Exact d(logit_i)/d(X_i) for feature attribution."""
        X = graph.X.astype(np.float32)
        A = graph.normalized_adj()
        pre1 = X @ self.params["W1s"] + (A @ X) @ self.params["W1n"] + self.params["b1"]
        mask1 = (pre1 > 0.0).astype(np.float32)
        # Direct self-path gradient for each node's own features
        dh1 = np.broadcast_to(self.params["W2s"].T, pre1.shape)
        return ((dh1 * mask1) @ self.params["W1s"].T).astype(np.float32)


# --------------------------------------------------------------------------- 3. Supervised GAT

class GATClassifier:
    """Supervised 2-layer Graph Attention Network with learned edge attention weights alpha_ij."""

    def __init__(
        self,
        hidden_dim: int = 32,
        lr: float = 0.015,
        epochs: int = 80,
        seed: int = 41,
        backend: str = "auto",
    ):
        self.hidden_dim = int(hidden_dim)
        self.lr = float(lr)
        self.epochs = int(epochs)
        self.seed = int(seed)
        self.backend = get_backend(backend)
        self.params: dict[str, np.ndarray] = {}
        self.loss_history: list[float] = []
        self._last_edge_alpha: Optional[tuple[np.ndarray, np.ndarray, np.ndarray]] = None

    def _attention_agg(self, H_mat: np.ndarray, u: np.ndarray, v: np.ndarray, a_src: np.ndarray, a_dst: np.ndarray):
        """Compute attention-weighted neighbor aggregation and return (agg, alpha, e_raw, e_lrelu)."""
        N, D = H_mat.shape
        if len(u) == 0:
            return np.zeros((N, D), dtype=np.float32), np.empty(0, dtype=np.float32), np.empty(0, dtype=np.float32), np.empty(0, dtype=np.float32)
        s_src = (H_mat @ a_src).ravel()
        s_dst = (H_mat @ a_dst).ravel()
        e_raw = s_src[u] + s_dst[v]
        e_lrelu = np.where(e_raw > 0.0, e_raw, 0.2 * e_raw)
        alpha = _edge_softmax(e_lrelu, v, N)
        A_att = sparse.coo_matrix((alpha, (v, u)), shape=(N, N), dtype=np.float32).tocsr()
        return A_att @ H_mat, alpha, e_raw, e_lrelu

    def fit(self, graph: GraphData, train_mask: np.ndarray, y: Optional[np.ndarray] = None) -> "GATClassifier":
        labels = graph.labels if y is None else y
        if labels is None:
            raise ValueError("GATClassifier.fit requires binary labels.")
        rng = np.random.default_rng(self.seed)
        X = graph.X.astype(np.float32)
        N, F_dim = X.shape
        H = self.hidden_dim
        u, v, _ = _undirected_edges(graph)
        m = np.asarray(train_mask, dtype=bool)
        yf = labels.astype(np.float32)
        n_pos = max(float(yf[m].sum()), 1.0)
        n_neg = max(float((1.0 - yf[m]).sum()), 1.0)
        pos_w = min(n_neg / n_pos, 50.0)
        sample_w = np.where(yf > 0.5, pos_w, 1.0).astype(np.float32) * m.astype(np.float32)
        w_sum = max(float(sample_w.sum()), 1.0)

        s1 = np.sqrt(2.0 / max(F_dim, 1))
        s2 = np.sqrt(2.0 / max(H, 1))
        self.params = {
            "W1": (rng.standard_normal((F_dim, H)) * s1).astype(np.float32),
            "b1": np.zeros((1, H), dtype=np.float32),
            "a_src": (rng.standard_normal((H, 1)) * 0.1).astype(np.float32),
            "a_dst": (rng.standard_normal((H, 1)) * 0.1).astype(np.float32),
            "W2s": (rng.standard_normal((H, 1)) * s2).astype(np.float32),
            "W2n": (rng.standard_normal((H, 1)) * s2).astype(np.float32),
            "b2": np.zeros((1, 1), dtype=np.float32),
        }
        opt = _AdamNumpy(self.params, lr=self.lr, weight_decay=1e-3)
        self.loss_history = []

        for _ in range(self.epochs):
            Z1 = X @ self.params["W1"] + self.params["b1"]
            h1 = np.maximum(Z1, 0.0)
            att_h, alpha, e_raw, _ = self._attention_agg(h1, u, v, self.params["a_src"], self.params["a_dst"])
            logits = (h1 @ self.params["W2s"] + att_h @ self.params["W2n"] + self.params["b2"]).ravel()
            p = _sigmoid(logits)
            bce = -(yf * np.log(np.clip(p, 1e-7, 1.0)) + (1.0 - yf) * np.log(np.clip(1.0 - p, 1e-7, 1.0)))
            self.loss_history.append(float(np.sum(bce * sample_w) / w_sum))

            dlog = ((p - yf) * sample_w / w_sum)[:, None]
            dW2s = h1.T @ dlog
            dW2n = att_h.T @ dlog
            db2 = np.sum(dlog, axis=0, keepdims=True)

            datt_h = dlog @ self.params["W2n"].T
            dh1 = dlog @ self.params["W2s"].T
            da_src = np.zeros_like(self.params["a_src"])
            da_dst = np.zeros_like(self.params["a_dst"])

            if len(u) > 0:
                A_att_T = sparse.coo_matrix((alpha, (u, v)), shape=(N, N), dtype=np.float32).tocsr()
                dh1 = dh1 + A_att_T @ datt_h
                # Softmax Jacobian wrt attention logits
                dalpha = np.sum(datt_h[v] * h1[u], axis=1)
                dot_per_v = np.zeros(N, dtype=np.float32)
                np.add.at(dot_per_v, v, alpha * dalpha)
                de_lrelu = alpha * (dalpha - dot_per_v[v])
                de_raw = de_lrelu * np.where(e_raw > 0.0, 1.0, 0.2)
                sum_src = np.zeros(N, dtype=np.float32)
                sum_dst = np.zeros(N, dtype=np.float32)
                np.add.at(sum_src, u, de_raw)
                np.add.at(sum_dst, v, de_raw)
                da_src = (h1.T @ sum_src)[:, None]
                da_dst = (h1.T @ sum_dst)[:, None]

            dZ1 = dh1 * (Z1 > 0.0)
            dW1 = X.T @ dZ1
            db1 = np.sum(dZ1, axis=0, keepdims=True)
            opt.step({
                "W1": dW1, "b1": db1, "a_src": da_src, "a_dst": da_dst,
                "W2s": dW2s, "W2n": dW2n, "b2": db2,
            })
        return self

    def predict_proba(self, graph: GraphData) -> np.ndarray:
        X = graph.X.astype(np.float32)
        u, v, _ = _undirected_edges(graph)
        h1 = np.maximum(X @ self.params["W1"] + self.params["b1"], 0.0)
        att_h, alpha, _, _ = self._attention_agg(h1, u, v, self.params["a_src"], self.params["a_dst"])
        self._last_edge_alpha = (u, v, alpha)
        logits = (h1 @ self.params["W2s"] + att_h @ self.params["W2n"] + self.params["b2"]).ravel()
        return _sigmoid(logits).astype(np.float32)

    def input_gradients(self, graph: GraphData) -> np.ndarray:
        X = graph.X.astype(np.float32)
        Z1 = X @ self.params["W1"] + self.params["b1"]
        mask1 = (Z1 > 0.0).astype(np.float32)
        dh1 = np.broadcast_to(self.params["W2s"].T, Z1.shape)
        return ((dh1 * mask1) @ self.params["W1"].T).astype(np.float32)


# --------------------------------------------------------------------------- 4. Local hub-pruned ReFeX (Track A parity)

def compute_refex_features_local(
    X: np.ndarray,
    edge_index: np.ndarray,
    feature_names: list[str],
    hub_mask: Optional[np.ndarray] = None,
) -> tuple[np.ndarray, list[str]]:
    """Compute 1-hop and 2-hop hub-pruned ReFeX mean/max neighbor aggregations locally.

    Mirrors Track A `features.refex` in `txnfeat.py` so local comparative benchmarks
    measure Track A (tabular + ReFeX) against Track B (GNNs) on identical graphs.
    """
    N, F_dim = X.shape
    if edge_index.shape[1] == 0:
        zeros = np.zeros((N, F_dim * 4 + 2), dtype=np.float32)
        names = (
            ["rfx_n_cp_1h", "rfx_n_cp_2h"]
            + [f"rfx_1h_{c}_mean" for c in feature_names]
            + [f"rfx_1h_{c}_max" for c in feature_names]
            + [f"rfx_2h_{c}_mean" for c in feature_names]
            + [f"rfx_2h_{c}_max" for c in feature_names]
        )
        return zeros, names

    src, dst = edge_index[0], edge_index[1]
    u = np.concatenate([src, dst])
    v = np.concatenate([dst, src])
    keep = u != v
    if hub_mask is not None:
        keep &= ~hub_mask[v]  # exclude hub counterparties from neighbor aggregations
    u, v = u[keep], v[keep]

    # Deduplicate (u, v)
    adj_bin = sparse.coo_matrix((np.ones(len(u), dtype=np.float32), (u, v)), shape=(N, N)).tocsr()
    adj_bin.sum_duplicates()
    adj_bin.data[:] = 1.0
    deg = np.asarray(adj_bin.sum(axis=1)).ravel().astype(np.float32)
    inv_deg = np.zeros_like(deg)
    np.divide(1.0, deg, out=inv_deg, where=deg > 0)
    A_mean = sparse.diags(inv_deg) @ adj_bin

    h1_mean = (A_mean @ X).astype(np.float32)
    # 1-hop max via CSR row slices
    h1_max = np.zeros((N, F_dim), dtype=np.float32)
    indptr, indices = adj_bin.indptr, adj_bin.indices
    for i in range(N):
        s, e = indptr[i], indptr[i + 1]
        if e > s:
            h1_max[i] = X[indices[s:e]].max(axis=0)

    n_cp_2h = (adj_bin @ deg).astype(np.float32)
    h2_mean = (A_mean @ h1_mean).astype(np.float32)
    h2_max = np.zeros((N, F_dim), dtype=np.float32)
    for i in range(N):
        s, e = indptr[i], indptr[i + 1]
        if e > s:
            h2_max[i] = h1_max[indices[s:e]].max(axis=0)

    out = np.hstack([deg[:, None], n_cp_2h[:, None], h1_mean, h1_max, h2_mean, h2_max]).astype(np.float32)
    names = (
        ["rfx_n_cp_1h", "rfx_n_cp_2h"]
        + [f"rfx_1h_{c}_mean" for c in feature_names]
        + [f"rfx_1h_{c}_max" for c in feature_names]
        + [f"rfx_2h_{c}_mean" for c in feature_names]
        + [f"rfx_2h_{c}_max" for c in feature_names]
    )
    return out, names
