"""Deep-learning models (ML-007): a scikit-learn style estimator around any PyTorch network.

    from quantlab.ml.deep import TorchEstimator
    est = TorchEstimator(MyNet(n_features), task="classification", lookback=20)
    est.fit(X, y); est.predict_proba(X)

``X`` is the flat training table (``lookback * n_features`` columns, oldest bar first). With ``lookback > 1``
the network receives ``(batch, lookback, n_features)``; otherwise ``(batch, n_features)``. The network
returns one number per sample: a logit (classification) or the standardised target (regression).

Rows must be in time order: the last ``validation_fraction`` of them is held out for early stopping and is
never shuffled into training. Inputs are standardised with the training rows' mean and deviation only.

Needs the optional ``dl`` extra (``uv sync --extra dl``).

This file imports numpy and torch and nothing from QuantLab: a copy of it is stored with every model that
uses it, so the model loads with the code it was trained with, also where QuantLab is not installed.
"""

from __future__ import annotations

import copy
from collections.abc import Sequence
from typing import Any

import numpy as np
import torch
from torch import nn

_MIN_VALIDATION = 20


class TorchEstimator:
    classes_ = np.array([0, 1])

    def __init__(
        self,
        network: nn.Module,
        *,
        task: str = "classification",
        lookback: int = 1,
        sequence: bool | None = None,
        epochs: int = 40,
        batch_size: int = 256,
        lr: float = 1e-3,
        weight_decay: float = 0.0,
        patience: int = 6,
        validation_fraction: float = 0.15,
        grad_clip: float = 1.0,
        seed: int = 7,
        device: str = "auto",
    ) -> None:
        if task not in ("classification", "regression"):
            raise ValueError(f"unknown task {task!r}")
        if lookback < 1 or epochs < 1 or batch_size < 1 or lr <= 0:
            raise ValueError("lookback, epochs, batch_size and lr must be positive")
        if not 0 <= validation_fraction < 0.5:
            raise ValueError("validation_fraction must be in [0, 0.5)")
        self.network = network
        self.task = task
        self.lookback = int(lookback)
        self.sequence = lookback > 1 if sequence is None else bool(sequence)
        self.epochs = int(epochs)
        self.batch_size = int(batch_size)
        self.lr = float(lr)
        self.weight_decay = float(weight_decay)
        self.patience = int(patience)
        self.validation_fraction = float(validation_fraction)
        self.grad_clip = float(grad_clip)
        self.seed = int(seed)
        self.device = device
        self.history_: list[dict[str, float]] = []

    # ---- helpers ---------------------------------------------------------------------------------
    def _device(self) -> torch.device:
        if self.device == "auto":
            return torch.device("cuda" if torch.cuda.is_available() else "cpu")
        return torch.device(self.device)

    def _tensor(self, x: np.ndarray) -> torch.Tensor:
        scaled = (np.asarray(x, dtype=np.float64) - self.mean_) / self.scale_
        tensor = torch.as_tensor(scaled, dtype=torch.float32)
        if self.sequence:
            tensor = tensor.reshape(len(tensor), self.lookback, -1)
        return tensor

    def _outputs(self, inputs: torch.Tensor) -> torch.Tensor:
        out: torch.Tensor = self.network(inputs)
        return out.reshape(-1)

    # ---- training --------------------------------------------------------------------------------
    def fit(self, X: Any, y: Any) -> TorchEstimator:
        x = np.asarray(X, dtype=np.float64)
        target = np.asarray(y, dtype=np.float64)
        if x.ndim != 2 or len(x) != len(target) or len(x) == 0:
            raise ValueError("X must be a non-empty 2-D table with one row per value of y")
        if x.shape[1] % self.lookback:
            raise ValueError(f"{x.shape[1]} columns cannot be split into {self.lookback} bars")
        held_out = int(len(x) * self.validation_fraction) if self.patience > 0 else 0
        if held_out < _MIN_VALIDATION:
            held_out = 0
        cut = len(x) - held_out
        self.mean_ = x[:cut].mean(axis=0)
        scale = x[:cut].std(axis=0)
        self.scale_ = np.where(scale > 0, scale, 1.0)
        if self.task == "regression":
            self.y_mean_ = float(target[:cut].mean())
            self.y_scale_ = float(target[:cut].std()) or 1.0
            target = (target - self.y_mean_) / self.y_scale_
        loss_fn: nn.Module = nn.BCEWithLogitsLoss() if self.task == "classification" else nn.MSELoss()

        torch.manual_seed(self.seed)
        for module in self.network.modules():  # the same starting weights for the same seed, on every fit
            reset = getattr(module, "reset_parameters", None)
            if callable(reset):
                reset()
        device = self._device()
        self.network.to(device)
        inputs = self._tensor(x).to(device)
        targets = torch.as_tensor(target, dtype=torch.float32, device=device)
        optimiser = torch.optim.Adam(self.network.parameters(), lr=self.lr, weight_decay=self.weight_decay)
        generator = torch.Generator().manual_seed(self.seed)
        best_loss, best_state, stale = float("inf"), None, 0
        self.history_ = []
        for epoch in range(self.epochs):
            self.network.train()
            order = torch.randperm(cut, generator=generator).to(device)
            total = 0.0
            for start in range(0, cut, self.batch_size):
                batch = order[start : start + self.batch_size]
                optimiser.zero_grad()
                loss = loss_fn(self._outputs(inputs[batch]), targets[batch])
                loss.backward()
                if self.grad_clip > 0:
                    nn.utils.clip_grad_norm_(self.network.parameters(), self.grad_clip)
                optimiser.step()
                total += float(loss.detach()) * len(batch)
            entry = {"epoch": float(epoch + 1), "train_loss": total / cut}
            if held_out:
                self.network.eval()
                with torch.no_grad():
                    validation = float(loss_fn(self._outputs(inputs[cut:]), targets[cut:]))
                entry["validation_loss"] = validation
                if validation < best_loss - 1e-6:
                    best_loss, stale = validation, 0
                    best_state = copy.deepcopy(self.network.state_dict())
                else:
                    stale += 1
            self.history_.append(entry)
            if held_out and stale >= self.patience:
                break
        if best_state is not None:
            self.network.load_state_dict(best_state)
        self.network.to("cpu").eval()
        return self

    # ---- prediction ------------------------------------------------------------------------------
    def _raw(self, X: Any) -> np.ndarray:
        if not hasattr(self, "mean_"):
            raise RuntimeError("this estimator is not fitted yet")
        inputs = self._tensor(np.asarray(X, dtype=np.float64))
        self.network.eval()
        parts = []
        with torch.no_grad():
            for start in range(0, len(inputs), 4096):
                parts.append(self._outputs(inputs[start : start + 4096]).numpy())
        return np.concatenate(parts) if parts else np.zeros(0)

    def predict_proba(self, X: Any) -> np.ndarray:
        if self.task != "classification":
            raise AttributeError("predict_proba is for classification; use predict")
        up = 1.0 / (1.0 + np.exp(-self._raw(X).astype(np.float64)))
        return np.column_stack([1.0 - up, up])

    def predict(self, X: Any) -> np.ndarray:
        raw = self._raw(X).astype(np.float64)
        if self.task == "classification":
            return (raw >= 0).astype(int)
        return raw * self.y_scale_ + self.y_mean_


# ---- networks ------------------------------------------------------------------------------------
class MLP(nn.Module):
    """Fully connected network over the flat input."""

    def __init__(self, n_inputs: int, hidden: Sequence[int] = (64, 32), dropout: float = 0.1) -> None:
        super().__init__()
        layers: list[nn.Module] = []
        width = n_inputs
        for size in hidden:
            layers += [nn.Linear(width, int(size)), nn.ReLU(), nn.Dropout(dropout)]
            width = int(size)
        layers.append(nn.Linear(width, 1))
        self.body = nn.Sequential(*layers)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        out: torch.Tensor = self.body(x)
        return out


class Recurrent(nn.Module):
    """LSTM or GRU over the bars of a sample; the last step feeds the output."""

    def __init__(
        self, n_features: int, kind: str = "lstm", hidden: int = 32, layers: int = 1, dropout: float = 0.0
    ) -> None:
        super().__init__()
        if kind not in ("lstm", "gru"):
            raise ValueError(f"unknown recurrent kind {kind!r}")
        cell = nn.LSTM if kind == "lstm" else nn.GRU
        self.rnn = cell(
            n_features, int(hidden), int(layers), batch_first=True, dropout=dropout if layers > 1 else 0.0
        )
        self.head = nn.Linear(int(hidden), 1)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        steps, _ = self.rnn(x)
        out: torch.Tensor = self.head(steps[:, -1, :])
        return out


class Transformer(nn.Module):
    """Transformer encoder over the bars of a sample, with learned positions."""

    def __init__(
        self,
        n_features: int,
        lookback: int,
        d_model: int = 32,
        heads: int = 4,
        layers: int = 2,
        dropout: float = 0.1,
    ) -> None:
        super().__init__()
        self.project = nn.Linear(n_features, int(d_model))
        self.position = nn.Embedding(int(lookback), int(d_model))
        block = nn.TransformerEncoderLayer(
            int(d_model), int(heads), dim_feedforward=4 * int(d_model), dropout=dropout, batch_first=True
        )
        self.encoder = nn.TransformerEncoder(block, int(layers), enable_nested_tensor=False)
        self.head = nn.Linear(int(d_model), 1)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        positions = torch.arange(x.shape[1], device=x.device)
        encoded = self.encoder(self.project(x) + self.position(positions))
        out: torch.Tensor = self.head(encoded[:, -1, :])
        return out
