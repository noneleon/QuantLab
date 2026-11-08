"""Model registry records (ML-004): one immutable row per trained model version (triggers in migration
0009)."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from sqlalchemy import Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from quantlab.core.db import Base, UTCDateTime


class MlModel(Base):
    __tablename__ = "ml_models"
    __table_args__ = (UniqueConstraint("name", "version", name="uq_ml_models_name_version"),)

    id: Mapped[str] = mapped_column(String(26), primary_key=True)
    name: Mapped[str] = mapped_column(String(80), nullable=False, index=True)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    kind: Mapped[str] = mapped_column(String(40), nullable=False)
    dataset: Mapped[str] = mapped_column(String(80), nullable=False)
    dataset_version: Mapped[str] = mapped_column(String(64), nullable=False)
    data_provenance: Mapped[str] = mapped_column(String(20), nullable=False)
    artifact_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    spec: Mapped[str] = mapped_column(
        Text, nullable=False
    )  # JSON: label, parameters, symbols, seed, CV settings
    metrics: Mapped[str] = mapped_column(Text, nullable=False)  # JSON: out-of-fold scores

    def json(self, column: str) -> Any:
        return json.loads(getattr(self, column))
