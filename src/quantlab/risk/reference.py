"""Owner-provided reference data for the optional sector, liquidity and volatility limits (RISK-002).

``risk_reference.toml`` sits next to the limits file::

    [symbols.SPY]
    sector = "broad-market"
    average_daily_volume = 80000000
    annual_volatility = 0.18

QuantLab ships no such data and does not refresh it; the file's sha256 is written into every decision that
uses it.
A limit only applies once it is set in the limits file, and then missing data rejects the order (fails
closed).
"""

from __future__ import annotations

import hashlib
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from quantlab.risk.limits import RiskConfigError

REFERENCE_FILE = "risk_reference.toml"


class SymbolReference(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    sector: str | None = Field(default=None, min_length=1)
    average_daily_volume: float | None = Field(default=None, gt=0, allow_inf_nan=False)
    annual_volatility: float | None = Field(default=None, gt=0, allow_inf_nan=False)


@dataclass(frozen=True)
class ReferenceData:
    symbols: Mapping[str, SymbolReference]
    sha256: str


def load_reference(limits_file: Path) -> ReferenceData:
    path = limits_file.parent / REFERENCE_FILE
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise RiskConfigError(f"reference data needed by the limits is not readable: {path}") from exc
    try:
        data = tomllib.loads(raw.decode("utf-8-sig"))
        extra = set(data) - {"symbols"}
        if extra:
            raise ValueError(f"unknown sections: {sorted(extra)}")
        symbols = {name: SymbolReference(**row) for name, row in data.get("symbols", {}).items()}
    except (
        tomllib.TOMLDecodeError,
        UnicodeDecodeError,
        ValidationError,
        TypeError,
        ValueError,
        AttributeError,
    ) as exc:
        raise RiskConfigError(f"invalid reference data in {path}: {exc}") from exc
    return ReferenceData(symbols, hashlib.sha256(raw).hexdigest())
