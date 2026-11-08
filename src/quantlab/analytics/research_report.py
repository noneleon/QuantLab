"""Self-contained research report for a dataset (RES-005): inline SVG, no scripts, works offline, prints to
PDF."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from quantlab.analytics.report import CSS, DASH, _e, _num, _pct, line_chart

COLOURS = ("#2563eb", "#dc2626", "#16a34a", "#9333ea", "#ea580c", "#0891b2", "#4b5563", "#ca8a04")
_DISTRIBUTION_ROWS = (
    ("Annual return (mean)", "annual_mean", "pct"),
    ("Annual volatility", "annual_volatility", "pct"),
    ("Skew", "skew", "num"),
    ("Excess kurtosis", "excess_kurtosis", "num"),
    ("Worst period", "min", "pct"),
    ("Best period", "max", "pct"),
    ("95% VaR", "var_95", "pct"),
    ("95% expected shortfall", "es_95", "pct"),
    ("Observations", "count", "int"),
)


def _cell(value: Any, kind: str) -> str:
    if value is None:
        return DASH
    if kind == "pct":
        return _pct(float(value))
    if kind == "int":
        return f"{int(value):,}"
    return _num(float(value), 3)


def render_research_report(
    *,
    title: str,
    meta: Mapping[str, Any],
    is_real: bool,
    growth: Sequence[tuple[str, Sequence[Sequence[Any]]]],
    distributions: Mapping[str, Mapping[str, Any]],
    correlation: tuple[Sequence[str], Sequence[Sequence[float | None]]] | None,
    notes: Sequence[str] = (),
) -> str:
    """``growth``: [(symbol, [[iso_date, value], ...])]; ``distributions``: symbol -> statistics."""
    banner = (
        ""
        if is_real
        else '<div class="banner"><strong>Not real market data.</strong> '
        f"Provenance: {_e(meta.get('provenance'))}. "
        "Nothing here is evidence of real performance.</div>"
    )
    facts = "".join(f"<tr><td>{_e(k)}</td><td><code>{_e(v)}</code></td></tr>" for k, v in meta.items())
    series = [(symbol, points, COLOURS[i % len(COLOURS)]) for i, (symbol, points) in enumerate(growth)]
    symbols = list(distributions)
    head = "".join(f'<th class="num">{_e(s)}</th>' for s in symbols)
    rows = "".join(
        f"<tr><td>{_e(label)}</td>"
        + "".join(f'<td class="num">{_cell(distributions[s].get(key), kind)}</td>' for s in symbols)
        + "</tr>"
        for label, key, kind in _DISTRIBUTION_ROWS
    )
    correlation_html = ""
    if correlation is not None:
        names, matrix = correlation
        header = "".join(f'<th class="num">{_e(n)}</th>' for n in names)
        body = "".join(
            f"<tr><td>{_e(names[i])}</td>"
            + "".join(f'<td class="num">{_cell(v, "num")}</td>' for v in row)
            + "</tr>"
            for i, row in enumerate(matrix)
        )
        correlation_html = f"<h2>Correlation of returns</h2><table><tr><th></th>{header}</tr>{body}</table>"
    notes_html = "".join(f"<li>{_e(n)}</li>" for n in notes)
    return (
        f'<!doctype html><html lang="en"><head><meta charset="utf-8"><title>{_e(title)}</title>'
        f"<style>{CSS}</style></head><body><main><h1>{_e(title)}</h1>{banner}"
        f"<h2>Data</h2><table>{facts}</table>"
        f"<h2>Growth of 1.0</h2>{line_chart(series)}"
        f"<h2>Return distribution</h2><table><tr><th></th>{head}</tr>{rows}</table>"
        f"{correlation_html}<h2>Notes</h2><ul>{notes_html}</ul></main></body></html>"
    )
