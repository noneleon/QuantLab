import React from "react";

interface CurrencyBreakdownProps {
  baseCurrency?: string;
  cashBalances?: Record<string, number> | null;
  equity?: number;
  dividendCash?: number;
  fundingCash?: number;
  carryCost?: number;
}

export const CurrencyBreakdown: React.FC<CurrencyBreakdownProps> = ({
  baseCurrency = "USD",
  cashBalances,
  equity,
  dividendCash,
  fundingCash,
  carryCost,
}) => {
  const entries = Object.entries(cashBalances ?? {})
    .filter(([, bal]) => Number.isFinite(bal) && Math.abs(bal) > 1e-8)
    .sort(([a], [b]) => (a === baseCurrency ? -1 : b === baseCurrency ? 1 : a.localeCompare(b)));

  if (entries.length <= 1) {
    return null;
  }

  return (
    <div
      style={{
        display: "flex",
        flexWrap: "wrap",
        gap: 6,
        alignItems: "center",
        padding: "5px 8px",
        borderRadius: 6,
        background: "var(--surface-2, rgba(148,163,184,0.08))",
        border: "1px solid var(--border, rgba(148,163,184,0.22))",
        fontSize: 11,
      }}
      data-testid="currency-breakdown"
    >
      <span className="muted" style={{ fontWeight: 600 }}>
        Cash by Currency ({baseCurrency} base):
      </span>
      {entries.map(([ccy, bal]) => {
        const isNeg = bal < 0;
        return (
          <span
            key={ccy}
            className="mono"
            style={{
              padding: "2px 6px",
              borderRadius: 999,
              fontSize: 10.5,
              border: `1px solid ${isNeg ? "rgba(239,68,68,0.45)" : "rgba(59,130,246,0.35)"}`,
              background: isNeg ? "rgba(239,68,68,0.08)" : "rgba(59,130,246,0.08)",
              color: isNeg ? "var(--danger, #ef4444)" : "inherit",
            }}
          >
            {ccy}: {bal.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 4 })}
          </span>
        );
      })}
      {equity !== undefined && Number.isFinite(equity) && (
        <span className="mono muted" style={{ marginLeft: "auto" }}>
          Eq {baseCurrency} {equity.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}
          {dividendCash !== undefined && Math.abs(dividendCash) > 0.005
            ? ` · Div ${dividendCash >= 0 ? "+" : ""}${dividendCash.toFixed(2)}`
            : ""}
          {fundingCash !== undefined && Math.abs(fundingCash) > 0.005
            ? ` · Fund ${fundingCash >= 0 ? "+" : ""}${fundingCash.toFixed(2)}`
            : ""}
          {carryCost !== undefined && Math.abs(carryCost) > 0.005
            ? ` · Carry -${carryCost.toFixed(2)}`
            : ""}
        </span>
      )}
    </div>
  );
};
