import { useEffect, useState } from "react";
import { api } from "../api";
import { useToast } from "./Toast";

export function FundamentalsPanel({ datasetName }: { datasetName: string }) {
  const { notify } = useToast();
  const [fundJson, setFundJson] = useState("[]");
  const [earnJson, setEarnJson] = useState("[]");
  const [counts, setCounts] = useState({ fundamentals: 0, earnings: 0, windows: 0 });
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    let cancelled = false;
    api
      .getDatasetFundamentals(datasetName)
      .then((res) => {
        if (cancelled) return;
        setFundJson(JSON.stringify(res.fundamentals ?? [], null, 2));
        setEarnJson(JSON.stringify(res.earnings_events ?? [], null, 2));
        setCounts({
          fundamentals: res.fundamentals?.length ?? 0,
          earnings: res.earnings_events?.length ?? 0,
          windows: Object.keys(res.constituent_windows ?? {}).length,
        });
      })
      .catch(() => {
        if (!cancelled) {
          setFundJson("[]");
          setEarnJson("[]");
          setCounts({ fundamentals: 0, earnings: 0, windows: 0 });
        }
      });
    return () => {
      cancelled = true;
    };
  }, [datasetName]);

  const handleSave = async () => {
    let fundamentals: Record<string, unknown>[];
    let earnings_events: Record<string, unknown>[];
    try {
      fundamentals = JSON.parse(fundJson) as Record<string, unknown>[];
      earnings_events = JSON.parse(earnJson) as Record<string, unknown>[];
      if (!Array.isArray(fundamentals) || !Array.isArray(earnings_events)) {
        throw new Error("Both payloads must be JSON arrays.");
      }
    } catch (e) {
      notify(`Invalid JSON: ${(e as Error).message}`, "err");
      return;
    }
    setSaving(true);
    try {
      const info = await api.updateDatasetFundamentals(datasetName, {
        fundamentals,
        earnings_events,
      });
      setCounts({
        fundamentals: fundamentals.length,
        earnings: earnings_events.length,
        windows: Object.keys(info.constituent_windows ?? {}).length,
      });
      notify(`Saved PIT fundamentals (${fundamentals.length}) & earnings (${earnings_events.length})`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setSaving(false);
    }
  };

  const [edgarTicker, setEdgarTicker] = useState("");
  const [edgarSector, setEdgarSector] = useState("information_technology");
  const [edgarYears, setEdgarYears] = useState(10);
  const [syncingEdgar, setSyncingEdgar] = useState(false);

  const handleSyncEdgar = async () => {
    const ticker = edgarTicker.trim().toUpperCase();
    if (!ticker) {
      notify("Enter a US equity ticker (e.g. AAPL, MSFT) for SEC EDGAR sync.", "err");
      return;
    }
    setSyncingEdgar(true);
    try {
      const res = await api.syncDatasetEdgar(datasetName, {
        ticker,
        sector: edgarSector,
        max_years: edgarYears,
      });
      setFundJson(JSON.stringify(res.dataset.fundamentals ?? [], null, 2));
      setCounts({
        fundamentals: res.dataset.fundamentals?.length ?? 0,
        earnings: res.dataset.earnings_events?.length ?? 0,
        windows: Object.keys(res.dataset.constituent_windows ?? {}).length,
      });
      notify(`Synced ${res.synced_count} PIT SEC EDGAR filings for ${res.ticker} (CIK ${res.cik})`, "ok");
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setSyncingEdgar(false);
    }
  };

  return (
    <div className="card" data-testid="pit-fundamentals-panel" style={{ marginTop: 12 }}>
      <div
        className="card-title"
        style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}
      >
        <span>
          PIT Fundamentals &amp; Earnings Calendar ({counts.fundamentals} filings · {counts.earnings} earnings · {counts.windows} windows)
        </span>
        <button className="btn-sm btn-primary" disabled={saving} onClick={() => void handleSave()}>
          {saving ? "Saving..." : "Save PIT Metadata"}
        </button>
      </div>
      <div
        style={{
          display: "flex",
          gap: 8,
          flexWrap: "wrap",
          alignItems: "center",
          marginBottom: 10,
          padding: 8,
          borderRadius: 6,
          background: "var(--bg-elevated)",
          border: "1px solid var(--border)",
        }}
      >
        <input
          aria-label="SEC EDGAR ticker"
          placeholder="Ticker (e.g. AAPL)"
          value={edgarTicker}
          onChange={(e) => setEdgarTicker(e.target.value)}
          style={{ width: 125 }}
        />
        <select
          aria-label="SEC EDGAR GICS sector"
          value={edgarSector}
          onChange={(e) => setEdgarSector(e.target.value)}
        >
          <option value="information_technology">Info Tech</option>
          <option value="financials">Financials</option>
          <option value="health_care">Health Care</option>
          <option value="consumer_discretionary">Cons Disc</option>
          <option value="consumer_staples">Cons Staples</option>
          <option value="industrials">Industrials</option>
          <option value="energy">Energy</option>
          <option value="communication_services">Comm Services</option>
          <option value="utilities">Utilities</option>
          <option value="real_estate">Real Estate</option>
          <option value="materials">Materials</option>
        </select>
        <input
          aria-label="SEC EDGAR max years"
          type="number"
          min={1}
          max={25}
          value={edgarYears}
          onChange={(e) => setEdgarYears(Number(e.target.value) || 10)}
          style={{ width: 64 }}
        />
        <button
          type="button"
          className="btn-sm btn-ok"
          disabled={syncingEdgar}
          onClick={() => void handleSyncEdgar()}
        >
          {syncingEdgar ? "Syncing EDGAR..." : "Sync SEC EDGAR XBRL"}
        </button>
      </div>
      <div className="grid-2" style={{ gap: 10 }}>
        <div className="form-row">
          <label>Equity Fundamentals JSON (`filing_ts_ns` gated)</label>
          <textarea
            className="mono"
            rows={6}
            value={fundJson}
            onChange={(e) => setFundJson(e.target.value)}
            style={{ fontSize: 11 }}
          />
        </div>
        <div className="form-row">
          <label>Earnings Calendar JSON (`announce_ts_ns`, `eps_actual`, `surprise_pct`)</label>
          <textarea
            className="mono"
            rows={6}
            value={earnJson}
            onChange={(e) => setEarnJson(e.target.value)}
            style={{ fontSize: 11 }}
          />
        </div>
      </div>
    </div>
  );
}
