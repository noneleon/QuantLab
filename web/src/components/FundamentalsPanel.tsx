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
