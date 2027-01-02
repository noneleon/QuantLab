import React, { useState } from "react";
import { api, type ContinuousAdjustmentMethod, type DatasetSummary } from "../../api";
import { useToast } from "../../components/Toast";

interface ContinuousStitcherModalProps {
  open: boolean;
  onClose: () => void;
  onReloadCatalog: () => Promise<void>;
  onSelectSummary: (s: DatasetSummary) => void;
}

export const ContinuousStitcherModal: React.FC<ContinuousStitcherModalProps> = ({
  open,
  onClose,
  onReloadCatalog,
  onSelectSummary,
}) => {
  const { notify } = useToast();
  const [stitchOutput, setStitchOutput] = useState("es-continuous");
  const [stitchSymbol, setStitchSymbol] = useState("ES");
  const [stitchAdj, setStitchAdj] = useState<ContinuousAdjustmentMethod>("panama_additive");
  const [stitchRollMode, setStitchRollMode] = useState<
    "calendar_days_before_expiry" | "volume_crossover" | "open_interest_crossover"
  >("calendar_days_before_expiry");
  const [stitchRollDays, setStitchRollDays] = useState(5);
  const [stitchContractsText, setStitchContractsText] = useState("");
  const [stitchBusy, setStitchBusy] = useState(false);

  if (!open) return null;

  const handleStitchFutures = async () => {
    const lines = stitchContractsText
      .split("\n")
      .map((l) => l.trim())
      .filter(Boolean);
    if (!stitchOutput.trim() || !stitchSymbol.trim() || lines.length < 2) {
      notify(
        "Provide output name, continuous symbol, and at least 2 contract lines (SYMBOL,DATASET,YYYY-MM-DD).",
        "err"
      );
      return;
    }
    const contracts = lines.map((line) => {
      const [sym = "", ds = "", expStr = ""] = line.split(",").map((p) => p.trim());
      const ms = Date.parse(expStr.includes("T") ? expStr : `${expStr}T21:00:00Z`);
      return {
        symbol: sym.toUpperCase(),
        dataset: ds,
        expiry_ts_ns: Number.isFinite(ms) ? Math.round(ms * 1_000_000) : 0,
      };
    });
    if (contracts.some((c) => !c.symbol || !c.dataset || c.expiry_ts_ns <= 0)) {
      notify("Each line must follow SYMBOL,DATASET,YYYY-MM-DD format.", "err");
      return;
    }
    setStitchBusy(true);
    try {
      const res = await api.stitchContinuousFutures({
        output_dataset: stitchOutput.trim(),
        continuous_symbol: stitchSymbol.trim().toUpperCase(),
        contracts,
        adjustment: stitchAdj,
        roll_rule:
          stitchRollMode === "calendar_days_before_expiry"
            ? { mode: "calendar_days_before_expiry", days: Math.max(0, stitchRollDays) }
            : { mode: stitchRollMode, consecutive_bars: 1 },
      });
      notify(
        `Built continuous futures '${res.dataset.name}' (${res.rolls.length} roll(s), ${res.dataset.row_count} bars)`,
        "ok"
      );
      onClose();
      await onReloadCatalog();
      onSelectSummary(await api.getDatasetSummary(res.dataset.name));
    } catch (e) {
      notify((e as Error).message, "err");
    } finally {
      setStitchBusy(false);
    }
  };

  return (
    <div
      className="modal-backdrop"
      role="dialog"
      aria-modal="true"
      aria-label="Continuous Futures Stitcher"
      onClick={() => !stitchBusy && onClose()}
    >
      <div
        className="card modal-card"
        style={{ width: 520, maxWidth: "95vw", display: "flex", flexDirection: "column", gap: 10 }}
        onClick={(e) => e.stopPropagation()}
      >
        <div className="card-title">
          <span>Continuous Futures Stitcher</span>
          <button type="button" className="btn-sm btn-ghost" onClick={onClose}>
            Close
          </button>
        </div>
        <div className="grid-2">
          <div className="form-row">
            <label>Output Dataset</label>
            <input value={stitchOutput} onChange={(e) => setStitchOutput(e.target.value)} />
          </div>
          <div className="form-row">
            <label>Continuous Symbol</label>
            <input value={stitchSymbol} onChange={(e) => setStitchSymbol(e.target.value)} />
          </div>
        </div>
        <div className="grid-3">
          <div className="form-row">
            <label>Roll Rule</label>
            <select
              aria-label="Roll rule"
              value={stitchRollMode}
              onChange={(e) =>
                setStitchRollMode(
                  e.target.value as
                    | "calendar_days_before_expiry"
                    | "volume_crossover"
                    | "open_interest_crossover"
                )
              }
            >
              <option value="calendar_days_before_expiry">Calendar Days Before Expiry</option>
              <option value="volume_crossover">Volume Crossover</option>
              <option value="open_interest_crossover">Open Interest Crossover</option>
            </select>
          </div>
          <div className="form-row">
            <label>Lead Days</label>
            <input
              type="number"
              min={0}
              max={60}
              disabled={stitchRollMode !== "calendar_days_before_expiry"}
              value={stitchRollDays}
              onChange={(e) => setStitchRollDays(Number(e.target.value))}
            />
          </div>
          <div className="form-row">
            <label>Adjustment</label>
            <select
              aria-label="Adjustment method"
              value={stitchAdj}
              onChange={(e) => setStitchAdj(e.target.value as ContinuousAdjustmentMethod)}
            >
              <option value="panama_additive">Panama Additive</option>
              <option value="ratio_multiplicative">Ratio Multiplicative</option>
              <option value="unadjusted">Unadjusted (+ Roll Events)</option>
            </select>
          </div>
        </div>
        <div className="form-row">
          <label>Contracts (one per line: SYMBOL,DATASET,YYYY-MM-DD)</label>
          <textarea
            rows={4}
            className="mono"
            style={{ fontSize: 11 }}
            placeholder={"ESH26,es-h26,2026-03-20\nESM26,es-m26,2026-06-19"}
            value={stitchContractsText}
            onChange={(e) => setStitchContractsText(e.target.value)}
          />
        </div>
        <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
          <button type="button" className="btn-ghost" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="btn-ok"
            disabled={stitchBusy}
            onClick={() => void handleStitchFutures()}
          >
            {stitchBusy ? "Stitching..." : "Build Continuous Dataset"}
          </button>
        </div>
      </div>
    </div>
  );
};
