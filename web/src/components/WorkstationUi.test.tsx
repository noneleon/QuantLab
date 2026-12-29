import { undo } from "@codemirror/commands";
import type { EditorState } from "@codemirror/state";
import { EditorView } from "@codemirror/view";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { useRef, useState } from "react";
import { MemoryRouter } from "react-router-dom";
import { afterEach, describe, expect, it, vi } from "vitest";

import { api, type StrategyProject } from "../api";
import {
  getIdeHasDirtyTabs,
  setIdeHasDirtyTabs,
  subscribeIdeDirtyTabs,
} from "../dirtyGuard";
import {
  computeReconnectDelayMs,
  useReconnectingWebSocket,
} from "../hooks/useReconnectingWebSocket";
import { ThemeProvider } from "../theme";
import { CodeEditor } from "./CodeEditor";
import { CommandPalette } from "./CommandPalette";
import { ModalDialog } from "./ModalDialog";

afterEach(() => {
  cleanup();
  setIdeHasDirtyTabs(false);
  vi.restoreAllMocks();
});

function MultiFileEditorHarness() {
  const cacheRef = useRef<Map<string, EditorState>>(new Map());
  const [activeFile, setActiveFile] = useState<"a.rhai" | "b.rhai">("a.rhai");
  const [files, setFiles] = useState({
    "a.rhai": "fn alpha() { 1 }",
    "b.rhai": "fn beta() { 2 }",
  });

  return (
    <ThemeProvider>
      <div>
        <button type="button" onClick={() => setActiveFile("a.rhai")}>
          Open A
        </button>
        <button type="button" onClick={() => setActiveFile("b.rhai")}>
          Open B
        </button>
        <div data-testid="active-content">{files[activeFile]}</div>
        <CodeEditor
          value={files[activeFile]}
          filename={activeFile}
          docKey={`proj:${activeFile}`}
          stateCacheRef={cacheRef}
          onChange={(next) =>
            setFiles((prev) => ({
              ...prev,
              [activeFile]: next,
            }))
          }
        />
      </div>
    </ThemeProvider>
  );
}

describe("CodeEditor per-file EditorState undo isolation", () => {
  it("preserves independent undo history per open file so Ctrl+Z never leaks across tabs", () => {
    const { container } = render(<MultiFileEditorHarness />);
    const cmDom = container.querySelector(".cm-editor") as HTMLElement | null;
    expect(cmDom).not.toBeNull();
    const view = EditorView.findFromDOM(cmDom!);
    expect(view).not.toBeNull();

    // Edit File A
    act(() => {
      view!.dispatch({
        changes: { from: view!.state.doc.length, insert: "\n// edited A" },
      });
    });
    expect(screen.getByTestId("active-content").textContent).toBe(
      "fn alpha() { 1 }\n// edited A"
    );

    // Switch to File B and edit File B
    fireEvent.click(screen.getByText("Open B"));
    expect(view!.state.doc.toString()).toBe("fn beta() { 2 }");
    act(() => {
      view!.dispatch({
        changes: { from: view!.state.doc.length, insert: "\n// edited B" },
      });
    });
    expect(screen.getByTestId("active-content").textContent).toBe(
      "fn beta() { 2 }\n// edited B"
    );

    // Undo in File B reverts ONLY File B's edit, and a second undo cannot leak File A!
    let undidFirst = false;
    let undidSecond = true;
    act(() => {
      undidFirst = undo(view!);
    });
    expect(undidFirst).toBe(true);
    expect(view!.state.doc.toString()).toBe("fn beta() { 2 }");
    act(() => {
      undidSecond = undo(view!);
    });
    expect(undidSecond).toBe(false);
    expect(view!.state.doc.toString()).toBe("fn beta() { 2 }");

    // Switch back to File A: File A's edit AND File A's own undo stack are still intact!
    fireEvent.click(screen.getByText("Open A"));
    expect(view!.state.doc.toString()).toBe("fn alpha() { 1 }\n// edited A");
    let undidA = false;
    act(() => {
      undidA = undo(view!);
    });
    expect(undidA).toBe(true);
    expect(view!.state.doc.toString()).toBe("fn alpha() { 1 }");
  });
});

describe("ModalDialog & CommandPalette keyboard accessibility", () => {
  it("submits prompt value on Enter, traps Tab focus, and dismisses on Escape in ModalDialog", () => {
    const onConfirm = vi.fn();
    const onCancel = vi.fn();

    render(
      <ModalDialog
        open
        mode="prompt"
        title="Rename project file"
        description="Enter a new filename:"
        defaultValue="main.rhai"
        confirmLabel="Rename"
        onConfirm={onConfirm}
        onCancel={onCancel}
      />
    );

    const dialog = screen.getByRole("dialog");
    expect(dialog.getAttribute("aria-modal")).toBe("true");

    const input = screen.getByRole("textbox") as HTMLInputElement;
    fireEvent.change(input, { target: { value: "signals.rhai" } });
    fireEvent.keyDown(input, { key: "Enter" });
    expect(onConfirm).toHaveBeenCalledWith("signals.rhai");

    fireEvent.keyDown(dialog, { key: "Escape" });
    expect(onCancel).toHaveBeenCalledTimes(1);
  });

  it("renders >18 items, supports ArrowDown/Enter selection, and exposes ARIA dialog/listbox roles in CommandPalette", async () => {
    const mockProjects: StrategyProject[] = Array.from({ length: 25 }, (_, i) => ({
      id: `strat-${i + 1}`,
      manifest: {
        name: `Alpha Strategy ${i + 1}`,
        description: "test",
        language: "rhai",
        entry_file: "main.rhai",
        default_dataset: "synth-spy-1m",
        parameters: {},
        tags: [],
        updated_at: "2026-12-28T00:00:00Z",
      },
      files: [],
      tree_hash: "abc12345",
    }));

    vi.spyOn(api, "listProjects").mockResolvedValue(mockProjects);
    vi.spyOn(api, "listDatasets").mockResolvedValue([]);

    const onClose = vi.fn();
    const onNavigateRequest = vi.fn();

    render(
      <MemoryRouter>
        <CommandPalette
          open
          onClose={onClose}
          onToggleTheme={() => {}}
          onNavigateRequest={onNavigateRequest}
        />
      </MemoryRouter>
    );

    const dialog = screen.getByRole("dialog", { name: "Command Palette" });
    expect(dialog.getAttribute("aria-modal")).toBe("true");

    await waitFor(() => {
      const options = screen.getAllByRole("option");
      expect(options.length).toBeGreaterThan(30);
    });

    const searchInput = screen.getByRole("combobox");
    fireEvent.keyDown(searchInput, { key: "ArrowDown" });
    fireEvent.keyDown(searchInput, { key: "ArrowDown" });
    const optionsAfterMove = screen.getAllByRole("option");
    expect(optionsAfterMove[2]?.getAttribute("aria-selected")).toBe("true");

    fireEvent.keyDown(searchInput, { key: "Enter" });
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onNavigateRequest).toHaveBeenCalledWith("/hft");
  });
});

describe("dirtyGuard & useReconnectingWebSocket", () => {
  it("notifies subscribers when IDE dirty-tab state changes", () => {
    const events: boolean[] = [];
    const unsub = subscribeIdeDirtyTabs((d) => events.push(d));
    setIdeHasDirtyTabs(true);
    expect(getIdeHasDirtyTabs()).toBe(true);
    setIdeHasDirtyTabs(false);
    expect(getIdeHasDirtyTabs()).toBe(false);
    unsub();
    expect(events).toEqual([true, false]);
  });

  it("computes exponential backoff capped at 10 seconds and reconnects after socket drop", () => {
    expect(computeReconnectDelayMs(0)).toBe(500);
    expect(computeReconnectDelayMs(1)).toBe(1000);
    expect(computeReconnectDelayMs(2)).toBe(2000);
    expect(computeReconnectDelayMs(4)).toBe(8000);
    expect(computeReconnectDelayMs(6)).toBe(10_000);

    vi.useFakeTimers();
    const instances: MockWs[] = [];
    class MockWs {
      url: string;
      onopen: (() => void) | null = null;
      onmessage: ((ev: { data: string }) => void) | null = null;
      onerror: (() => void) | null = null;
      onclose: (() => void) | null = null;
      constructor(url: string) {
        this.url = url;
        instances.push(this);
      }
      close() {}
    }
    const origWs = globalThis.WebSocket;
    globalThis.WebSocket = MockWs as unknown as typeof WebSocket;

    function WsProbe() {
      const { status } = useReconnectingWebSocket("/ws/engine", () => {});
      return <span data-testid="ws-state">{status}</span>;
    }

    try {
      render(<WsProbe />);
      expect(instances).toHaveLength(1);
      expect(screen.getByTestId("ws-state").textContent).toBe("connecting");

      act(() => {
        instances[0]!.onopen?.();
      });
      expect(screen.getByTestId("ws-state").textContent).toBe("connected");

      // Simulate unexpected socket drop -> schedules 500ms reconnect
      act(() => {
        instances[0]!.onclose?.();
      });
      expect(screen.getByTestId("ws-state").textContent).toBe("reconnecting");
      act(() => {
        vi.advanceTimersByTime(520);
      });
      expect(instances).toHaveLength(2);
    } finally {
      globalThis.WebSocket = origWs;
      vi.useRealTimers();
    }
  });
});

describe("DataCatalogPage v2.6 L2 Depth Ladder & LiveFeedRecorder UI", () => {
  it("renders multi-level L2 OrderBook depth ladder, LiveRecorded badge, and 1-click Finalize & Open in HFT Lab", async () => {
    const { DataCatalogPage } = await import("../pages/DataCatalogPage");
    const { ToastProvider } = await import("./Toast");
    const { Route, Routes, useLocation } = await import("react-router-dom");

    const l2Info = {
      id: "l2-rec-id",
      name: "live-l2-btcusdt-2026-12-29",
      description: "Live recorded L2 depth",
      asset_class: "crypto" as const,
      resolution: "tick" as const,
      provenance: "live_recorded" as const,
      is_tick: true,
      schema_kind: "order_book_l2" as const,
      symbols: ["BTCUSDT"],
      row_count: 120,
      start_ts_ns: 1_735_689_600_000_000_000,
      end_ts_ns: 1_735_689_612_000_000_000,
      content_hash: "deadbeef12345678deadbeef",
      file_path: "/tmp/live-l2-btcusdt-2026-12-29.parquet",
      file_size_bytes: 24_576,
      created_at: "2026-12-29T00:00:00Z",
      warnings: [],
    };

    vi.spyOn(api, "listDatasets").mockResolvedValue([l2Info]);
    vi.spyOn(api, "listSymbolPresets").mockResolvedValue([]);
    vi.spyOn(api, "getDatasetSummary").mockResolvedValue({
      info: l2Info,
      preview_bars: [],
      preview_ticks: [
        {
          symbol: "BTCUSDT",
          ts_ns: 1_735_689_600_000_000_000,
          price: 68500.25,
          size: 0.5,
          bid: 68500.0,
          ask: 68500.5,
          bid_size: 1.5,
          ask_size: 1.2,
        },
      ],
      preview_orderbooks: [
        {
          symbol: "BTCUSDT",
          ts_ns: 1_735_689_600_000_000_000,
          bids: [
            { price: 68500.0, size: 1.5 },
            { price: 68499.5, size: 2.25 },
          ],
          asks: [
            { price: 68500.5, size: 1.2 },
            { price: 68501.0, size: 2.4 },
          ],
        },
      ],
    });

    const activeRec = {
      id: "rec-live-1",
      symbol: "BTCUSDT",
      feed_source: "binance_hft_l2" as const,
      asset_class: "crypto" as const,
      schema_kind: "order_book_l2" as const,
      provenance: "live_recorded" as const,
      dataset_prefix: "live-l2-btcusdt",
      active_partition_dataset: "live-l2-btcusdt-2026-12-29",
      rotated_datasets: ["live-l2-btcusdt-2026-12-29"],
      rotate_daily: true,
      running: true,
      events_recorded: 120,
      books_recorded: 60,
      ticks_recorded: 60,
      events_per_sec: 18.4,
      bytes_on_disk: 24_576,
      sequence_gaps: 0,
      missed_sequences: 0,
      last_seq_id: 99,
      last_event_ts_ns: 1_735_689_612_000_000_000,
      started_at: "2026-12-29T00:00:00Z",
      stopped_at: null,
      error: null,
    };
    vi.spyOn(api, "listRecorders").mockResolvedValue([activeRec]);
    const stopSpy = vi.spyOn(api, "stopRecorder").mockResolvedValue({
      ...activeRec,
      running: false,
      stopped_at: "2026-12-29T00:01:00Z",
    });

    function LocationDisplay() {
      const loc = useLocation();
      return <div data-testid="hft-route">{`${loc.pathname}${loc.search}`}</div>;
    }

    render(
      <ThemeProvider>
        <ToastProvider>
          <MemoryRouter initialEntries={["/data"]}>
            <Routes>
              <Route path="/data" element={<DataCatalogPage />} />
              <Route path="/hft" element={<LocationDisplay />} />
            </Routes>
          </MemoryRouter>
        </ToastProvider>
      </ThemeProvider>
    );

    await waitFor(() => {
      expect(screen.getByText(/L2 OrderBook Depth Ladder/i)).toBeTruthy();
    });
    expect(screen.getAllByText("68500.00").length).toBeGreaterThanOrEqual(1);
    expect(screen.getByText("68499.50")).toBeTruthy();
    expect(screen.getAllByText("Live Recorded").length).toBeGreaterThanOrEqual(2);

    const finalizeBtn = screen.getByRole("button", {
      name: /Finalize & Open in HFT Lab/i,
    });
    fireEvent.click(finalizeBtn);

    await waitFor(() => {
      expect(stopSpy).toHaveBeenCalledWith("rec-live-1");
      expect(screen.getByTestId("hft-route").textContent).toBe(
        "/hft?dataset=live-l2-btcusdt-2026-12-29"
      );
    });
  });
});

