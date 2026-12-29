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
