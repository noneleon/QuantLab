import { autocompletion, type CompletionContext } from "@codemirror/autocomplete";
import { python } from "@codemirror/lang-python";
import { HighlightStyle, StreamLanguage, syntaxHighlighting } from "@codemirror/language";
import { Compartment, EditorState, RangeSetBuilder } from "@codemirror/state";
import { Decoration, EditorView, keymap } from "@codemirror/view";
import { tags as t } from "@lezer/highlight";
import { basicSetup } from "codemirror";
import { useEffect, useRef } from "react";

import { useTheme, type ThemeMode } from "../theme";

export interface CodeEditorProps {
  value: string;
  filename: string;
  docKey?: string;
  stateCacheRef?: React.MutableRefObject<Map<string, EditorState>>;
  onChange: (next: string) => void;
  onSave?: () => void;
  onRun?: () => void;
  errorLine?: number | null;
  jumpToLine?: { line: number; seq: number } | null;
}

const RHAI_KEYWORDS = new Set([
  "fn", "let", "const", "if", "else", "while", "loop", "for", "in",
  "break", "continue", "return", "throw", "try", "catch", "switch",
  "true", "false", "null", "private", "import", "export", "as", "is",
]);

const rhaiLanguage = StreamLanguage.define({
  token(stream) {
    if (stream.eatSpace()) return null;
    if (stream.match("//")) {
      stream.skipToEnd();
      return "comment";
    }
    if (stream.match("/*")) {
      while (!stream.eol()) {
        if (stream.match("*/")) break;
        stream.next();
      }
      return "comment";
    }
    if (stream.match(/"([^"\\]|\\.)*"/)) return "string";
    if (stream.match(/'([^'\\]|\\.)*'/)) return "string";
    if (stream.match(/0x[0-9a-fA-F_]+|\d+(\.\d+)?/)) return "number";
    if (stream.match(/[a-zA-Z_][a-zA-Z0-9_]*/)) {
      const word = stream.current();
      if (RHAI_KEYWORDS.has(word)) return "keyword";
      if (word === "ctx" || word === "bar" || word === "tick" || word === "order") {
        return "variableName.special";
      }
      return "variableName";
    }
    stream.next();
    return "operator";
  },
});

const tomlLanguage = StreamLanguage.define({
  token(stream) {
    if (stream.eatSpace()) return null;
    if (stream.match("#")) {
      stream.skipToEnd();
      return "comment";
    }
    if (stream.match(/^\[[^\]]+\]/)) return "keyword";
    if (stream.match(/"([^"\\]|\\.)*"/)) return "string";
    if (stream.match(/\d+(\.\d+)?/)) return "number";
    if (stream.match(/true|false/)) return "bool";
    if (stream.match(/[a-zA-Z0-9_-]+(?=\s*=)/)) return "propertyName";
    stream.next();
    return null;
  },
});

const RHAI_COMPLETIONS = [
  { label: "ctx.param_str", detail: "(key, default) -> string", info: "Read string parameter" },
  { label: "ctx.param_int", detail: "(key, default) -> int", info: "Read integer parameter" },
  { label: "ctx.param_float", detail: "(key, default) -> float", info: "Read float parameter" },
  { label: "ctx.sma", detail: "(sym, period) -> key", info: "Rust O(1) Simple Moving Average" },
  { label: "ctx.ema", detail: "(sym, period) -> key", info: "Rust O(1) Exponential Moving Average" },
  { label: "ctx.dema", detail: "(sym, period) -> key", info: "Double Exponential Moving Average" },
  { label: "ctx.tema", detail: "(sym, period) -> key", info: "Triple Exponential Moving Average" },
  { label: "ctx.wma", detail: "(sym, period) -> key", info: "Weighted Moving Average" },
  { label: "ctx.rsi", detail: "(sym, period) -> key", info: "Wilder Relative Strength Index" },
  { label: "ctx.stoch", detail: "(sym, k_period, d_period) -> key", info: "Stochastic Oscillator (aux: k, d)" },
  { label: "ctx.willr", detail: "(sym, period) -> key", info: "Williams %R" },
  { label: "ctx.cci", detail: "(sym, period) -> key", info: "Commodity Channel Index" },
  { label: "ctx.roc", detail: "(sym, period) -> key", info: "Rate of Change (%)" },
  { label: "ctx.mom", detail: "(sym, period) -> key", info: "Price Momentum" },
  { label: "ctx.bb", detail: "(sym, period, k) -> key", info: "Bollinger Bands (aux: upper, middle, lower, percent_b)" },
  { label: "ctx.keltner", detail: "(sym, period, mult) -> key", info: "Keltner Channels" },
  { label: "ctx.donchian", detail: "(sym, period) -> key", info: "Donchian Channels" },
  { label: "ctx.macd", detail: "(sym, fast, slow, sig) -> key", info: "MACD (aux: macd, signal, histogram)" },
  { label: "ctx.atr", detail: "(sym, period) -> key", info: "Average True Range" },
  { label: "ctx.adx", detail: "(sym, period) -> key", info: "Average Directional Index (aux: plus_di, minus_di)" },
  { label: "ctx.stddev", detail: "(sym, period) -> key", info: "Rolling Standard Deviation" },
  { label: "ctx.zscore", detail: "(sym, period) -> key", info: "Rolling Z-Score" },
  { label: "ctx.vwap", detail: "(sym) -> key", info: "Volume-Weighted Average Price" },
  { label: "ctx.obv", detail: "(sym) -> key", info: "On-Balance Volume" },
  { label: "ctx.ind_ready", detail: "(key) -> bool", info: "Check if indicator warm-up is complete" },
  { label: "ctx.ind_value", detail: "(key) -> float", info: "Read primary indicator value" },
  { label: "ctx.ind_aux", detail: "(key, field) -> float", info: "Read auxiliary band/line (upper/lower/signal)" },
  { label: "ctx.consolidate", detail: "(sym, period_secs)", info: "Register BarConsolidator -> on_consolidated_bar" },
  { label: "ctx.schedule_every", detail: "(every_n_bars, name)", info: "Register interval callback -> on_schedule" },
  { label: "ctx.set_holdings", detail: "(sym, weight)", info: "Rebalance symbol to target portfolio weight" },
  { label: "ctx.rebalance", detail: "(weights_map)", info: "Multi-asset target-weight portfolio rebalance" },
  { label: "ctx.market_order", detail: "(sym, qty)", info: "Submit market order (+buy / -sell)" },
  { label: "ctx.limit_order", detail: "(sym, qty, price)", info: "Submit limit order" },
  { label: "ctx.stop_order", detail: "(sym, qty, stop_px)", info: "Submit stop trigger order" },
  { label: "ctx.trailing_stop", detail: "(sym, qty, trail_pct)", info: "Submit ratcheting trailing stop (%)" },
  { label: "ctx.bracket_order", detail: "(sym, qty, tp_px, sl_px)", info: "Market entry + OCO linked TP & SL exits" },
  { label: "ctx.liquidate", detail: "(sym)", info: "Liquidate symbol (or all holdings)" },
  { label: "ctx.cancel_all", detail: "(sym)", info: "Cancel open orders" },
  { label: "ctx.position_qty", detail: "(sym) -> float", info: "Current position quantity" },
  { label: "ctx.is_invested", detail: "(sym) -> bool", info: "True if holding non-zero position" },
  { label: "ctx.equity", detail: "() -> float", info: "Current total portfolio equity" },
  { label: "ctx.plot", detail: "(chart, series, val)", info: "Emit custom chart data point" },
  { label: "ctx.log", detail: "(msg)", info: "Write entry to strategy console log" },
  { label: "ctx.store_get", detail: "(key) -> string", info: "Read persistent Object Store key" },
  { label: "ctx.store_set", detail: "(key, val)", info: "Write persistent Object Store key" },
];

const PYTHON_COMPLETIONS = [
  { label: "self.get_parameter", detail: "(key, default)", info: "Read strategy parameter" },
  { label: "self.sma", detail: "(sym, period)", info: "Rust O(1) SMA" },
  { label: "self.ema", detail: "(sym, period)", info: "Rust O(1) EMA" },
  { label: "self.dema", detail: "(sym, period)", info: "Rust DEMA" },
  { label: "self.tema", detail: "(sym, period)", info: "Rust TEMA" },
  { label: "self.wma", detail: "(sym, period)", info: "Rust WMA" },
  { label: "self.rsi", detail: "(sym, period=14)", info: "Rust Wilder RSI" },
  { label: "self.stoch", detail: "(sym, period=14, d_period=3)", info: "Stochastic KD" },
  { label: "self.bb", detail: "(sym, period=20, k=2.0)", info: "Bollinger Bands" },
  { label: "self.keltner", detail: "(sym, period=20, mult=1.5)", info: "Keltner Channels" },
  { label: "self.donchian", detail: "(sym, period=20)", info: "Donchian Channels" },
  { label: "self.macd", detail: "(sym, 12, 26, 9)", info: "MACD" },
  { label: "self.atr", detail: "(sym, period=14)", info: "ATR" },
  { label: "self.adx", detail: "(sym, period=14)", info: "ADX (+DI / -DI)" },
  { label: "self.zscore", detail: "(sym, period=20)", info: "Rolling Z-Score" },
  { label: "self.vwap", detail: "(sym)", info: "VWAP" },
  { label: "self.obv", detail: "(sym)", info: "On-Balance Volume" },
  { label: "self.consolidate", detail: "(sym, period_secs)", info: "BarConsolidator -> on_consolidated_bar" },
  { label: "self.schedule_every", detail: "(every_n_bars, name)", info: "Scheduled callback -> on_schedule" },
  { label: "self.set_holdings", detail: "(sym, weight)", info: "Rebalance to target weight" },
  { label: "self.rebalance_portfolio", detail: "({sym: weight})", info: "Multi-asset target-weight rebalance" },
  { label: "self.market_order", detail: "(sym, qty)", info: "Submit market order" },
  { label: "self.limit_order", detail: "(sym, qty, limit_price)", info: "Submit limit order" },
  { label: "self.stop_order", detail: "(sym, qty, stop_price)", info: "Submit stop order" },
  { label: "self.trailing_stop_order", detail: "(sym, qty, trailing_pct)", info: "Submit trailing stop order" },
  { label: "self.bracket_order", detail: "(sym, qty, take_profit, stop_loss)", info: "Market entry + OCO TP/SL exits" },
  { label: "self.liquidate", detail: "(symbol=None)", info: "Liquidate position(s)" },
  { label: "self.plot", detail: "(chart, series, value)", info: "Emit custom chart series" },
  { label: "self.object_store.save", detail: "(key, value)", info: "Persist key in Object Store" },
];

function quantCompletions(isPython: boolean) {
  return (context: CompletionContext) => {
    const word = context.matchBefore(/[\w.]+/);
    if (!word || (word.from === word.to && !context.explicit)) return null;
    const list = isPython ? PYTHON_COMPLETIONS : RHAI_COMPLETIONS;
    return {
      from: word.from,
      options: list.map((c) => ({ ...c, type: "method" })),
    };
  };
}

const darkTheme = EditorView.theme(
  {
    "&": {
      backgroundColor: "#070b14",
      color: "#e2e8f0",
      height: "100%",
    },
    ".cm-content": {
      caretColor: "#f59e0b",
      padding: "10px 0",
    },
    ".cm-gutters": {
      backgroundColor: "#090e19",
      color: "#55667f",
      borderRight: "1px solid rgba(148,163,184,0.12)",
    },
    ".cm-activeLineGutter": {
      backgroundColor: "rgba(56, 189, 248, 0.1)",
      color: "#cbd5e1",
    },
    ".cm-activeLine": {
      backgroundColor: "rgba(148, 163, 184, 0.055)",
    },
    "&.cm-focused .cm-selectionBackground, ::selection": {
      backgroundColor: "rgba(56, 189, 248, 0.25)",
    },
    ".cm-cursor": {
      borderLeftColor: "#f59e0b",
    },
    ".cm-tooltip-autocomplete": {
      backgroundColor: "#0f172a",
      border: "1px solid rgba(148,163,184,0.28)",
      color: "#e2e8f0",
    },
  },
  { dark: true }
);

const lightTheme = EditorView.theme(
  {
    "&": {
      backgroundColor: "#ffffff",
      color: "#0f172a",
      height: "100%",
    },
    ".cm-content": {
      caretColor: "#d97706",
      padding: "10px 0",
    },
    ".cm-gutters": {
      backgroundColor: "#f1f5f9",
      color: "#64748b",
      borderRight: "1px solid rgba(15, 23, 42, 0.1)",
    },
    ".cm-activeLineGutter": {
      backgroundColor: "rgba(2, 132, 199, 0.12)",
      color: "#0f172a",
    },
    ".cm-activeLine": {
      backgroundColor: "rgba(2, 132, 199, 0.055)",
    },
    "&.cm-focused .cm-selectionBackground, ::selection": {
      backgroundColor: "rgba(2, 132, 199, 0.2)",
    },
    ".cm-cursor": {
      borderLeftColor: "#d97706",
    },
    ".cm-tooltip-autocomplete": {
      backgroundColor: "#ffffff",
      border: "1px solid rgba(15, 23, 42, 0.18)",
      color: "#0f172a",
    },
  },
  { dark: false }
);

const darkHighlightStyle = HighlightStyle.define([
  { tag: t.keyword, color: "#c084fc", fontWeight: "600" },
  { tag: t.comment, color: "#64748b", fontStyle: "italic" },
  { tag: t.string, color: "#34d399" },
  { tag: t.number, color: "#fbbf24" },
  { tag: t.bool, color: "#f97316" },
  { tag: t.variableName, color: "#e2e8f0" },
  { tag: t.special(t.variableName), color: "#38bdf8", fontWeight: "600" },
  { tag: t.propertyName, color: "#38bdf8" },
  { tag: t.function(t.variableName), color: "#60a5fa" },
  { tag: t.operator, color: "#94a3b8" },
]);

const lightHighlightStyle = HighlightStyle.define([
  { tag: t.keyword, color: "#7c3aed", fontWeight: "600" },
  { tag: t.comment, color: "#64748b", fontStyle: "italic" },
  { tag: t.string, color: "#059669" },
  { tag: t.number, color: "#b45309" },
  { tag: t.bool, color: "#c2410c" },
  { tag: t.variableName, color: "#0f172a" },
  { tag: t.special(t.variableName), color: "#0284c7", fontWeight: "600" },
  { tag: t.propertyName, color: "#0284c7" },
  { tag: t.function(t.variableName), color: "#2563eb" },
  { tag: t.operator, color: "#475569" },
]);

function buildThemeExtensions(mode: ThemeMode) {
  return mode === "light"
    ? [lightTheme, syntaxHighlighting(lightHighlightStyle)]
    : [darkTheme, syntaxHighlighting(darkHighlightStyle)];
}

function buildErrorLineExtensions(errorLine?: number | null) {
  if (!errorLine || errorLine < 1) return [];
  return [
    EditorView.decorations.compute(["doc"], (state) => {
      if (state.doc.lines < 1) return Decoration.none;
      const lineNo = Math.min(Math.max(1, Math.floor(errorLine)), state.doc.lines);
      const line = state.doc.line(lineNo);
      const builder = new RangeSetBuilder<Decoration>();
      builder.add(line.from, line.from, Decoration.line({ class: "cm-error-line" }));
      return builder.finish();
    }),
  ];
}

export function CodeEditor({
  value,
  filename,
  docKey,
  stateCacheRef,
  onChange,
  onSave,
  onRun,
  errorLine,
  jumpToLine,
}: CodeEditorProps) {
  const { theme } = useTheme();
  const containerRef = useRef<HTMLDivElement | null>(null);
  const viewRef = useRef<EditorView | null>(null);
  const localCacheRef = useRef<Map<string, EditorState>>(new Map());
  const scrollCacheRef = useRef<Map<string, number>>(new Map());
  const themeCompRef = useRef(new Compartment());
  const errLineCompRef = useRef(new Compartment());
  const onChangeRef = useRef(onChange);
  const onSaveRef = useRef(onSave);
  const onRunRef = useRef(onRun);
  onChangeRef.current = onChange;
  onSaveRef.current = onSave;
  onRunRef.current = onRun;

  const effectiveKey = docKey ?? filename;
  const activeKeyRef = useRef<string>(effectiveKey);
  const ext = filename.toLowerCase().split(".").pop() ?? "";

  const createFileState = (docText: string, fileExt: string) => {
    const langExt =
      fileExt === "py" ? python() : fileExt === "toml" ? tomlLanguage : rhaiLanguage;

    return EditorState.create({
      doc: docText,
      extensions: [
        basicSetup,
        langExt,
        themeCompRef.current.of(buildThemeExtensions(theme)),
        errLineCompRef.current.of(buildErrorLineExtensions(errorLine)),
        autocompletion({ override: [quantCompletions(fileExt === "py")] }),
        keymap.of([
          {
            key: "Mod-s",
            preventDefault: true,
            run: () => {
              onSaveRef.current?.();
              return true;
            },
          },
          {
            key: "F5",
            preventDefault: true,
            run: () => {
              onRunRef.current?.();
              return true;
            },
          },
          {
            key: "Mod-Enter",
            preventDefault: true,
            run: () => {
              onRunRef.current?.();
              return true;
            },
          },
        ]),
        EditorView.updateListener.of((update) => {
          if (update.docChanged) {
            onChangeRef.current(update.state.doc.toString());
          }
        }),
      ],
    });
  };

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const cache = stateCacheRef?.current ?? localCacheRef.current;
    const cached = cache.get(effectiveKey);
    const initialState =
      cached && cached.doc.toString() === value ? cached : createFileState(value, ext);

    const view = new EditorView({ state: initialState, parent: el });
    view.scrollDOM.scrollTop = scrollCacheRef.current.get(effectiveKey) ?? 0;
    viewRef.current = view;
    activeKeyRef.current = effectiveKey;

    return () => {
      const currentCache = stateCacheRef?.current ?? localCacheRef.current;
      currentCache.set(activeKeyRef.current, view.state);
      scrollCacheRef.current.set(activeKeyRef.current, view.scrollDOM.scrollTop);
      view.destroy();
      viewRef.current = null;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    const prevKey = activeKeyRef.current;
    if (prevKey === effectiveKey) return;

    const cache = stateCacheRef?.current ?? localCacheRef.current;
    cache.set(prevKey, view.state);
    scrollCacheRef.current.set(prevKey, view.scrollDOM.scrollTop);
    activeKeyRef.current = effectiveKey;

    const cached = cache.get(effectiveKey);
    const nextState =
      cached && cached.doc.toString() === value ? cached : createFileState(value, ext);
    view.setState(nextState);
    view.dispatch({
      effects: [
        themeCompRef.current.reconfigure(buildThemeExtensions(theme)),
        errLineCompRef.current.reconfigure(buildErrorLineExtensions(errorLine)),
      ],
    });
    view.scrollDOM.scrollTop = scrollCacheRef.current.get(effectiveKey) ?? 0;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [effectiveKey]);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    view.dispatch({
      effects: themeCompRef.current.reconfigure(buildThemeExtensions(theme)),
    });
  }, [theme]);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    view.dispatch({
      effects: errLineCompRef.current.reconfigure(buildErrorLineExtensions(errorLine)),
    });
  }, [errorLine]);

  useEffect(() => {
    const view = viewRef.current;
    if (!view || !jumpToLine || jumpToLine.line < 1) return;
    const lineNo = Math.min(Math.max(1, Math.floor(jumpToLine.line)), view.state.doc.lines);
    const line = view.state.doc.line(lineNo);
    view.dispatch({
      selection: { anchor: line.from },
      effects: EditorView.scrollIntoView(line.from, { y: "center" }),
    });
    view.focus();
  }, [jumpToLine]);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) return;
    const current = view.state.doc.toString();
    if (current !== value) {
      view.dispatch({
        changes: { from: 0, to: current.length, insert: value },
      });
    }
  }, [value]);

  return <div ref={containerRef} className="editor-host" />;
}
