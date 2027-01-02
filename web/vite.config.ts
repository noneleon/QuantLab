import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

interface ProxyHeaderCarrier {
  getHeader(name: string): unknown;
  setHeader(name: string, value: string): void;
}

interface EventEmitterLike {
  on(event: string, listener: (req: ProxyHeaderCarrier) => void): void;
}

function readLocalDevApiToken(): string {
  try {
    const proc = (
      globalThis as {
        process?: {
          getBuiltinModule?: (id: string) => {
            readFileSync?: (path: URL, encoding: string) => string;
          };
        };
      }
    ).process;
    const fsMod = proc?.getBuiltinModule?.("node:fs");
    if (!fsMod?.readFileSync) return "";
    const tokenUrl = new URL("../data/.api_token", import.meta.url);
    return fsMod.readFileSync(tokenUrl, "utf8").trim();
  } catch {
    return "";
  }
}

function attachTokenInjector(proxy: unknown, eventName: "proxyReq" | "proxyReqWs"): void {
  const emitter = proxy as EventEmitterLike;
  emitter.on(eventName, (proxyReq) => {
    const tok = readLocalDevApiToken();
    if (tok && !proxyReq.getHeader("x-quantlab-token")) {
      proxyReq.setHeader("x-quantlab-token", tok);
    }
  });
}

export default defineConfig({
  plugins: [react()],
  base: "/",
  build: {
    outDir: "dist",
    sourcemap: false,
    assetsInlineLimit: 0,
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (
            id.includes("node_modules/@codemirror") ||
            id.includes("node_modules/@lezer") ||
            id.includes("node_modules/codemirror")
          ) {
            return "vendor-codemirror";
          }
          if (
            id.includes("node_modules/lightweight-charts") ||
            id.includes("node_modules/fancy-canvas")
          ) {
            return "vendor-charts";
          }
          if (
            id.includes("node_modules/react/") ||
            id.includes("node_modules/react-dom/") ||
            id.includes("node_modules/react-router") ||
            id.includes("node_modules/scheduler/")
          ) {
            return "vendor-react";
          }
          return undefined;
        },
      },
    },
  },
  server: {
    host: "127.0.0.1",
    port: 5173,
    proxy: {
      "/api": {
        target: "http://127.0.0.1:8765",
        configure: (proxy) => attachTokenInjector(proxy, "proxyReq"),
      },
      "/ws": {
        target: "ws://127.0.0.1:8765",
        ws: true,
        configure: (proxy) => attachTokenInjector(proxy, "proxyReqWs"),
      },
    },
  },
  test: { globals: true, environment: "jsdom", include: ["src/**/*.test.{ts,tsx}"] },
});
