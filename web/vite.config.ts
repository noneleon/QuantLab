import fs from "node:fs";
import path from "node:path";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

function readLocalDevApiToken(): string {
  try {
    const tokenPath = path.resolve(__dirname, "../data/.api_token");
    return fs.readFileSync(tokenPath, "utf8").trim();
  } catch {
    return "";
  }
}

export default defineConfig({
  plugins: [react()],
  base: "/",
  build: { outDir: "dist", sourcemap: false, assetsInlineLimit: 0 },
  server: {
    host: "127.0.0.1",
    port: 5173,
    proxy: {
      "/api": {
        target: "http://127.0.0.1:8765",
        configure: (proxy) => {
          proxy.on("proxyReq", (proxyReq) => {
            const tok = readLocalDevApiToken();
            if (tok && !proxyReq.getHeader("x-quantlab-token")) {
              proxyReq.setHeader("x-quantlab-token", tok);
            }
          });
        },
      },
      "/ws": {
        target: "ws://127.0.0.1:8765",
        ws: true,
        configure: (proxy) => {
          proxy.on("proxyReqWs", (proxyReq) => {
            const tok = readLocalDevApiToken();
            if (tok && !proxyReq.getHeader("x-quantlab-token")) {
              proxyReq.setHeader("x-quantlab-token", tok);
            }
          });
        },
      },
    },
  },
  test: { environment: "node", include: ["src/**/*.test.{ts,tsx}"] },
});
