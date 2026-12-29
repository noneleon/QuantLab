import { useEffect, useRef, useState } from "react";

import { wsUrl } from "../api";

export type WsConnectionStatus =
  | "connecting"
  | "connected"
  | "reconnecting"
  | "disconnected";

export function computeReconnectDelayMs(attempt: number): number {
  const clamped = Math.max(0, Math.min(attempt, 10));
  return Math.min(10_000, 500 * Math.pow(2, clamped));
}

export function useReconnectingWebSocket(
  path: string | null,
  onMessage: (rawData: string) => void
): { status: WsConnectionStatus; reconnectAttempt: number } {
  const [status, setStatus] = useState<WsConnectionStatus>(
    path ? "connecting" : "disconnected"
  );
  const [reconnectAttempt, setReconnectAttempt] = useState(0);
  const onMessageRef = useRef(onMessage);
  onMessageRef.current = onMessage;

  useEffect(() => {
    if (!path || typeof WebSocket === "undefined") {
      setStatus("disconnected");
      setReconnectAttempt(0);
      return;
    }

    let disposed = false;
    let ws: WebSocket | null = null;
    let timerId: number | null = null;
    let attempt = 0;

    const connect = () => {
      if (disposed) return;
      setStatus(attempt === 0 ? "connecting" : "reconnecting");
      try {
        ws = new WebSocket(wsUrl(path));
      } catch {
        scheduleReconnect();
        return;
      }

      ws.onopen = () => {
        if (disposed) return;
        attempt = 0;
        setReconnectAttempt(0);
        setStatus("connected");
      };

      ws.onmessage = (ev) => {
        if (disposed) return;
        if (typeof ev.data === "string") {
          onMessageRef.current(ev.data);
        }
      };

      ws.onerror = () => {
        // Browser fires onclose immediately after onerror; reconnect is scheduled there.
      };

      ws.onclose = () => {
        if (disposed) return;
        scheduleReconnect();
      };
    };

    const scheduleReconnect = () => {
      if (disposed) return;
      const delay = computeReconnectDelayMs(attempt);
      attempt += 1;
      setReconnectAttempt(attempt);
      setStatus("reconnecting");
      timerId = window.setTimeout(connect, delay);
    };

    connect();

    return () => {
      disposed = true;
      if (timerId !== null) {
        window.clearTimeout(timerId);
      }
      if (ws) {
        ws.onopen = null;
        ws.onmessage = null;
        ws.onerror = null;
        ws.onclose = null;
        try {
          ws.close();
        } catch {
          // Ignore close errors during teardown.
        }
      }
    };
  }, [path]);

  return { status, reconnectAttempt };
}
