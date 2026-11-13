import { createContext, useContext, useEffect, useState } from "react";

import { ApiError, apiGet } from "./api";

export const TokenContext = createContext<string | null>(null);

/** CORE-009: calls `onEvent` for server notifications; returns whether the socket is authenticated and open. */
export function useEvents(onEvent: (topic: string) => void): boolean {
  const token = useContext(TokenContext);
  const [connected, setConnected] = useState(false);
  useEffect(() => {
    if (!token) return;
    const scheme = window.location.protocol === "https:" ? "wss:" : "ws:";
    const socket = new WebSocket(`${scheme}//${window.location.host}/api/ws`);
    socket.onopen = () => socket.send(JSON.stringify({ token }));
    socket.onmessage = (message) => {
      const body = JSON.parse(String(message.data)) as { type: string; topic?: string };
      if (body.type === "ready") setConnected(true);
      else if (body.type === "event" && body.topic) onEvent(body.topic);
      else if (body.type === "dropped") onEvent("*");
    };
    socket.onclose = () => setConnected(false);
    return () => socket.close();
    // eslint-disable-next-line react-hooks/exhaustive-deps -- the handler only bumps a counter
  }, [token]);
  return connected;
}

export interface Loadable<T> {
  data: T | null;
  error: ApiError | Error | null;
  loading: boolean;
}

/** GET an API path with the session token; re-fetches when the path or `refresh` changes. */
export function useApi<T>(path: string | null, refresh = 0): Loadable<T> {
  const token = useContext(TokenContext);
  const [state, setState] = useState<Loadable<T>>({ data: null, error: null, loading: path !== null });
  useEffect(() => {
    if (path === null) return;
    let cancelled = false;
    setState((previous) => ({ data: refresh > 0 ? previous.data : null, error: null, loading: true }));
    apiGet<T>(path, token)
      .then((data) => !cancelled && setState({ data, error: null, loading: false }))
      .catch((error: Error) => !cancelled && setState({ data: null, error, loading: false }));
    return () => {
      cancelled = true;
    };
  }, [path, token, refresh]);
  return state;
}
