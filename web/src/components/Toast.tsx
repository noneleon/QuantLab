import { createContext, useCallback, useContext, useState, type ReactNode } from "react";

interface ToastMsg {
  id: number;
  kind: "ok" | "err" | "info";
  text: string;
}

interface ToastCtx {
  notify: (text: string, kind?: "ok" | "err" | "info") => void;
}

const Context = createContext<ToastCtx>({ notify: () => {} });

export function useToast() {
  return useContext(Context);
}

let nextId = 1;

export function ToastProvider({ children }: { children: ReactNode }) {
  const [items, setItems] = useState<ToastMsg[]>([]);

  const notify = useCallback((text: string, kind: "ok" | "err" | "info" = "info") => {
    const id = nextId++;
    setItems((prev) => [...prev.slice(-4), { id, kind, text }]);
    window.setTimeout(() => {
      setItems((prev) => prev.filter((x) => x.id !== id));
    }, 4200);
  }, []);

  return (
    <Context.Provider value={{ notify }}>
      {children}
      <div className="toast-stack">
        {items.map((t) => (
          <div key={t.id} className={`toast-item toast-${t.kind}`}>
            <span>{t.text}</span>
            <button
              className="btn-ghost btn-sm"
              onClick={() => setItems((prev) => prev.filter((x) => x.id !== t.id))}
            >
              ×
            </button>
          </div>
        ))}
      </div>
    </Context.Provider>
  );
}
