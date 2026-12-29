import { useEffect, useId, useRef, useState } from "react";

export interface ModalDialogProps {
  open: boolean;
  mode?: "confirm" | "prompt";
  title: string;
  description?: string;
  defaultValue?: string;
  placeholder?: string;
  confirmLabel?: string;
  cancelLabel?: string;
  danger?: boolean;
  allowEmpty?: boolean;
  onConfirm: (value: string) => void;
  onCancel: () => void;
}

export function ModalDialog({
  open,
  mode = "confirm",
  title,
  description,
  defaultValue = "",
  placeholder = "",
  confirmLabel = "Confirm",
  cancelLabel = "Cancel",
  danger = false,
  allowEmpty = false,
  onConfirm,
  onCancel,
}: ModalDialogProps) {
  const titleId = useId();
  const descId = useId();
  const dialogRef = useRef<HTMLDivElement | null>(null);
  const inputRef = useRef<HTMLInputElement | null>(null);
  const confirmBtnRef = useRef<HTMLButtonElement | null>(null);
  const prevFocusRef = useRef<HTMLElement | null>(null);
  const [value, setValue] = useState(defaultValue);

  useEffect(() => {
    if (!open) return;
    setValue(defaultValue);
    prevFocusRef.current =
      typeof document !== "undefined" && document.activeElement instanceof HTMLElement
        ? document.activeElement
        : null;

    const raf = window.requestAnimationFrame(() => {
      if (mode === "prompt" && inputRef.current) {
        inputRef.current.focus();
        inputRef.current.select();
      } else if (confirmBtnRef.current) {
        confirmBtnRef.current.focus();
      }
    });

    return () => {
      window.cancelAnimationFrame(raf);
      if (prevFocusRef.current && typeof prevFocusRef.current.focus === "function") {
        try {
          prevFocusRef.current.focus();
        } catch {
          // Element may have unmounted.
        }
      }
    };
  }, [defaultValue, mode, open]);

  if (!open) return null;

  const canSubmit = mode === "confirm" || allowEmpty || value.trim().length > 0;

  const submit = () => {
    if (!canSubmit) return;
    onConfirm(mode === "prompt" ? value.trim() : "");
  };

  const handleKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    if (e.key === "Escape") {
      e.preventDefault();
      e.stopPropagation();
      onCancel();
      return;
    }
    if (e.key === "Tab" && dialogRef.current) {
      const focusable = Array.from(
        dialogRef.current.querySelectorAll<HTMLElement>(
          'input:not([disabled]), button:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])'
        )
      );
      if (focusable.length === 0) return;
      const first = focusable[0];
      const last = focusable[focusable.length - 1];
      if (!first || !last) return;
      const active = document.activeElement;
      if (e.shiftKey) {
        if (active === first || !dialogRef.current.contains(active)) {
          e.preventDefault();
          last.focus();
        }
      } else if (active === last || !dialogRef.current.contains(active)) {
        e.preventDefault();
        first.focus();
      }
    }
  };

  return (
    <div className="modal-backdrop" onClick={onCancel}>
      <div
        ref={dialogRef}
        className="modal-card"
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        aria-describedby={description ? descId : undefined}
        onClick={(e) => e.stopPropagation()}
        onKeyDown={handleKeyDown}
      >
        <div className="modal-title" id={titleId}>
          {title}
        </div>
        {description && (
          <div
            id={descId}
            className="muted"
            style={{ fontSize: 12.5, lineHeight: 1.5, marginBottom: 12 }}
          >
            {description}
          </div>
        )}
        {mode === "prompt" && (
          <div className="field" style={{ marginBottom: 14 }}>
            <input
              ref={inputRef}
              type="text"
              value={value}
              placeholder={placeholder}
              aria-label={title}
              onChange={(e) => setValue(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  e.preventDefault();
                  submit();
                }
              }}
            />
          </div>
        )}
        <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
          <button type="button" onClick={onCancel}>
            {cancelLabel}
          </button>
          <button
            ref={confirmBtnRef}
            type="button"
            className={danger ? "btn-danger" : "btn-primary"}
            disabled={!canSubmit}
            onClick={submit}
          >
            {confirmLabel}
          </button>
        </div>
      </div>
    </div>
  );
}
