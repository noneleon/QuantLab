import React, { useState } from "react";
import type { StrategyLanguage, StrategyProject } from "../../api";
import { ModalDialog } from "../../components/ModalDialog";

export type IdeDialogState =
  | { kind: "clone"; defaultName: string }
  | { kind: "delete_project" }
  | { kind: "reset_template" }
  | { kind: "rename_file"; oldPath: string }
  | { kind: "delete_file"; path: string }
  | { kind: "switch_project"; targetProjectId: string }
  | { kind: "close_tab"; path: string };

interface IdeProjectModalsProps {
  showNewModal: boolean;
  onCloseNewModal: () => void;
  templates: StrategyProject[];
  onCreateProject: (body: {
    name: string;
    description: string;
    language: StrategyLanguage;
    template_id: string | null;
  }) => Promise<void>;
  dialog: IdeDialogState | null;
  activeProjectName: string;
  onConfirmDialog: (cur: IdeDialogState, val: string) => void;
  onCancelDialog: () => void;
}

export const IdeProjectModals: React.FC<IdeProjectModalsProps> = ({
  showNewModal,
  onCloseNewModal,
  templates,
  onCreateProject,
  dialog,
  activeProjectName,
  onConfirmDialog,
  onCancelDialog,
}) => {
  const [newProjName, setNewProjName] = useState("");
  const [newProjDesc, setNewProjDesc] = useState("");
  const [newProjLang, setNewProjLang] = useState<StrategyLanguage>("rhai");
  const [newProjTemplate, setNewProjTemplate] = useState<string>("");

  const submitCreate = async () => {
    if (!newProjName.trim()) return;
    await onCreateProject({
      name: newProjName.trim(),
      description: newProjDesc.trim(),
      language: newProjLang,
      template_id: newProjTemplate || null,
    });
    setNewProjName("");
    setNewProjDesc("");
    setNewProjTemplate("");
  };

  return (
    <>
      {showNewModal && (
        <div
          className="modal-backdrop"
          onClick={onCloseNewModal}
          onKeyDown={(e) => {
            if (e.key === "Escape") {
              e.preventDefault();
              onCloseNewModal();
            }
          }}
        >
          <div
            className="modal-card"
            role="dialog"
            aria-modal="true"
            aria-labelledby="ide-new-proj-title"
            onClick={(e) => e.stopPropagation()}
          >
            <h3 id="ide-new-proj-title" style={{ margin: "0 0 12px" }}>
              Create Dynamic Strategy Project
            </h3>
            <div className="form-grid">
              <div className="form-row">
                <label>Project Name</label>
                <input
                  value={newProjName}
                  onChange={(e) => setNewProjName(e.target.value)}
                  placeholder="e.g., my-donchian-trend"
                  autoFocus
                />
              </div>
              <div className="form-row">
                <label>Strategy Runtime</label>
                <select
                  value={newProjLang}
                  onChange={(e) => {
                    setNewProjLang(e.target.value as StrategyLanguage);
                    setNewProjTemplate("");
                  }}
                >
                  <option value="rhai">
                    Rhai Script (Embedded Rust · Microsecond Latency · Zero Deps)
                  </option>
                  <option value="python">Python (QuantConnect QCAlgorithm Compatible)</option>
                </select>
              </div>
              <div className="form-row">
                <label>Starter Template on Disk (Optional)</label>
                <select
                  value={newProjTemplate}
                  onChange={(e) => setNewProjTemplate(e.target.value)}
                >
                  <option value="">Blank Strategy Skeleton</option>
                  {templates
                    .filter((t) => t.manifest.language === newProjLang)
                    .map((t) => (
                      <option key={t.id} value={t.id}>
                        {t.manifest.name} — {t.manifest.description}
                      </option>
                    ))}
                </select>
              </div>
              <div className="form-row">
                <label>Description</label>
                <input
                  value={newProjDesc}
                  onChange={(e) => setNewProjDesc(e.target.value)}
                  placeholder="Signal hypothesis & target timeframe"
                />
              </div>
              <div style={{ display: "flex", justifyContent: "flex-end", gap: 8, marginTop: 6 }}>
                <button onClick={onCloseNewModal}>Cancel</button>
                <button className="btn-primary" onClick={() => void submitCreate()}>
                  Create &amp; Open in IDE
                </button>
              </div>
            </div>
          </div>
        </div>
      )}

      <ModalDialog
        open={dialog !== null}
        mode={dialog?.kind === "clone" || dialog?.kind === "rename_file" ? "prompt" : "confirm"}
        title={
          dialog?.kind === "clone"
            ? "Clone strategy project"
            : dialog?.kind === "delete_project"
              ? "Delete strategy project?"
              : dialog?.kind === "reset_template"
                ? "Reset to starter template?"
                : dialog?.kind === "rename_file"
                  ? "Rename project file"
                  : dialog?.kind === "delete_file"
                    ? "Delete project file?"
                    : dialog?.kind === "switch_project"
                      ? "Discard unsaved edits?"
                      : dialog?.kind === "close_tab"
                        ? "Close unsaved file tab?"
                        : ""
        }
        description={
          dialog?.kind === "clone"
            ? "Enter a name for the cloned strategy project:"
            : dialog?.kind === "delete_project"
              ? `Permanently delete strategy project "${activeProjectName}" and all of its workspace files?`
              : dialog?.kind === "reset_template"
                ? `Restore "${activeProjectName}" back to its original starter template? Unsaved changes will be overwritten.`
                : dialog?.kind === "rename_file"
                  ? `Enter the new filename for "${dialog.oldPath}":`
                  : dialog?.kind === "delete_file"
                    ? `Delete file "${dialog.path}" from "${activeProjectName}"?`
                    : dialog?.kind === "switch_project"
                      ? "You have unsaved edits in open tabs. Switching projects will discard unsaved file changes."
                      : dialog?.kind === "close_tab"
                        ? `Tab "${dialog.path}" has unsaved edits. Close and discard changes?`
                        : undefined
        }
        defaultValue={
          dialog?.kind === "clone"
            ? dialog.defaultName
            : dialog?.kind === "rename_file"
              ? dialog.oldPath
              : ""
        }
        confirmLabel={
          dialog?.kind === "clone"
            ? "Clone Project"
            : dialog?.kind === "delete_project"
              ? "Delete Project"
              : dialog?.kind === "reset_template"
                ? "Reset Template"
                : dialog?.kind === "rename_file"
                  ? "Rename File"
                  : dialog?.kind === "delete_file"
                    ? "Delete File"
                    : dialog?.kind === "switch_project"
                      ? "Discard & Switch"
                      : "Discard & Close"
        }
        danger={dialog?.kind !== "clone" && dialog?.kind !== "rename_file"}
        onConfirm={(val) => {
          if (dialog) onConfirmDialog(dialog, val);
        }}
        onCancel={onCancelDialog}
      />
    </>
  );
};
