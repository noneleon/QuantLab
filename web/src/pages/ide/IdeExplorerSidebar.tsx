import React, { useState } from "react";
import type { StrategyProject } from "../../api";
import { IconFile, IconPlus, IconTrash } from "../../components/Icons";

interface IdeExplorerSidebarProps {
  sidebarWidth: number;
  projects: StrategyProject[];
  activeProjectId: string;
  activeProject: StrategyProject | null;
  activeTabPath: string;
  hasMatchingTemplate: boolean;
  isCompactIde: boolean;
  params: Record<string, string>;
  setParams: React.Dispatch<React.SetStateAction<Record<string, string>>>;
  onShowNewProject: () => void;
  onRequestSwitchProject: (id: string) => void;
  onCloneProject: () => void;
  onResetTemplate: () => void;
  onDeleteProject: () => void;
  onAddFile: (fileName: string) => Promise<boolean>;
  onOpenFile: (projectId: string, path: string) => Promise<void>;
  onRenameFile: (path: string) => void;
  onDeleteFile: (path: string) => void;
  onSaveParamsToManifest: () => void;
  onSwitchToEditorPane: () => void;
}

export const IdeExplorerSidebar: React.FC<IdeExplorerSidebarProps> = ({
  sidebarWidth,
  projects,
  activeProjectId,
  activeProject,
  activeTabPath,
  hasMatchingTemplate,
  isCompactIde,
  params,
  setParams,
  onShowNewProject,
  onRequestSwitchProject,
  onCloneProject,
  onResetTemplate,
  onDeleteProject,
  onAddFile,
  onOpenFile,
  onRenameFile,
  onDeleteFile,
  onSaveParamsToManifest,
  onSwitchToEditorPane,
}) => {
  const [showNewFile, setShowNewFile] = useState(false);
  const [newFileName, setNewFileName] = useState("");
  const [newParamKey, setNewParamKey] = useState("");
  const [newParamVal, setNewParamVal] = useState("");

  const submitAddFile = async () => {
    if (!newFileName.trim()) return;
    const ok = await onAddFile(newFileName.trim());
    if (ok) {
      setNewFileName("");
      setShowNewFile(false);
    }
  };

  return (
    <aside className="ide-sidebar" style={{ width: sidebarWidth }}>
      <div
        className="ide-section"
        style={{ flex: "0 1 38%", display: "flex", flexDirection: "column", minHeight: 150 }}
      >
        <div className="ide-section-head">
          <span>Strategies ({projects.length})</span>
          <button className="btn-sm btn-primary" onClick={onShowNewProject}>
            <IconPlus size={12} /> New
          </button>
        </div>
        <div className="project-list">
          {projects.map((p) => (
            <div
              key={p.id}
              role="button"
              tabIndex={0}
              className={`tree-item ${p.id === activeProjectId ? "active" : ""}`}
              onClick={() => onRequestSwitchProject(p.id)}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  onRequestSwitchProject(p.id);
                }
              }}
            >
              <span style={{ overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }}>
                {p.manifest.name}
              </span>
              <span
                className={`badge ${
                  p.manifest.language === "rhai" ? "badge-rhai" : "badge-python"
                }`}
              >
                {p.manifest.language === "rhai" ? "RHAI" : "PY"}
              </span>
            </div>
          ))}
        </div>
        {activeProject && (
          <div style={{ display: "flex", gap: 5, marginTop: 8 }}>
            <button className="btn-sm" style={{ flex: 1 }} onClick={onCloneProject}>
              Clone
            </button>
            {hasMatchingTemplate && (
              <button
                className="btn-sm"
                onClick={onResetTemplate}
                title="Restore original starter template code"
              >
                Reset
              </button>
            )}
            <button
              className="btn-sm"
              onClick={onDeleteProject}
              title="Delete Project"
              aria-label="Delete Project"
            >
              <IconTrash size={12} />
            </button>
          </div>
        )}
      </div>

      <div
        className="ide-section"
        style={{ flex: "0 1 28%", display: "flex", flexDirection: "column", minHeight: 120 }}
      >
        <div className="ide-section-head">
          <span>Project Files</span>
          <button className="btn-ghost btn-sm" onClick={() => setShowNewFile((v) => !v)}>
            <IconPlus size={12} /> File
          </button>
        </div>
        {showNewFile && (
          <div style={{ display: "flex", gap: 4, marginBottom: 6 }}>
            <input
              value={newFileName}
              onChange={(e) => setNewFileName(e.target.value)}
              placeholder="alpha.rhai / utils.py"
              style={{ flex: 1, minWidth: 0 }}
              onKeyDown={(e) => e.key === "Enter" && void submitAddFile()}
            />
            <button className="btn-sm btn-accent" onClick={() => void submitAddFile()}>
              Add
            </button>
          </div>
        )}
        <div className="file-list">
          {activeProject?.files.map((f) => (
            <div
              key={f.path}
              role="button"
              tabIndex={0}
              className={`tree-item ${f.path === activeTabPath ? "active" : ""}`}
              onClick={() => {
                void onOpenFile(activeProject.id, f.path);
                if (isCompactIde) onSwitchToEditorPane();
              }}
              onKeyDown={(e) => {
                if (e.target !== e.currentTarget) return;
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  void onOpenFile(activeProject.id, f.path);
                  if (isCompactIde) onSwitchToEditorPane();
                }
              }}
            >
              <span style={{ display: "inline-flex", alignItems: "center", gap: 6, minWidth: 0 }}>
                <IconFile size={12} />
                <span
                  className="mono"
                  style={{ fontSize: 11, overflow: "hidden", textOverflow: "ellipsis" }}
                >
                  {f.path}
                </span>
              </span>
              {f.path !== "strategy.toml" && (
                <span style={{ display: "inline-flex", gap: 2 }}>
                  <button
                    className="btn-ghost btn-sm"
                    title="Rename file"
                    aria-label={`Rename ${f.path}`}
                    onClick={(e) => {
                      e.stopPropagation();
                      onRenameFile(f.path);
                    }}
                  >
                    ✎
                  </button>
                  {f.path !== activeProject.manifest.entry_file && (
                    <button
                      className="btn-ghost btn-sm"
                      title="Delete file"
                      aria-label={`Delete ${f.path}`}
                      onClick={(e) => {
                        e.stopPropagation();
                        onDeleteFile(f.path);
                      }}
                    >
                      <IconTrash size={11} />
                    </button>
                  )}
                </span>
              )}
            </div>
          ))}
        </div>
      </div>

      <div
        className="ide-section"
        style={{ flex: 1, display: "flex", flexDirection: "column", minHeight: 0, overflow: "hidden" }}
      >
        <div className="ide-section-head">
          <span>Parameters</span>
          <button className="btn-ghost btn-sm" onClick={onSaveParamsToManifest}>
            Save TOML
          </button>
        </div>
        <div style={{ overflowY: "auto", display: "flex", flexDirection: "column", gap: 5, flex: 1 }}>
          {Object.entries(params).map(([k, v]) => (
            <div
              key={k}
              style={{
                display: "grid",
                gridTemplateColumns: "82px 1fr 20px",
                gap: 4,
                alignItems: "center",
              }}
            >
              <span
                className="mono muted"
                style={{ fontSize: 11, overflow: "hidden", textOverflow: "ellipsis" }}
                title={k}
              >
                {k}
              </span>
              <input
                value={v}
                onChange={(e) => setParams((prev) => ({ ...prev, [k]: e.target.value }))}
                className="mono"
                style={{ padding: "3px 6px", fontSize: 11, minWidth: 0 }}
              />
              <button
                className="btn-ghost btn-sm"
                style={{ padding: 1 }}
                aria-label={`Remove parameter ${k}`}
                onClick={() =>
                  setParams((prev) => {
                    const cp = { ...prev };
                    delete cp[k];
                    return cp;
                  })
                }
              >
                ×
              </button>
            </div>
          ))}
          <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr auto", gap: 4, marginTop: 4 }}>
            <input
              placeholder="key"
              value={newParamKey}
              onChange={(e) => setNewParamKey(e.target.value)}
              style={{ padding: "3px 6px", fontSize: 11, minWidth: 0 }}
            />
            <input
              placeholder="value"
              value={newParamVal}
              onChange={(e) => setNewParamVal(e.target.value)}
              style={{ padding: "3px 6px", fontSize: 11, minWidth: 0 }}
            />
            <button
              className="btn-sm"
              aria-label="Add parameter"
              onClick={() => {
                if (!newParamKey.trim()) return;
                setParams((p) => ({ ...p, [newParamKey.trim()]: newParamVal.trim() }));
                setNewParamKey("");
                setNewParamVal("");
              }}
            >
              +
            </button>
          </div>
        </div>
      </div>
    </aside>
  );
};
