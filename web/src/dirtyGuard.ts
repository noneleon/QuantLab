type DirtyListener = (dirty: boolean) => void;

let ideHasDirtyTabs = false;
const listeners = new Set<DirtyListener>();

export function setIdeHasDirtyTabs(dirty: boolean): void {
  if (ideHasDirtyTabs === dirty) return;
  ideHasDirtyTabs = dirty;
  for (const cb of listeners) {
    cb(dirty);
  }
}

export function getIdeHasDirtyTabs(): boolean {
  return ideHasDirtyTabs;
}

export function subscribeIdeDirtyTabs(cb: DirtyListener): () => void {
  listeners.add(cb);
  return () => {
    listeners.delete(cb);
  };
}
