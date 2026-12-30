use anyhow::{anyhow, Result};
use parking_lot::RwLock;
use quantlab_data::DataCatalog;
use quantlab_engine::{
    run_optimization_with_control, EngineStreamEvent, OptimizationMethod, OptimizationRequest,
    OptimizationResult, MAX_ASYNC_OPTIMIZATION_TRIALS,
};
use quantlab_runtime::StrategyProjectStore;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, Semaphore};
use uuid::Uuid;

use crate::db::PlatformDb;

const MAX_CONCURRENT_JOBS: usize = 2;
const MAX_STORED_JOBS: usize = 50;
const WS_PROGRESS_MIN_INTERVAL: Duration = Duration::from_millis(100); // <= 10 Hz

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimizationJobStatus {
    Running,
    Completed,
    Cancelled,
    Failed,
}

impl OptimizationJobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OptimizationJobSnapshot {
    pub job_id: String,
    pub project_id: String,
    pub dataset: String,
    pub method: OptimizationMethod,
    pub objective: String,
    pub status: OptimizationJobStatus,
    pub completed: usize,
    pub total: usize,
    pub pct: f64,
    pub best_objective: Option<f64>,
    pub elapsed_ms: f64,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    pub result_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<OptimizationResult>,
}

struct JobEntry {
    snapshot: OptimizationJobSnapshot,
    cancel_flag: Arc<AtomicBool>,
}

#[derive(Clone)]
pub struct OptimizationJobManager {
    jobs: Arc<RwLock<HashMap<String, JobEntry>>>,
    order: Arc<RwLock<Vec<String>>>,
    semaphore: Arc<Semaphore>,
}

impl Default for OptimizationJobManager {
    fn default() -> Self {
        Self::new()
    }
}

impl OptimizationJobManager {
    pub fn new() -> Self {
        Self {
            jobs: Arc::new(RwLock::new(HashMap::new())),
            order: Arc::new(RwLock::new(Vec::new())),
            semaphore: Arc::new(Semaphore::new(MAX_CONCURRENT_JOBS)),
        }
    }

    pub fn submit(
        &self,
        mut req: OptimizationRequest,
        projects: &StrategyProjectStore,
        catalog: Arc<DataCatalog>,
        db: Arc<PlatformDb>,
        runtime_dir: PathBuf,
        stream_tx: broadcast::Sender<EngineStreamEvent>,
    ) -> Result<OptimizationJobSnapshot> {
        if req.param_ranges.is_empty() {
            return Err(anyhow!("Provide at least one parameter range to optimize"));
        }
        if req.max_trials > MAX_ASYNC_OPTIMIZATION_TRIALS {
            req.max_trials = MAX_ASYNC_OPTIMIZATION_TRIALS;
        }
        // Validate and snapshot project metadata eagerly before enqueueing.
        let project = projects.get_project(&req.project_id)?;
        let project_dir = projects.project_dir(&req.project_id)?;

        let job_id = Uuid::new_v4().to_string();
        let initial_snap = OptimizationJobSnapshot {
            job_id: job_id.clone(),
            project_id: req.project_id.clone(),
            dataset: req.dataset.clone(),
            method: req.method,
            objective: req.objective.clone(),
            status: OptimizationJobStatus::Running,
            completed: 0,
            total: req.max_trials.max(1),
            pct: 0.0,
            best_objective: None,
            elapsed_ms: 0.0,
            created_at: chrono::Utc::now().to_rfc3339(),
            finished_at: None,
            error: None,
            result_id: None,
            result: None,
        };
        let cancel_flag = Arc::new(AtomicBool::new(false));
        {
            let mut jobs = self.jobs.write();
            let mut order = self.order.write();
            jobs.insert(
                job_id.clone(),
                JobEntry {
                    snapshot: initial_snap.clone(),
                    cancel_flag: cancel_flag.clone(),
                },
            );
            order.push(job_id.clone());
            // Prune oldest completed/cancelled/failed jobs past cap.
            while order.len() > MAX_STORED_JOBS {
                if let Some(pos) = order.iter().position(|id| {
                    jobs.get(id)
                        .is_some_and(|e| e.snapshot.status != OptimizationJobStatus::Running)
                }) {
                    let old = order.remove(pos);
                    jobs.remove(&old);
                } else {
                    break;
                }
            }
        }

        let _ = stream_tx.send(EngineStreamEvent::OptimizationProgress {
            job_id: job_id.clone(),
            completed: 0,
            total: initial_snap.total,
            pct: 0.0,
            best_objective: None,
            elapsed_ms: 0.0,
            status: "running".into(),
        });

        let mgr_jobs = self.jobs.clone();
        let sem = self.semaphore.clone();
        let jid = job_id.clone();

        tokio::spawn(async move {
            let permit = sem.acquire_owned().await.ok();
            if cancel_flag.load(Ordering::Relaxed) {
                drop(permit);
                return;
            }
            let jobs_bg = mgr_jobs.clone();
            let tx_bg = stream_tx.clone();
            let cancel_bg = cancel_flag.clone();
            let jid_bg = jid.clone();
            let db_bg = db.clone();

            let outcome = tokio::task::spawn_blocking(move || -> Result<OptimizationResult> {
                if req.risk.is_none() {
                    req.risk = Some(db_bg.get_default_risk());
                }
                let dataset_info = catalog.get(&req.dataset)?;
                let use_streaming = dataset_info.row_count > req.execution.streaming_threshold_rows
                    && req.walk_forward_mode == quantlab_engine::WalkForwardMode::Single;

                let last_emit = parking_lot::Mutex::new(
                    Instant::now()
                        .checked_sub(WS_PROGRESS_MIN_INTERVAL)
                        .unwrap_or_else(Instant::now),
                );
                let cb = |prog: quantlab_engine::OptimizationProgress| {
                    let total = prog.total.max(1);
                    let pct = ((prog.completed as f64 / total as f64) * 100.0).clamp(0.0, 100.0);
                    {
                        let mut guard = jobs_bg.write();
                        if let Some(entry) = guard.get_mut(&jid_bg) {
                            entry.snapshot.completed = prog.completed;
                            entry.snapshot.total = total;
                            entry.snapshot.pct = pct;
                            entry.snapshot.best_objective = prog.best_objective;
                            entry.snapshot.elapsed_ms = prog.elapsed_ms;
                        }
                    }
                    let should_emit = {
                        let mut t = last_emit.lock();
                        if t.elapsed() >= WS_PROGRESS_MIN_INTERVAL || prog.completed >= total {
                            *t = Instant::now();
                            true
                        } else {
                            false
                        }
                    };
                    if should_emit && !cancel_bg.load(Ordering::Relaxed) {
                        let _ = tx_bg.send(EngineStreamEvent::OptimizationProgress {
                            job_id: jid_bg.clone(),
                            completed: prog.completed,
                            total,
                            pct,
                            best_objective: prog.best_objective,
                            elapsed_ms: prog.elapsed_ms,
                            status: "running".into(),
                        });
                    }
                };

                let res = if use_streaming {
                    quantlab_engine::run_optimization_streaming(
                        &project,
                        &project_dir,
                        &runtime_dir,
                        &catalog,
                        &dataset_info,
                        &req,
                        MAX_ASYNC_OPTIMIZATION_TRIALS,
                        Some(cancel_bg.as_ref()),
                        Some(&cb),
                    )?
                } else {
                    let (ds_full, events) = catalog.load_events(&req.dataset)?;
                    run_optimization_with_control(
                        &project,
                        &project_dir,
                        &runtime_dir,
                        &ds_full,
                        &events,
                        &req,
                        MAX_ASYNC_OPTIMIZATION_TRIALS,
                        Some(cancel_bg.as_ref()),
                        Some(&cb),
                    )?
                };
                if cancel_bg.load(Ordering::Relaxed) {
                    return Err(anyhow!("Optimization cancelled"));
                }
                db_bg.save_optimization(&res)?;
                Ok(res)
            })
            .await;

            drop(permit);

            let finished_at = chrono::Utc::now().to_rfc3339();
            let terminal_event = {
                let mut guard = mgr_jobs.write();
                let Some(entry) = guard.get_mut(&jid) else {
                    return;
                };
                if entry.snapshot.status == OptimizationJobStatus::Cancelled
                    || cancel_flag.load(Ordering::Relaxed)
                {
                    entry.snapshot.status = OptimizationJobStatus::Cancelled;
                    if entry.snapshot.finished_at.is_none() {
                        entry.snapshot.finished_at = Some(finished_at);
                    }
                    Some(EngineStreamEvent::OptimizationProgress {
                        job_id: jid.clone(),
                        completed: entry.snapshot.completed,
                        total: entry.snapshot.total,
                        pct: entry.snapshot.pct,
                        best_objective: entry.snapshot.best_objective,
                        elapsed_ms: entry.snapshot.elapsed_ms,
                        status: "cancelled".into(),
                    })
                } else {
                    match outcome {
                        Ok(Ok(res)) => {
                            entry.snapshot.status = OptimizationJobStatus::Completed;
                            entry.snapshot.completed =
                                res.trial_count.max(entry.snapshot.completed);
                            entry.snapshot.total =
                                entry.snapshot.total.max(entry.snapshot.completed);
                            entry.snapshot.pct = 100.0;
                            entry.snapshot.best_objective =
                                res.best_trial.as_ref().map(|t| t.objective_value);
                            entry.snapshot.elapsed_ms = res.elapsed_ms;
                            entry.snapshot.finished_at = Some(finished_at);
                            entry.snapshot.result_id = Some(res.id.clone());
                            entry.snapshot.result = Some(res);
                            Some(EngineStreamEvent::OptimizationProgress {
                                job_id: jid.clone(),
                                completed: entry.snapshot.completed,
                                total: entry.snapshot.total,
                                pct: 100.0,
                                best_objective: entry.snapshot.best_objective,
                                elapsed_ms: entry.snapshot.elapsed_ms,
                                status: "completed".into(),
                            })
                        }
                        Ok(Err(e)) => {
                            let is_cancel = e.to_string().to_lowercase().contains("cancelled");
                            entry.snapshot.status = if is_cancel {
                                OptimizationJobStatus::Cancelled
                            } else {
                                OptimizationJobStatus::Failed
                            };
                            entry.snapshot.error =
                                if is_cancel { None } else { Some(e.to_string()) };
                            entry.snapshot.finished_at = Some(finished_at);
                            Some(EngineStreamEvent::OptimizationProgress {
                                job_id: jid.clone(),
                                completed: entry.snapshot.completed,
                                total: entry.snapshot.total,
                                pct: entry.snapshot.pct,
                                best_objective: entry.snapshot.best_objective,
                                elapsed_ms: entry.snapshot.elapsed_ms,
                                status: entry.snapshot.status.as_str().into(),
                            })
                        }
                        Err(join_err) => {
                            entry.snapshot.status = OptimizationJobStatus::Failed;
                            entry.snapshot.error = Some(format!("worker join error: {join_err}"));
                            entry.snapshot.finished_at = Some(finished_at);
                            Some(EngineStreamEvent::OptimizationProgress {
                                job_id: jid.clone(),
                                completed: entry.snapshot.completed,
                                total: entry.snapshot.total,
                                pct: entry.snapshot.pct,
                                best_objective: entry.snapshot.best_objective,
                                elapsed_ms: entry.snapshot.elapsed_ms,
                                status: "failed".into(),
                            })
                        }
                    }
                }
            };
            if let Some(ev) = terminal_event {
                let _ = stream_tx.send(ev);
            }
        });

        Ok(initial_snap)
    }

    pub fn list(&self) -> Vec<OptimizationJobSnapshot> {
        let jobs = self.jobs.read();
        let order = self.order.read();
        order
            .iter()
            .rev()
            .filter_map(|id| {
                jobs.get(id).map(|e| {
                    let mut snap = e.snapshot.clone();
                    snap.result = None;
                    snap
                })
            })
            .collect()
    }

    pub fn get(&self, job_id: &str) -> Result<OptimizationJobSnapshot> {
        self.jobs
            .read()
            .get(job_id)
            .map(|e| e.snapshot.clone())
            .ok_or_else(|| anyhow!("Optimization job '{job_id}' not found"))
    }

    pub fn cancel(&self, job_id: &str) -> Result<OptimizationJobSnapshot> {
        let mut jobs = self.jobs.write();
        let entry = jobs
            .get_mut(job_id)
            .ok_or_else(|| anyhow!("Optimization job '{job_id}' not found"))?;
        entry.cancel_flag.store(true, Ordering::SeqCst);
        if entry.snapshot.status == OptimizationJobStatus::Running {
            entry.snapshot.status = OptimizationJobStatus::Cancelled;
            entry.snapshot.finished_at = Some(chrono::Utc::now().to_rfc3339());
        }
        let mut snap = entry.snapshot.clone();
        snap.result = None;
        Ok(snap)
    }
}
