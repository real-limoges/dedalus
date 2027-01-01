//! One worker thread per TUI operation.

use crate::extract::{ExtractJob, IndexChoice, JobMode, run_extract_job};
use crate::stats::ExtractionStats;
use anyhow::{Context, Result};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use super::app::{App, ExtractConfig, JobFinished, Operation, WorkerOutcome, WorkerState};

/// Records an outcome even after a panic, so the UI never waits on a dead worker.
/// (Release builds abort on panic, so this matters in debug builds.)
fn spawn_worker(
    worker: Arc<Mutex<WorkerState>>,
    work: impl FnOnce() -> Result<JobFinished> + Send + 'static,
) {
    std::thread::spawn(move || {
        let outcome = match catch_unwind(AssertUnwindSafe(work)) {
            Ok(Ok(finished)) => WorkerOutcome::Completed(finished),
            Ok(Err(e)) => WorkerOutcome::Failed(format!("{e:#}")),
            Err(_) => WorkerOutcome::Failed(
                "The worker thread panicked; see the log for details".to_string(),
            ),
        };
        let mut state = worker.lock().unwrap_or_else(|e| e.into_inner());
        *state = WorkerState::Done(outcome);
    });
}

fn extract_job(config: &ExtractConfig) -> Result<ExtractJob> {
    let limit = if config.limit.is_empty() {
        None
    } else {
        Some(config.limit.parse().context("Invalid limit")?)
    };
    let mode = match (config.dry_run, config.resume) {
        (true, false) => JobMode::DryRun,
        (false, true) => JobMode::Resume,
        (false, false) => JobMode::Fresh,
        (true, true) => anyhow::bail!("Dry run cannot be combined with Resume"),
    };
    Ok(ExtractJob {
        input: config.input.clone(),
        output: config.output.clone(),
        limit,
        mode,
        no_cache: config.no_cache,
        clean: config.clean,
        checkpoint_interval: config.checkpoint.parse().context("Invalid checkpoint")?,
        multistream_index: IndexChoice::Detect,
    })
}

pub fn start_operation(app: &mut App) {
    app.cancel.store(false, Ordering::Release);
    if let Ok(mut state) = app.worker.lock() {
        *state = WorkerState::Running;
    }
    app.stats = Arc::new(ExtractionStats::new());
    app.log_offset_from_bottom = 0;
    app.done_message.clear();
    app.indexing_secs = 0.0;
    app.extraction_secs = 0.0;
    app.phase = app.operation.label().to_string();

    let worker = Arc::clone(&app.worker);

    match app.operation {
        Operation::Extract => {
            let job = extract_job(&app.extract_config);
            let stats = Arc::clone(&app.stats);
            let cancel = Arc::clone(&app.cancel);
            spawn_worker(worker, move || {
                let report = run_extract_job(&job?, stats, cancel, true)?;
                Ok(JobFinished::Extract(report))
            });
        }
        Operation::Analytics => {
            let config = crate::analytics::AnalyticsConfig {
                output_dir: app.analytics_config.output.clone(),
                pagerank_iterations: app
                    .analytics_config
                    .pagerank_iterations
                    .parse()
                    .unwrap_or(crate::config::PAGERANK_ITERATIONS),
                pagerank_damping: app
                    .analytics_config
                    .damping
                    .parse()
                    .unwrap_or(crate::config::PAGERANK_DAMPING),
                ..Default::default()
            };
            spawn_worker(worker, move || {
                crate::analytics::run_analytics(&config).map(|_stats| JobFinished::Other)
            });
        }
        Operation::Infoboxes => {
            let config = crate::infobox_tables::InfoboxConfig {
                input: app.infobox_config.input.clone(),
                output_dir: app.infobox_config.output.clone(),
            };
            spawn_worker(worker, move || {
                crate::infobox_tables::run_infoboxes(&config).map(|_stats| JobFinished::Other)
            });
        }
        Operation::Load => {
            let config = crate::load::LoadConfig {
                output_dir: app.load_config.output.clone(),
                db_path: app.load_config.db_path.clone(),
                replace: app.load_config.clean,
            };
            spawn_worker(worker, move || {
                crate::load::run_load(&config).map(|_stats| JobFinished::Other)
            });
        }
    }
}
