//! TUI state: the three screens, a form per operation, and form validation.

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::extract::ExtractReport;
use crate::stats::ExtractionStats;

#[derive(Clone, PartialEq, Eq)]
pub enum Screen {
    Config,
    Progress {
        started: Instant,
    },
    /// Carries the outcome, so the Done title cannot disagree with the run.
    Done(Outcome),
}

#[derive(Clone, PartialEq, Eq)]
pub enum Outcome {
    Completed,
    Canceled,
    Failed(String),
}

/// The status line on the config screen.
#[derive(Clone, PartialEq, Eq)]
pub enum Notice {
    Ready,
    Invalid(String),
}

/// What the worker slot holds once the worker thread returns.
#[derive(Debug, Clone)]
pub enum WorkerState {
    Running,
    Done(WorkerOutcome),
}

#[derive(Debug, Clone)]
pub enum WorkerOutcome {
    Failed(String),
    Completed(JobFinished),
}

#[derive(Debug, Clone)]
pub enum JobFinished {
    Extract(ExtractReport),
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    Extract,
    Analytics,
    Infoboxes,
    Load,
}

impl Operation {
    pub fn label(&self) -> &str {
        match self {
            Operation::Extract => "Extract",
            Operation::Analytics => "Analytics",
            Operation::Infoboxes => "Infoboxes",
            Operation::Load => "Load",
        }
    }

    /// Tab order, which is pipeline order.
    pub fn all() -> &'static [Operation] {
        &[
            Operation::Extract,
            Operation::Analytics,
            Operation::Infoboxes,
            Operation::Load,
        ]
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExtractField {
    Input,
    Output,
    Limit,
    Checkpoint,
    DryRun,
    Resume,
    NoCache,
    Clean,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum AnalyticsField {
    Output,
    PageRankIterations,
    Damping,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum InfoboxField {
    Input,
    Output,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LoadField {
    Output,
    DbPath,
    Clean,
}

pub static EXTRACT_FIELDS: &[ExtractField] = &[
    ExtractField::Input,
    ExtractField::Output,
    ExtractField::Limit,
    ExtractField::Checkpoint,
    ExtractField::DryRun,
    ExtractField::Resume,
    ExtractField::NoCache,
    ExtractField::Clean,
];

pub static ANALYTICS_FIELDS: &[AnalyticsField] = &[
    AnalyticsField::Output,
    AnalyticsField::PageRankIterations,
    AnalyticsField::Damping,
];

pub static INFOBOX_FIELDS: &[InfoboxField] = &[InfoboxField::Input, InfoboxField::Output];

pub static LOAD_FIELDS: &[LoadField] = &[LoadField::Output, LoadField::DbPath, LoadField::Clean];

pub struct ExtractConfig {
    pub input: String,
    pub output: String,
    pub limit: String,
    pub checkpoint: String,
    pub dry_run: bool,
    pub resume: bool,
    pub no_cache: bool,
    pub clean: bool,
}

impl Default for ExtractConfig {
    fn default() -> Self {
        Self {
            input: String::new(),
            output: "output".to_string(),
            limit: String::new(),
            checkpoint: crate::config::CHECKPOINT_INTERVAL.to_string(),
            dry_run: false,
            resume: false,
            no_cache: false,
            clean: false,
        }
    }
}

pub struct AnalyticsConfigTui {
    pub output: String,
    pub pagerank_iterations: String,
    pub damping: String,
}

impl Default for AnalyticsConfigTui {
    fn default() -> Self {
        Self {
            output: "output".to_string(),
            pagerank_iterations: crate::config::PAGERANK_ITERATIONS.to_string(),
            damping: crate::config::PAGERANK_DAMPING.to_string(),
        }
    }
}

pub struct InfoboxConfigTui {
    pub input: String,
    pub output: String,
}

impl Default for InfoboxConfigTui {
    fn default() -> Self {
        Self {
            input: String::new(),
            output: "output".to_string(),
        }
    }
}

pub struct LoadConfigTui {
    pub output: String,
    pub db_path: String,
    pub clean: bool,
}

impl Default for LoadConfigTui {
    fn default() -> Self {
        Self {
            output: "output".to_string(),
            db_path: crate::load::DEFAULT_DB_FILE.to_string(),
            clean: false,
        }
    }
}

pub struct App {
    pub screen: Screen,
    pub operation: Operation,
    pub field_index: usize,
    pub extract_config: ExtractConfig,
    pub load_config: LoadConfigTui,
    pub analytics_config: AnalyticsConfigTui,
    pub infobox_config: InfoboxConfigTui,
    pub notice: Notice,

    // Progress state
    pub stats: Arc<ExtractionStats>,
    pub cancel: Arc<AtomicBool>,
    pub worker: Arc<Mutex<WorkerState>>,
    pub logs: Arc<Mutex<VecDeque<String>>>,
    /// How many lines above the newest the log view ends; 0 follows new lines.
    pub log_offset_from_bottom: usize,
    pub phase: String,

    // Done state
    pub done_message: String,
    pub indexing_secs: f64,
    pub extraction_secs: f64,
}

impl App {
    pub fn new(logs: Arc<Mutex<VecDeque<String>>>) -> Self {
        Self {
            screen: Screen::Config,
            operation: Operation::Extract,
            field_index: 0,
            extract_config: ExtractConfig::default(),
            load_config: LoadConfigTui::default(),
            analytics_config: AnalyticsConfigTui::default(),
            infobox_config: InfoboxConfigTui::default(),
            notice: Notice::Ready,

            stats: Arc::new(ExtractionStats::new()),
            cancel: Arc::new(AtomicBool::new(false)),
            worker: Arc::new(Mutex::new(WorkerState::Running)),
            logs,
            log_offset_from_bottom: 0,
            phase: String::new(),

            done_message: String::new(),
            indexing_secs: 0.0,
            extraction_secs: 0.0,
        }
    }

    pub fn field_count(&self) -> usize {
        match self.operation {
            Operation::Extract => EXTRACT_FIELDS.len(),
            Operation::Load => LOAD_FIELDS.len(),
            Operation::Analytics => ANALYTICS_FIELDS.len(),
            Operation::Infoboxes => INFOBOX_FIELDS.len(),
        }
    }

    pub fn current_field_is_checkbox(&self) -> bool {
        match self.operation {
            Operation::Extract => matches!(
                EXTRACT_FIELDS[self.field_index],
                ExtractField::DryRun
                    | ExtractField::Resume
                    | ExtractField::NoCache
                    | ExtractField::Clean
            ),
            Operation::Load => LOAD_FIELDS[self.field_index] == LoadField::Clean,
            Operation::Analytics => false,
            Operation::Infoboxes => false,
        }
    }

    pub fn toggle_checkbox(&mut self) {
        match self.operation {
            Operation::Extract => match EXTRACT_FIELDS[self.field_index] {
                ExtractField::DryRun => self.extract_config.dry_run = !self.extract_config.dry_run,
                ExtractField::Resume => self.extract_config.resume = !self.extract_config.resume,
                ExtractField::NoCache => {
                    self.extract_config.no_cache = !self.extract_config.no_cache
                }
                ExtractField::Clean => self.extract_config.clean = !self.extract_config.clean,
                ExtractField::Input
                | ExtractField::Output
                | ExtractField::Limit
                | ExtractField::Checkpoint => {}
            },
            Operation::Load => {
                if LOAD_FIELDS[self.field_index] == LoadField::Clean {
                    self.load_config.clean = !self.load_config.clean;
                }
            }
            Operation::Analytics => {}
            Operation::Infoboxes => {}
        }
    }

    /// `None` for a checkbox.
    pub fn current_text_field(&mut self) -> Option<&mut String> {
        match self.operation {
            Operation::Extract => match EXTRACT_FIELDS[self.field_index] {
                ExtractField::Input => Some(&mut self.extract_config.input),
                ExtractField::Output => Some(&mut self.extract_config.output),
                ExtractField::Limit => Some(&mut self.extract_config.limit),
                ExtractField::Checkpoint => Some(&mut self.extract_config.checkpoint),
                ExtractField::DryRun
                | ExtractField::Resume
                | ExtractField::NoCache
                | ExtractField::Clean => None,
            },
            Operation::Load => match LOAD_FIELDS[self.field_index] {
                LoadField::Output => Some(&mut self.load_config.output),
                LoadField::DbPath => Some(&mut self.load_config.db_path),
                LoadField::Clean => None,
            },
            Operation::Analytics => match ANALYTICS_FIELDS[self.field_index] {
                AnalyticsField::Output => Some(&mut self.analytics_config.output),
                AnalyticsField::PageRankIterations => {
                    Some(&mut self.analytics_config.pagerank_iterations)
                }
                AnalyticsField::Damping => Some(&mut self.analytics_config.damping),
            },
            Operation::Infoboxes => match INFOBOX_FIELDS[self.field_index] {
                InfoboxField::Input => Some(&mut self.infobox_config.input),
                InfoboxField::Output => Some(&mut self.infobox_config.output),
            },
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        match self.operation {
            Operation::Extract => {
                if self.extract_config.input.is_empty() {
                    return Err("Input file is required".to_string());
                }
                if self.extract_config.output.is_empty() {
                    return Err("Output directory is required".to_string());
                }
                if self.extract_config.dry_run && self.extract_config.resume {
                    return Err("Dry run cannot be combined with Resume".to_string());
                }
                if !self.extract_config.limit.is_empty()
                    && self.extract_config.limit.parse::<u64>().is_err()
                {
                    return Err("Limit must be a number".to_string());
                }
                if !matches!(self.extract_config.checkpoint.parse::<u32>(), Ok(n) if n >= 1) {
                    return Err("Checkpoint interval must be a number of at least 1".to_string());
                }
                Ok(())
            }
            Operation::Analytics => {
                if self.analytics_config.output.is_empty() {
                    return Err("Output directory is required".to_string());
                }
                if self
                    .analytics_config
                    .pagerank_iterations
                    .parse::<u32>()
                    .is_err()
                {
                    return Err("PageRank iterations must be a number".to_string());
                }
                crate::analytics::parse_damping(&self.analytics_config.damping)?;
                Ok(())
            }
            Operation::Infoboxes => {
                if self.infobox_config.input.is_empty() {
                    return Err(
                        "Input dump is required; index.cache is checked against it".to_string()
                    );
                }
                if self.infobox_config.output.is_empty() {
                    return Err("Output directory is required".to_string());
                }
                Ok(())
            }
            Operation::Load => {
                if self.load_config.output.is_empty() {
                    return Err("Output directory is required".to_string());
                }
                if self.load_config.db_path.is_empty() {
                    return Err("DB path is required".to_string());
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract_app(checkpoint: &str) -> App {
        let mut app = App::new(Arc::new(Mutex::new(VecDeque::new())));
        app.extract_config.input = "dump.xml.bz2".to_string();
        app.extract_config.checkpoint = checkpoint.to_string();
        app
    }

    #[test]
    fn extract_rejects_a_checkpoint_interval_of_zero() {
        assert!(extract_app("0").validate().is_err());
        assert!(extract_app("1").validate().is_ok());
    }

    #[test]
    fn extract_rejects_dry_run_with_resume() {
        let mut app = extract_app("1");
        app.extract_config.dry_run = true;
        app.extract_config.resume = true;
        assert!(app.validate().is_err());
    }

    #[test]
    fn infoboxes_needs_an_input_dump() {
        let mut app = App::new(Arc::new(Mutex::new(VecDeque::new())));
        app.operation = Operation::Infoboxes;
        assert!(app.validate().is_err());
        app.infobox_config.input = "dump.xml.bz2".to_string();
        assert!(app.validate().is_ok());
    }

    #[test]
    fn analytics_rejects_damping_outside_zero_and_one() {
        let mut app = App::new(Arc::new(Mutex::new(VecDeque::new())));
        app.operation = Operation::Analytics;
        app.analytics_config.output = "output".to_string();
        app.analytics_config.damping = "0.85".to_string();
        assert!(app.validate().is_ok());
        for bad in ["0", "1", "-0.1", "1.5", "x", "NaN"] {
            app.analytics_config.damping = bad.to_string();
            assert!(app.validate().is_err(), "{bad} should be rejected");
        }
    }
}
