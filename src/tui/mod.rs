//! Interactive terminal UI: a form per operation, then live stats and the log while it runs.

pub mod app;
pub mod event;
pub mod logging;
pub mod runner;
pub mod ui;

use anyhow::Result;
use crossterm::event::{KeyCode, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{self, EnterAlternateScreen, LeaveAlternateScreen};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use std::collections::VecDeque;
use std::io;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::extract::ExtractionEnd;
use app::{App, Operation, Outcome, Screen};
use event::{AppEvent, EventHandler};
use logging::TuiLogLayer;

pub fn run_tui() -> Result<()> {
    let logs: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(VecDeque::new()));
    let log_layer = TuiLogLayer::new(Arc::clone(&logs));

    tracing_subscriber::registry()
        .with(EnvFilter::new("info"))
        .with(log_layer)
        .init();

    // A panic aborts in release builds; restore first so the shell is not left in raw mode.
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal();
        previous_hook(info);
    }));

    terminal::enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut app = App::new(logs);
    let events = EventHandler::new(Duration::from_millis(250));

    let result = run_app(&mut terminal, &mut app, &events);

    restore_terminal();
    terminal.show_cursor()?;

    result
}

/// Safe to call more than once.
fn restore_terminal() {
    let _ = terminal::disable_raw_mode();
    let _ = execute!(io::stdout(), LeaveAlternateScreen);
}

fn run_app(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
    events: &EventHandler,
) -> Result<()> {
    loop {
        terminal.draw(|f| ui::draw(f, app))?;

        match events.next()? {
            AppEvent::Key(key) => {
                if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
                    return Ok(());
                }

                let quit = match app.screen {
                    Screen::Config => handle_config_key(app, key.code),
                    Screen::Progress => {
                        handle_progress_key(app, key.code);
                        false
                    }
                    Screen::Done(_) => handle_done_key(app, key.code),
                };
                if quit {
                    return Ok(());
                }
            }
            AppEvent::Tick => {
                if app.screen == Screen::Progress {
                    handle_tick(app);
                }
            }
        }
    }
}

/// Returns `true` to quit. `q` quits only outside a text field, so a path like `/data/qwiki` can be typed.
fn handle_config_key(app: &mut App, code: KeyCode) -> bool {
    match code {
        KeyCode::Esc => return true,
        KeyCode::Char('q') if app.current_text_field().is_none() => return true,
        KeyCode::Tab => {
            let ops = Operation::all();
            let current = ops.iter().position(|&op| op == app.operation).unwrap_or(0);
            app.operation = ops[(current + 1) % ops.len()];
            app.field_index = 0;
            app.error_message = None;
        }
        KeyCode::BackTab => {
            let ops = Operation::all();
            let current = ops.iter().position(|&op| op == app.operation).unwrap_or(0);
            app.operation = ops[(current + ops.len() - 1) % ops.len()];
            app.field_index = 0;
            app.error_message = None;
        }
        KeyCode::Up => {
            if app.field_index > 0 {
                app.field_index -= 1;
            }
        }
        KeyCode::Down => {
            let max = app.field_count().saturating_sub(1);
            if app.field_index < max {
                app.field_index += 1;
            }
        }
        KeyCode::Enter => {
            if app.current_field_is_checkbox() {
                app.toggle_checkbox();
            } else {
                match app.validate() {
                    Ok(()) => {
                        app.error_message = None;
                        app.screen = Screen::Progress;
                        runner::start_operation(app);
                    }
                    Err(e) => {
                        app.error_message = Some(e);
                    }
                }
            }
        }
        KeyCode::Char(' ') => {
            if app.current_field_is_checkbox() {
                app.toggle_checkbox();
            } else if let Some(field) = app.current_text_field() {
                field.push(' ');
            }
        }
        KeyCode::Backspace => {
            if let Some(field) = app.current_text_field() {
                field.pop();
            }
        }
        KeyCode::Char(c) => {
            if let Some(field) = app.current_text_field() {
                field.push(c);
            }
        }
        _ => {}
    }
    false
}

fn handle_progress_key(app: &mut App, code: KeyCode) {
    match code {
        // Only extraction can stop part way; the other operations run to the end.
        KeyCode::Char('c') | KeyCode::Esc if app.operation == Operation::Extract => {
            app.cancel.store(true, Ordering::Release);
            app.phase = "Canceling after the current chunk...".to_string();
        }
        KeyCode::Up => {
            let total = app.logs.lock().map(|l| l.len()).unwrap_or(0);
            app.log_offset_from_bottom = (app.log_offset_from_bottom + 1).min(total);
        }
        KeyCode::Down => {
            app.log_offset_from_bottom = app.log_offset_from_bottom.saturating_sub(1);
        }
        KeyCode::End => app.log_offset_from_bottom = 0,
        _ => {}
    }
}

fn handle_done_key(app: &mut App, code: KeyCode) -> bool {
    match code {
        KeyCode::Char('q') | KeyCode::Esc => true,
        KeyCode::Char('r') => {
            app.screen = Screen::Config;
            app.error_message = None;
            app.status_message = "Ready".to_string();
            false
        }
        _ => false,
    }
}

fn handle_tick(app: &mut App) {
    if !app.worker_done.load(Ordering::Acquire) {
        return;
    }
    let report = runner::take_extract_report(app);
    let failed = app.worker_error.lock().map(|e| e.is_some()).unwrap_or(true);
    let outcome = match (failed, report.map(|r| r.end)) {
        (true, _) => Outcome::Failed,
        (false, Some(ExtractionEnd::Cancelled)) => Outcome::Canceled,
        (false, _) => Outcome::Completed,
    };
    app.done_message = done_message(app.operation, outcome);
    app.screen = Screen::Done(outcome);
}

/// A failed run has none; its error is drawn from `worker_error`.
fn done_message(operation: Operation, outcome: Outcome) -> String {
    match (outcome, operation) {
        (Outcome::Failed, _) => String::new(),
        (Outcome::Canceled, _) => {
            "Extraction canceled; check Resume to continue from the last checkpoint".to_string()
        }
        (Outcome::Completed, Operation::Extract) => "Extraction completed successfully".to_string(),
        (Outcome::Completed, Operation::Analytics) => format!(
            "Analytics completed successfully; results in {}",
            crate::analytics::ANALYTICS_FILE
        ),
        (Outcome::Completed, Operation::Infoboxes) => format!(
            "Infoboxes flattened into {} and {}",
            crate::infobox_tables::INFOBOX_FIELDS_FILE,
            crate::infobox_tables::INFOBOX_TARGETS_FILE
        ),
        (Outcome::Completed, Operation::Load) => "DuckDB load completed successfully".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_run_has_no_summary_line() {
        for &operation in Operation::all() {
            assert!(done_message(operation, Outcome::Failed).is_empty());
        }
    }

    #[test]
    fn a_canceled_extraction_says_how_to_resume() {
        assert!(done_message(Operation::Extract, Outcome::Canceled).contains("Resume"));
    }
}
