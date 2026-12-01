use std::error::Error;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::thread::JoinHandle;

use chrono::{Datelike, NaiveDate};

use crate::export::export;
use crate::prepare::prepare;
use crate::{derive_month_from_intermediate, intermediate_file, month_in_range};

/// The path fields of the form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    SalesReport,
    TransactionReport,
    Intermediate,
    OutputDir,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Prepare,
    Export,
}

/// A validated unit of work, ready to be run in the background.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Job {
    Prepare {
        sales_report: PathBuf,
        transaction_report: PathBuf,
        output_path: PathBuf,
        month: String,
    },
    Export {
        intermediate: PathBuf,
        output_dir: PathBuf,
        month: String,
        ts: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogEntry {
    Info(String),
    Success(String),
    Error(String),
}

enum Event {
    Message(String),
    Finished(Result<Option<PathBuf>, String>),
}

struct Worker {
    events: Receiver<Event>,
    handle: Option<JoinHandle<()>>,
}

/// The state of the form, independent of any window.
#[derive(Default)]
pub struct Model {
    pub month: String,
    pub sales_report: String,
    pub transaction_report: String,
    pub intermediate: String,
    pub output_dir: String,
    pub log: Vec<LogEntry>,
    worker: Option<Worker>,
}

/// Returns the month before the one of `today` (`<yyyymm>`), the one usually being closed.
pub fn previous_month(today: NaiveDate) -> String {
    let (year, month) = match today.month() {
        1 => (today.year() - 1, 12),
        month => (today.year(), month - 1),
    };
    format!("{year:04}{month:02}")
}

type Outcome = Result<Option<PathBuf>, Box<dyn Error>>;

impl Job {
    /// Runs the job, returning the path of the intermediate file if it has written one.
    fn run(&self, log: &mut dyn FnMut(String)) -> Outcome {
        match self {
            Job::Prepare {
                sales_report,
                transaction_report,
                output_path,
                month,
            } => {
                prepare(sales_report, transaction_report, output_path, month, log)?;
                Ok(output_path.exists().then(|| output_path.clone()))
            }
            Job::Export {
                intermediate,
                output_dir,
                month,
                ts,
            } => {
                export(intermediate, output_dir, month, ts, log)?;
                Ok(None)
            }
        }
    }
}

impl Model {
    pub fn for_month(month: String) -> Self {
        Self {
            month,
            ..Self::default()
        }
    }

    /// Takes over a path selected by the user. The first one also presets the output directory.
    pub fn set_path(&mut self, field: Field, path: &Path) {
        *self.path_mut(field) = path.display().to_string();
        if self.output_dir.trim().is_empty()
            && let Some(parent) = path.parent()
        {
            self.output_dir = parent.display().to_string();
        }
    }

    pub fn path_mut(&mut self, field: Field) -> &mut String {
        match field {
            Field::SalesReport => &mut self.sales_report,
            Field::TransactionReport => &mut self.transaction_report,
            Field::Intermediate => &mut self.intermediate,
            Field::OutputDir => &mut self.output_dir,
        }
    }

    pub fn is_running(&self) -> bool {
        self.worker.is_some()
    }

    /// Validates the input relevant for `command`, returning the job or a German error message.
    pub fn job(&self, command: Command, ts: &str) -> Result<Job, String> {
        let file =
            |value: &str, article: &str, name: &str| existing(value, article, name, Path::is_file);
        let output_dir = || existing(&self.output_dir, "den", "Zielordner", Path::is_dir);
        match command {
            Command::Prepare => {
                let month = month_in_range(self.month.trim())
                    .map_err(|e| format!("Monat ungültig (erwartet: JJJJMM): {e}"))?;
                Ok(Job::Prepare {
                    sales_report: file(&self.sales_report, "den", "Verkaufsbericht")?,
                    transaction_report: file(
                        &self.transaction_report,
                        "den",
                        "Transaktionsbericht",
                    )?,
                    output_path: output_dir()?.join(intermediate_file(&month, ts)),
                    month,
                })
            }
            Command::Export => {
                let intermediate = file(&self.intermediate, "die", "Zwischendatei")?;
                let month = derive_month_from_intermediate(intermediate.to_str())
                    .map_err(|e| format!("Name der Zwischendatei ungültig: {e}"))?;
                Ok(Job::Export {
                    intermediate,
                    output_dir: output_dir()?,
                    month,
                    ts: ts.into(),
                })
            }
        }
    }

    /// Starts `command` in the background unless a job is running already.
    /// `wake` is called whenever there is something new to `poll`.
    pub fn start(&mut self, command: Command, ts: &str, wake: impl Fn() + Send + 'static) {
        if self.is_running() {
            return;
        }
        self.log.clear();
        match self.job(command, ts) {
            Ok(job) => self.spawn(move |log| job.run(log), wake),
            Err(message) => self.log.push(LogEntry::Error(message)),
        }
    }

    fn spawn(
        &mut self,
        work: impl FnOnce(&mut dyn FnMut(String)) -> Outcome + Send + 'static,
        wake: impl Fn() + Send + 'static,
    ) {
        let (sender, events) = channel();
        let handle = std::thread::spawn(move || run_guarded(work, &sender, &wake));
        self.worker = Some(Worker {
            events,
            handle: Some(handle),
        });
    }

    /// Takes over what the running job has reported since the last call.
    pub fn poll(&mut self) {
        while let Some(worker) = &self.worker {
            match worker.events.try_recv() {
                Ok(Event::Message(message)) => self.log.push(LogEntry::Info(message)),
                Ok(Event::Finished(result)) => self.finish(result),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    self.finish(Err("Die Verarbeitung wurde unerwartet beendet.".into()));
                }
            }
        }
    }

    fn finish(&mut self, result: Result<Option<PathBuf>, String>) {
        self.worker = None;
        self.log.push(match result {
            Ok(intermediate) => {
                if let Some(path) = intermediate {
                    self.intermediate = path.display().to_string();
                }
                LogEntry::Success("Fertig.".into())
            }
            Err(message) => LogEntry::Error(message),
        });
    }
}

impl Drop for Worker {
    /// Waits for the running job, as ending the process would leave truncated files behind.
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn run_guarded(
    work: impl FnOnce(&mut dyn FnMut(String)) -> Outcome,
    sender: &Sender<Event>,
    wake: &impl Fn(),
) {
    let send = |event| {
        // The receiver is gone once the window is closed, the job completes nevertheless.
        let _ = sender.send(event);
        wake();
    };
    let result = catch_unwind(AssertUnwindSafe(|| {
        work(&mut |message| send(Event::Message(message))).map_err(|e| e.to_string())
    }))
    .unwrap_or_else(|panic| {
        let reason = panic
            .downcast_ref::<&str>()
            .map(ToString::to_string)
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        Err(format!("Unerwarteter Fehler: {reason}"))
    });
    send(Event::Finished(result));
}

fn existing(
    value: &str,
    article: &str,
    name: &str,
    exists: impl Fn(&Path) -> bool,
) -> Result<PathBuf, String> {
    let path = PathBuf::from(value.trim());
    if path.as_os_str().is_empty() {
        Err(format!("Bitte {article} {name} auswählen."))
    } else if !exists(&path) {
        Err(format!("{name} nicht gefunden: {}", path.display()))
    } else {
        Ok(path)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use pretty_assertions::assert_eq;
    use rstest::rstest;

    use crate::test_fixtures::write_sample_reports;
    use crate::test_utils::TempDir;

    use super::*;

    fn run_to_completion(model: &mut Model) {
        let start = Instant::now();
        while model.is_running() && start.elapsed() < Duration::from_mins(1) {
            model.poll();
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(!model.is_running(), "job did not finish");
    }

    fn filled_model(dir: &TempDir) -> Model {
        let (sales, trx) = write_sample_reports(&dir.0);
        Model {
            month: "202611".into(),
            sales_report: sales.display().to_string(),
            transaction_report: trx.display().to_string(),
            output_dir: dir.0.display().to_string(),
            ..Model::default()
        }
    }

    #[rstest]
    #[case("2026-12-01", "202611")]
    #[case("2027-01-31", "202612")]
    #[case("2026-03-31", "202602")]
    fn test_previous_month(#[case] today: NaiveDate, #[case] expected: &str) {
        assert_eq!(previous_month(today), expected);
    }

    #[test]
    fn selecting_an_input_presets_an_empty_output_dir_only() {
        let mut model = Model::default();
        model.set_path(Field::SalesReport, Path::new("/a/sales.csv"));
        model.set_path(Field::TransactionReport, Path::new("/b/trx.csv"));
        assert_eq!(
            (
                model.sales_report.as_str(),
                model.transaction_report.as_str(),
                model.output_dir.as_str()
            ),
            ("/a/sales.csv", "/b/trx.csv", "/a")
        );
    }

    #[rstest]
    #[case::month(Field::Intermediate, "2026", "Monat ungültig")]
    #[case::sales(Field::SalesReport, "", "Bitte den Verkaufsbericht auswählen.")]
    #[case::trx(
        Field::TransactionReport,
        "/no/such.csv",
        "Transaktionsbericht nicht gefunden: /no/such.csv"
    )]
    #[case::output(Field::OutputDir, " ", "Bitte den Zielordner auswählen.")]
    #[case::output_missing(Field::OutputDir, "/no/such", "Zielordner nicht gefunden: /no/such")]
    fn invalid_prepare_input_is_reported(
        #[case] field: Field,
        #[case] value: &str,
        #[case] expected: &str,
    ) {
        let dir = TempDir::new(&format!("gui_invalid_{field:?}_{}", value.len()));
        let mut model = filled_model(&dir);
        match field {
            Field::SalesReport => model.sales_report = value.into(),
            Field::TransactionReport => model.transaction_report = value.into(),
            Field::OutputDir => model.output_dir = value.into(),
            Field::Intermediate => model.month = value.into(),
        }
        let message = model.job(Command::Prepare, "ts").err().unwrap_or_default();
        assert!(message.starts_with(expected), "was: {message}");
    }

    #[test]
    fn export_needs_an_intermediate_file_named_accordingly() {
        let dir = TempDir::new("gui_export_name");
        let mut model = filled_model(&dir);
        let other = dir.0.join("sales.csv").display().to_string();
        let outcomes = ["", other.as_str()].map(|value| {
            model.intermediate = value.into();
            model.job(Command::Export, "ts").err().unwrap_or_default()
        });
        assert_eq!(outcomes[0], "Bitte die Zwischendatei auswählen.");
        assert!(
            outcomes[1].starts_with("Name der Zwischendatei ungültig"),
            "was: {}",
            outcomes[1]
        );
    }

    #[test]
    fn prepare_hands_its_result_over_to_export() {
        let dir = TempDir::new("gui_roundtrip");
        let mut model = filled_model(&dir);

        model.start(Command::Prepare, "t1", || ());
        run_to_completion(&mut model);
        let intermediate = dir.0.join("intermediate_202611_t1.xlsx");
        assert_eq!(model.intermediate, intermediate.display().to_string());

        model.start(Command::Export, "t2", || ());
        run_to_completion(&mut model);
        assert!(dir.0.join("banana_202611_t2.xlsx").exists());
        assert!(matches!(model.log.last(), Some(LogEntry::Success(_))));
        assert!(
            model
                .log
                .iter()
                .any(|e| matches!(e, LogEntry::Info(m) if m.contains("Bericht «banana»")))
        );
    }

    #[test]
    fn a_second_job_is_not_started_while_one_is_running() {
        let dir = TempDir::new("gui_second");
        let mut model = filled_model(&dir);
        model.start(Command::Prepare, "t1", || ());
        assert!(model.is_running());
        model.start(Command::Prepare, "t2", || ());
        run_to_completion(&mut model);
        assert!(dir.0.join("intermediate_202611_t1.xlsx").exists());
        assert!(!dir.0.join("intermediate_202611_t2.xlsx").exists());
    }

    #[test]
    fn a_panic_is_reported_as_error() {
        let mut model = Model::default();
        model.spawn(|_| panic!("boom"), || ());
        run_to_completion(&mut model);
        assert_eq!(
            model.log,
            [LogEntry::Error("Unerwarteter Fehler: boom".into())]
        );
    }

    #[test]
    fn dropping_the_model_waits_for_the_running_job() {
        let dir = TempDir::new("gui_drop");
        let mut model = filled_model(&dir);
        model.start(Command::Prepare, "t1", || ());
        drop(model);
        assert!(dir.0.join("intermediate_202611_t1.xlsx").exists());
    }
}
