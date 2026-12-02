use std::collections::BTreeMap;
use std::error::Error;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::thread::JoinHandle;

use chrono::{Datelike, NaiveDate};

use crate::export::export;
use crate::gui::inputs::{
    export_time, modified_time, newest_export, newest_intermediate, newest_sales_report,
    newest_transaction_report,
};
use crate::gui::month;
use crate::gui::settings::{self, LastExport, Selection, Settings};
use crate::gui::window::WindowSize;
use crate::prepare::prepare;
use crate::{derive_month_from_intermediate, intermediate_file, month_in_range};

/// The path fields of the form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    SalesReport,
    TransactionReport,
    Intermediate,
    WorkDir,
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
    Warning(String),
    Error(String),
}

/// What a job has written.
enum Done {
    Prepared(Option<PathBuf>),
    Exported(BTreeMap<String, PathBuf>),
}

enum Event {
    Message(String),
    Finished(Result<Done, String>),
}

struct Worker {
    events: Receiver<Event>,
    handle: Option<JoinHandle<()>>,
}

/// The reports offered to be opened, by their names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Exported {
    #[default]
    Unknown,
    /// Restored from the settings or found in the working directory.
    Restored(BTreeMap<String, PathBuf>),
    /// Written by this window. A missing report was skipped for not having any rows.
    Written(BTreeMap<String, PathBuf>),
}

impl Exported {
    pub fn path(&self, report: &str) -> Option<&Path> {
        match self {
            Exported::Unknown => None,
            Exported::Restored(paths) | Exported::Written(paths) => {
                paths.get(report).map(PathBuf::as_path)
            }
        }
    }

    pub fn is_skipped(&self, report: &str) -> bool {
        matches!(self, Exported::Written(paths) if !paths.contains_key(report))
    }
}

/// The state of the form, independent of any window.
#[derive(Default)]
pub struct Model {
    pub month: String,
    pub sales_report: String,
    pub transaction_report: String,
    pub intermediate: String,
    pub work_dir: String,
    pub exported: Exported,
    pub log: Vec<LogEntry>,
    settings_path: Option<PathBuf>,
    settings: Settings,
    applied_work_dir: String,
    applied_month: String,
    latest_month: String,
    applied_reports: [String; 2],
    is_selected: bool,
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

type Outcome = Result<Done, Box<dyn Error>>;

impl Job {
    /// Runs the job, returning what it has written.
    fn run(&self, log: &mut dyn FnMut(String)) -> Outcome {
        match self {
            Job::Prepare {
                sales_report,
                transaction_report,
                output_path,
                month,
            } => {
                prepare(sales_report, transaction_report, output_path, month, log)?;
                Ok(Done::Prepared(
                    output_path.exists().then(|| output_path.clone()),
                ))
            }
            Job::Export {
                intermediate,
                output_dir,
                month,
                ts,
            } => {
                let reports = export(intermediate, output_dir, month, ts, log)?;
                let absolute = |path: PathBuf| std::path::absolute(&path).unwrap_or(path);
                Ok(Done::Exported(
                    reports
                        .into_iter()
                        .map(|(name, path)| (name.to_string(), absolute(path)))
                        .collect(),
                ))
            }
        }
    }
}

impl Model {
    pub fn for_month(month: String) -> Self {
        Self {
            latest_month: month::next(&month).unwrap_or_default(),
            applied_month: month.clone(),
            month,
            ..Self::default()
        }
    }

    /// Restores the working directory and the selected reports from the settings.
    /// What was not selected or does not exist anymore is looked for in the working directory.
    pub fn restore(month: String, settings_path: Option<PathBuf>) -> Self {
        let mut model = Self::for_month(month);
        match settings_path.as_deref().map(settings::load) {
            Some(Ok(settings)) => model.settings = settings,
            Some(Err(message)) => model.log.push(LogEntry::Error(message)),
            None => {}
        }
        model.settings_path = settings_path;
        if let Some(dir) = model.settings.work_dir.clone() {
            if Path::new(&dir).is_dir() {
                model.applied_work_dir.clone_from(&dir);
                model.work_dir = dir;
            } else {
                model.log.push(LogEntry::Error(format!(
                    "Der zuletzt verwendete Arbeitsordner wurde nicht gefunden: {dir}"
                )));
            }
        }
        model.fill_in_reports();
        model.fill_in_intermediate();
        model.fill_in_exported();
        model.restore_selection();
        model.restore_exported();
        model
    }

    /// Restores the selected reports still existing. They are bound to the month they were selected for:
    /// the month is preset at each start, and must not be combined with the reports of another one.
    fn restore_selection(&mut self) {
        let Some(selection) = self.settings.selection.clone() else {
            return;
        };
        if selection.month != self.applied_month {
            return;
        }
        let existing = |path: Option<String>| path.filter(|p| Path::new(p).is_file());
        if let Some(path) = existing(selection.sales_report) {
            self.sales_report = path;
            self.is_selected = true;
        }
        if let Some(path) = existing(selection.transaction_report) {
            self.transaction_report = path;
            self.is_selected = true;
        }
        self.applied_reports = self.reports();
    }

    /// Takes over a path selected by the user.
    pub fn set_path(&mut self, field: Field, path: &Path) {
        *self.path_mut(field) = path.display().to_string();
        match field {
            Field::WorkDir => self.work_dir_edited(),
            Field::SalesReport | Field::TransactionReport => self.remember_selection(),
            Field::Intermediate => {}
        }
    }

    /// Takes over the working directory if it exists. A changed one drops the selected reports.
    pub fn work_dir_edited(&mut self) {
        let dir = self.work_dir.trim().to_string();
        if !Path::new(&dir).is_dir() {
            return;
        }
        if dir != self.applied_work_dir {
            self.drop_selection();
            self.drop_exported();
            self.applied_work_dir.clone_from(&dir);
            self.fill_in_intermediate();
            self.fill_in_exported();
        }
        if !self.is_selected {
            self.fill_in_reports();
        }
        self.settings.work_dir = Some(absolute(&dir));
        self.save_settings();
    }

    /// Takes over the reports typed in by the user, unless they have not changed.
    pub fn report_edited(&mut self) {
        if self.reports() != self.applied_reports {
            self.remember_selection();
        }
    }

    /// The current month at the time the window was started.
    /// The month of the intermediate file if it is another one than the one selected.
    pub fn foreign_month(&self) -> Option<String> {
        let month = derive_month_from_intermediate(Some(self.intermediate.trim())).ok()?;
        let month = month_in_range(&month).ok()?;
        (month != self.applied_month).then_some(month)
    }

    pub fn latest_month(&self) -> &str {
        &self.latest_month
    }

    pub fn set_month(&mut self, month: String) {
        self.month = month;
        self.month_edited();
    }

    /// Takes over a valid month. A changed one drops the selected reports.
    pub fn month_edited(&mut self) {
        let Ok(month) = month_in_range(self.month.trim()) else {
            return;
        };
        if month != self.applied_month {
            self.applied_month = month;
            self.drop_selection();
            self.drop_exported();
            self.fill_in_reports();
            self.fill_in_intermediate();
            self.fill_in_exported();
            self.save_settings();
        }
    }

    /// Pins both reports, as they belong together even if only one has been selected.
    fn remember_selection(&mut self) {
        let existing =
            |path: &str| Some(absolute(path.trim())).filter(|path| Path::new(path).is_file());
        self.is_selected = true;
        self.applied_reports = self.reports();
        self.settings.selection = Some(Selection {
            month: self.applied_month.clone(),
            sales_report: existing(&self.sales_report),
            transaction_report: existing(&self.transaction_report),
        });
        self.save_settings();
    }

    fn restore_exported(&mut self) {
        if let Some(export) = &self.settings.export
            && export.month == self.applied_month
        {
            let paths = export
                .reports
                .iter()
                .map(|(name, path)| (name.clone(), PathBuf::from(path)));
            let paths = paths.filter(|(_, path)| path.is_file()).collect();
            self.exported = Exported::Restored(paths);
        }
    }

    /// Drops the reports offered if the intermediate file has been changed after they were exported.
    pub fn drop_stale_exports(&mut self) {
        let (Exported::Restored(paths) | Exported::Written(paths)) = &self.exported else {
            return;
        };
        let Some(changed) = modified_time(Path::new(self.intermediate.trim())) else {
            return;
        };
        if paths
            .values()
            .filter_map(|p| export_time(p))
            .any(|t| t < changed)
        {
            self.drop_exported();
            self.save_settings();
        }
    }

    fn drop_exported(&mut self) {
        self.exported = Exported::Unknown;
        self.settings.export = None;
    }

    fn drop_selection(&mut self) {
        self.is_selected = false;
        self.settings.selection = None;
    }

    /// The size of the window used last.
    pub fn window_size(&self) -> WindowSize {
        self.settings
            .window
            .map_or_else(WindowSize::default, WindowSize::limited)
    }

    pub fn remember_window_size(&mut self, size: WindowSize) {
        self.settings.window = Some(size);
        self.save_settings();
    }

    fn save_settings(&mut self) {
        if let Some(path) = &self.settings_path
            && let Err(message) = settings::save(path, &self.settings)
        {
            self.log.push(LogEntry::Error(message));
        }
    }

    fn reports(&self) -> [String; 2] {
        [self.sales_report.clone(), self.transaction_report.clone()]
    }

    /// Replaces both reports, leaving none of another month or directory behind.
    fn fill_in_reports(&mut self) {
        let dir = Path::new(&self.applied_work_dir);
        let text =
            |path: Option<PathBuf>| path.map_or_else(String::new, |p| p.display().to_string());
        let sales_report = text(newest_sales_report(dir, &self.applied_month));
        let transaction_report = text(newest_transaction_report(dir, &self.applied_month));
        self.sales_report = sales_report;
        self.transaction_report = transaction_report;
        self.applied_reports = self.reports();
    }

    fn fill_in_exported(&mut self) {
        let dir = Path::new(&self.applied_work_dir);
        self.exported = Exported::Restored(newest_export(dir, &self.applied_month));
    }

    fn fill_in_intermediate(&mut self) {
        let path = newest_intermediate(Path::new(&self.applied_work_dir), &self.applied_month);
        self.intermediate = path.map_or_else(String::new, |path| path.display().to_string());
    }

    pub fn path_mut(&mut self, field: Field) -> &mut String {
        match field {
            Field::SalesReport => &mut self.sales_report,
            Field::TransactionReport => &mut self.transaction_report,
            Field::Intermediate => &mut self.intermediate,
            Field::WorkDir => &mut self.work_dir,
        }
    }

    pub fn is_running(&self) -> bool {
        self.worker.is_some()
    }

    /// Validates the input relevant for `command`, returning the job or a German error message.
    pub fn job(&self, command: Command, ts: &str) -> Result<Job, String> {
        let file =
            |value: &str, article: &str, name: &str| existing(value, article, name, Path::is_file);
        let output_dir = || existing(&self.work_dir, "den", "Arbeitsordner", Path::is_dir);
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
            Ok(job) => {
                if let Job::Export {
                    intermediate,
                    month,
                    ..
                } = &job
                {
                    self.exported = Exported::Unknown;
                    self.settings.export = Some(LastExport {
                        month: month.clone(),
                        ..LastExport::default()
                    });
                    if let Some(foreign) = self.foreign_month() {
                        self.log.push(LogEntry::Warning(format!(
                            "Gewählt ist {}, exportiert wird aber {}, der Monat der Zwischendatei.",
                            month::label(&self.applied_month),
                            month::label(&foreign)
                        )));
                    }
                    self.save_settings();
                    if is_open(intermediate) {
                        self.log.push(LogEntry::Warning(
                            "Die Zwischendatei scheint noch geöffnet zu sein. Nicht gespeicherte Änderungen fehlen im Export.".into(),
                        ));
                    }
                }
                self.spawn(move |log| job.run(log), wake);
            }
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

    fn finish(&mut self, result: Result<Done, String>) {
        self.worker = None;
        let entry = match result {
            Ok(done) => {
                self.take_over(done);
                LogEntry::Success("Fertig.".into())
            }
            Err(message) => LogEntry::Error(message),
        };
        self.log.push(entry);
    }

    fn take_over(&mut self, done: Done) {
        match done {
            Done::Prepared(Some(path)) => self.intermediate = path.display().to_string(),
            Done::Prepared(None) => {}
            Done::Exported(paths) => {
                let reports = paths
                    .iter()
                    .map(|(name, path)| (name.clone(), path.display().to_string()))
                    .collect();
                if let Some(export) = &mut self.settings.export {
                    export.reports = reports;
                }
                self.exported = Exported::Written(paths);
                self.save_settings();
            }
        }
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

/// Whether `LibreOffice` or Excel have left a lock file next to the file at `path`.
fn is_open(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            [format!(".~lock.{name}#"), format!("~${name}")]
                .iter()
                .any(|lock| path.with_file_name(lock).exists())
        })
}

fn absolute(path: &str) -> String {
    std::path::absolute(path).map_or_else(|_| path.into(), |p| p.display().to_string())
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
            work_dir: dir.0.display().to_string(),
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

    const SALES: &str = "Verkaufsbericht-2026-11-01_2026-11-30.csv";
    const TRX: &str = "20261101-20261130-MABC1234-transactions-report.csv";
    const SALES_OCT: &str = "Verkaufsbericht-2026-10-01_2026-10-31.csv";

    fn work_dir_with(files: &[&str]) -> TempDir {
        let dir = TempDir::unique("gui_work_dir");
        for name in files {
            std::fs::write(dir.0.join(name), "").expect("should write the report");
        }
        dir
    }

    fn reports(model: &Model) -> (&str, &str) {
        let name = |path: &'static str, value: &str| value.ends_with(path);
        let pick = |value: &str| {
            [SALES, TRX, SALES_OCT]
                .into_iter()
                .find(|n| name(n, value))
                .unwrap_or(if value.is_empty() { "" } else { "other" })
        };
        (pick(&model.sales_report), pick(&model.transaction_report))
    }

    #[test]
    fn a_selected_work_dir_is_restored_together_with_its_reports() {
        let dir = work_dir_with(&[SALES, TRX]);
        let settings = dir.0.join("config/settings.toml");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        assert_eq!((model.work_dir.as_str(), reports(&model)), ("", ("", "")));

        model.set_path(Field::WorkDir, &dir.0);
        assert_eq!(reports(&model), (SALES, TRX));

        let restored = Model::restore("202611".into(), Some(settings));
        assert_eq!(restored.work_dir, dir.0.display().to_string());
        assert_eq!(reports(&restored), (SALES, TRX));
        assert_eq!(restored.log, []);
    }

    #[test]
    fn a_typed_work_dir_is_applied_once_it_exists() {
        let dir = work_dir_with(&[SALES, TRX]);
        let settings = dir.0.join("settings.toml");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        model.work_dir = "/no/such".into();
        model.work_dir_edited();
        assert!(!settings.exists());
        model.work_dir = dir.0.display().to_string();
        model.work_dir_edited();
        assert!(settings.exists());
        assert_eq!(reports(&model), (SALES, TRX));
    }

    #[test]
    fn leaving_the_unchanged_work_dir_keeps_manually_selected_reports() {
        let dir = work_dir_with(&[SALES, TRX]);
        let mut model = Model::for_month("202611".into());
        model.set_path(Field::WorkDir, &dir.0);
        model.set_path(Field::SalesReport, Path::new("/a/other.csv"));
        model.work_dir_edited();
        assert_eq!(reports(&model), ("other", TRX));
        assert_eq!(model.work_dir, dir.0.display().to_string());
    }

    #[test]
    fn changing_the_month_replaces_the_reports() {
        let dir = work_dir_with(&[SALES, TRX, SALES_OCT]);
        let mut model = Model::for_month("202611".into());
        model.set_path(Field::WorkDir, &dir.0);
        let outcomes = ["2026", "202610", "202609", "202611"].map(|month| {
            model.month = month.into();
            model.month_edited();
            let (sales, trx) = reports(&model);
            (sales.to_string(), trx.to_string())
        });
        let expected = [(SALES, TRX), (SALES_OCT, ""), ("", ""), (SALES, TRX)];
        assert_eq!(
            outcomes,
            expected.map(|(s, t)| (s.to_string(), t.to_string()))
        );
    }

    #[test]
    fn a_vanished_work_dir_is_reported_but_not_forgotten() {
        let dir = work_dir_with(&[]);
        let settings = dir.0.join("settings.toml");
        std::fs::write(&settings, "work_dir = \"/no/such\"\n").expect("should write");
        let model = Model::restore("202611".into(), Some(settings.clone()));
        assert_eq!(
            model.log,
            [LogEntry::Error(
                "Der zuletzt verwendete Arbeitsordner wurde nicht gefunden: /no/such".into()
            )]
        );
        assert_eq!(model.work_dir, "");
        let text = std::fs::read_to_string(&settings).unwrap_or_default();
        assert_eq!(text, "work_dir = \"/no/such\"\n");
    }

    #[test]
    fn settings_that_cannot_be_read_or_saved_are_reported() {
        let dir = work_dir_with(&[SALES]);
        let mut model = Model::restore("202611".into(), Some(dir.0.clone()));
        assert!(
            matches!(&model.log[..], [LogEntry::Error(m)] if m.starts_with("Einstellungen nicht lesbar")),
            "{:?}",
            model.log
        );
        model.log.clear();
        model.settings_path = Some(dir.0.join(SALES).join("settings.toml"));
        model.set_path(Field::WorkDir, &dir.0);
        assert!(
            matches!(&model.log[..], [LogEntry::Error(m)] if m.starts_with("Einstellungen nicht gespeichert")),
            "{:?}",
            model.log
        );
        assert_eq!(reports(&model), (SALES, ""));
    }

    #[rstest]
    #[case::month(Field::Intermediate, "2026", "Monat ungültig")]
    #[case::sales(Field::SalesReport, "", "Bitte den Verkaufsbericht auswählen.")]
    #[case::trx(
        Field::TransactionReport,
        "/no/such.csv",
        "Transaktionsbericht nicht gefunden: /no/such.csv"
    )]
    #[case::output(Field::WorkDir, " ", "Bitte den Arbeitsordner auswählen.")]
    #[case::output_missing(Field::WorkDir, "/no/such", "Arbeitsordner nicht gefunden: /no/such")]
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
            Field::WorkDir => model.work_dir = value.into(),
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

    #[test]
    fn a_relative_work_dir_is_remembered_as_an_absolute_one() {
        let dir = work_dir_with(&[]);
        let settings = dir.0.join("settings.toml");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        model.work_dir = "src".into();
        model.work_dir_edited();
        let expected = std::env::current_dir().map(|d| d.join("src").display().to_string());
        assert_eq!(
            settings::load(&settings).map(|s| s.work_dir),
            Ok(expected.ok())
        );
    }

    const SALES_OLD: &str = "my-sales.csv";
    const TRX_OLD: &str = "my-trx.csv";
    const TRX_OCT: &str = "20261001-20261031-MABC1234-transactions-report.csv";

    /// A started window with the working directory selected, and the path of its settings.
    fn started() -> (TempDir, PathBuf, Model) {
        let dir = work_dir_with(&[SALES, TRX, SALES_OCT, TRX_OCT, SALES_OLD, TRX_OLD]);
        let settings = dir.0.join("settings.toml");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        model.set_path(Field::WorkDir, &dir.0);
        (dir, settings, model)
    }

    fn names(model: &Model) -> [String; 2] {
        [&model.sales_report, &model.transaction_report].map(|path| {
            Path::new(path)
                .file_name()
                .map_or_else(String::new, |n| n.to_string_lossy().into_owned())
        })
    }

    fn restored(settings: &Path, month: &str) -> [String; 2] {
        names(&Model::restore(month.into(), Some(settings.into())))
    }

    #[rstest]
    #[case::sales(&[(Field::SalesReport, SALES_OLD)], [SALES_OLD, TRX])]
    #[case::transactions(&[(Field::TransactionReport, TRX_OLD)], [SALES, TRX_OLD])]
    #[case::both(&[(Field::SalesReport, SALES_OLD), (Field::TransactionReport, TRX_OLD)], [SALES_OLD, TRX_OLD])]
    fn selecting_a_report_pins_both(
        #[case] selected: &[(Field, &str)],
        #[case] expected: [&str; 2],
    ) {
        let (dir, settings, mut model) = started();
        for (field, name) in selected {
            model.set_path(*field, &dir.0.join(name));
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        for newer in [SALES, TRX] {
            let name = newer.replace(".csv", " (1).csv");
            std::fs::write(dir.0.join(name), "").expect("should write");
        }
        assert_eq!(restored(&settings, "202611"), expected);
    }

    #[test]
    fn without_a_selection_the_newest_reports_are_used_at_the_next_start() {
        let (dir, settings, model) = started();
        assert_eq!(names(&model), [SALES, TRX]);
        std::thread::sleep(std::time::Duration::from_millis(20));
        let newer = TRX.replace(".csv", " (1).csv");
        std::fs::write(dir.0.join(&newer), "").expect("should write");
        assert_eq!(restored(&settings, "202611"), [SALES, newer.as_str()]);
    }

    #[test]
    fn a_typed_report_is_pinned_as_well() {
        let (dir, settings, mut model) = started();
        model.report_edited();
        assert_eq!(settings::load(&settings).map(|s| s.selection), Ok(None));
        model.sales_report = dir.0.join(SALES_OLD).display().to_string();
        model.report_edited();
        assert_eq!(restored(&settings, "202611"), [SALES_OLD, TRX]);
    }

    #[test]
    fn selecting_the_same_work_dir_or_retyping_the_month_keeps_the_selection() {
        let (dir, settings, mut model) = started();
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        model.set_path(Field::WorkDir, &dir.0);
        for month in ["20261", "202611"] {
            model.month = month.into();
            model.month_edited();
        }
        assert_eq!(names(&model), [SALES_OLD, TRX]);
        assert_eq!(restored(&settings, "202611"), [SALES_OLD, TRX]);
    }

    #[test]
    fn changing_the_month_drops_the_selection() {
        let (dir, settings, mut model) = started();
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        model.month = "202610".into();
        model.month_edited();
        assert_eq!(names(&model), [SALES_OCT, TRX_OCT]);
        model.month = "202611".into();
        model.month_edited();
        assert_eq!(names(&model), [SALES, TRX]);
        assert_eq!(restored(&settings, "202611"), [SALES, TRX]);
    }

    #[test]
    fn changing_the_month_without_a_work_dir_empties_the_reports() {
        let (dir, _, _) = started();
        let mut model = Model::restore("202611".into(), None);
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        model.month = "202610".into();
        model.month_edited();
        assert_eq!(names(&model), ["", ""]);
    }

    #[test]
    fn changing_the_work_dir_drops_the_selection() {
        let (dir, settings, mut model) = started();
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        let other = work_dir_with(&[TRX]);
        model.set_path(Field::WorkDir, &other.0);
        assert_eq!(names(&model), ["", TRX]);
        assert_eq!(restored(&settings, "202611"), ["", TRX]);
    }

    #[test]
    fn a_selection_for_another_month_is_not_restored() {
        let (dir, settings, mut model) = started();
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        assert_eq!(restored(&settings, "202610"), [SALES_OCT, TRX_OCT]);
    }

    #[test]
    fn a_vanished_selected_report_falls_back_to_the_newest_one() {
        let (dir, settings, mut model) = started();
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        model.set_path(Field::TransactionReport, &dir.0.join(TRX_OLD));
        std::fs::remove_file(dir.0.join(SALES_OLD)).expect("should remove");
        assert_eq!(restored(&settings, "202611"), [SALES, TRX_OLD]);
    }

    #[test]
    fn existing_selected_reports_are_restored_even_if_the_work_dir_vanished() {
        let (_dir, settings, mut model) = started();
        let elsewhere = work_dir_with(&[SALES_OLD]);
        let gone = work_dir_with(&[TRX]);
        model.set_path(Field::WorkDir, &gone.0);
        model.set_path(Field::SalesReport, &elsewhere.0.join(SALES_OLD));
        drop(gone);
        assert_eq!(restored(&settings, "202611"), [SALES_OLD, ""]);
    }

    #[test]
    fn a_restored_selection_stays_explicit() {
        let (dir, settings, mut model) = started();
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        let mut model = Model::restore("202611".into(), Some(settings));
        model.set_path(Field::WorkDir, &dir.0);
        assert_eq!(names(&model), [SALES_OLD, TRX]);
    }

    #[test]
    fn a_vanished_work_dir_survives_selecting_a_report() {
        let dir = work_dir_with(&[SALES_OLD]);
        let settings = dir.0.join("settings.toml");
        std::fs::write(&settings, "work_dir = \"/no/such\"\n").expect("should write");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        model.set_path(Field::SalesReport, &dir.0.join(SALES_OLD));
        let saved = settings::load(&settings).unwrap_or_default();
        assert_eq!(saved.work_dir.as_deref(), Some("/no/such"));
        assert!(saved.selection.is_some());
    }

    const REPORTS: [&str; 5] = [
        "accounting",
        "banana",
        "belegskontrolle",
        "details",
        "mittagstisch",
    ];

    /// A window having run both steps, and the path of its settings.
    fn exported() -> (TempDir, PathBuf, Model) {
        let dir = TempDir::unique("gui_exported");
        let (sales, trx) = write_sample_reports(&dir.0);
        let settings = dir.0.join("settings.toml");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        model.set_path(Field::WorkDir, &dir.0);
        model.set_path(Field::SalesReport, &sales);
        model.set_path(Field::TransactionReport, &trx);
        for (command, ts) in [(Command::Prepare, "t1"), (Command::Export, "t2")] {
            model.start(command, ts, || ());
            run_to_completion(&mut model);
        }
        (dir, settings, model)
    }

    fn offered(model: &Model) -> Vec<&str> {
        REPORTS
            .into_iter()
            .filter(|report| model.exported.path(report).is_some())
            .collect()
    }

    fn reopened(settings: &Path, month: &str) -> Model {
        Model::restore(month.into(), Some(settings.into()))
    }

    #[test]
    fn the_exported_reports_are_offered_and_restored() {
        let (dir, settings, model) = exported();
        let restored = reopened(&settings, "202611");
        for model in [&model, &restored] {
            for report in REPORTS {
                assert_eq!(
                    model.exported.path(report),
                    Some(dir.0.join(format!("{report}_202611_t2.xlsx")).as_path())
                );
            }
        }
    }

    #[test]
    fn each_vanished_report_is_not_restored() {
        let (dir, settings, _) = exported();
        for report in ["accounting", "details"] {
            let path = dir.0.join(format!("{report}_202611_t2.xlsx"));
            std::fs::remove_file(path).expect("should remove");
        }
        let model = reopened(&settings, "202611");
        assert_eq!(
            offered(&model),
            ["banana", "belegskontrolle", "mittagstisch"]
        );
        assert!(!model.exported.is_skipped("accounting"));
    }

    #[test]
    fn the_reports_of_another_month_are_not_restored() {
        let (_dir, settings, _) = exported();
        assert!(offered(&reopened(&settings, "202612")).is_empty());
    }

    #[test]
    fn changing_the_month_or_work_dir_drops_the_exported_reports() {
        let (_dir, settings, mut model) = exported();
        model.month = "202610".into();
        model.month_edited();
        assert!(offered(&model).is_empty());
        let saved = settings::load(&settings).map(|s| s.export);
        assert_eq!(saved, Ok(None));

        let (_dir, settings, mut model) = exported();
        let other = work_dir_with(&[]);
        model.set_path(Field::WorkDir, &other.0);
        assert!(offered(&model).is_empty());
        assert!(offered(&reopened(&settings, "202611")).is_empty());
    }

    #[test]
    fn selecting_another_report_keeps_the_exported_reports() {
        let (dir, settings, mut model) = exported();
        model.set_path(Field::SalesReport, &dir.0.join("sales.csv"));
        assert_eq!(offered(&model), REPORTS);
        assert_eq!(offered(&reopened(&settings, "202611")), REPORTS);
    }

    #[test]
    fn a_failed_export_offers_no_reports_but_an_invalid_input_keeps_them() {
        let (dir, settings, mut model) = exported();
        let good = std::mem::take(&mut model.intermediate);
        model.start(Command::Export, "t3", || ());
        assert_eq!(offered(&model), REPORTS);

        let broken = dir.0.join("intermediate_202611_broken.xlsx");
        std::fs::write(&broken, "no workbook").expect("should write");
        model.intermediate = broken.display().to_string();
        model.start(Command::Export, "t4", || ());
        run_to_completion(&mut model);
        assert!(offered(&model).is_empty());
        assert!(!model.exported.is_skipped("banana"));
        assert!(offered(&reopened(&settings, "202611")).is_empty());

        model.intermediate = good;
        model.start(Command::Export, "t5", || ());
        run_to_completion(&mut model);
        assert_eq!(offered(&model), REPORTS);
    }

    #[test]
    fn preparing_keeps_the_exported_reports() {
        let (_dir, _, mut model) = exported();
        model.start(Command::Prepare, "t3", || ());
        run_to_completion(&mut model);
        assert_eq!(offered(&model), REPORTS);
    }

    #[test]
    fn a_report_not_written_is_skipped() {
        let written = BTreeMap::from([("banana".to_string(), PathBuf::from("/b.xlsx"))]);
        let exported = Exported::Written(written);
        assert!(exported.is_skipped("details"));
        assert!(!exported.is_skipped("banana"));
        assert!(!Exported::Unknown.is_skipped("details"));
    }

    #[rstest]
    #[case::libre_office(".~lock.intermediate_202611_t1.xlsx#", true)]
    #[case::excel("~$intermediate_202611_t1.xlsx", true)]
    #[case::other_file(".~lock.intermediate_202611_t0.xlsx#", false)]
    fn exporting_an_open_intermediate_file_is_warned_about(
        #[case] lock_file: &str,
        #[case] expected: bool,
    ) {
        let (dir, _, mut model) = exported();
        std::fs::write(dir.0.join(lock_file), "").expect("should write");
        model.start(Command::Export, "t3", || ());
        run_to_completion(&mut model);
        let warned = model
            .log
            .iter()
            .any(|entry| matches!(entry, LogEntry::Warning(m) if m.contains("noch geöffnet")));
        assert_eq!(warned, expected);
        assert_eq!(offered(&model), REPORTS);
    }

    #[test]
    fn the_window_size_is_restored_and_survives_other_changes() {
        let (_dir, settings, mut model) = started();
        assert_eq!(model.window_size(), WindowSize::default());
        let size = WindowSize {
            width: 1000,
            height: 700,
        };
        model.remember_window_size(size);
        assert_eq!(reopened(&settings, "202611").window_size(), size);
        model.month = "202610".into();
        model.month_edited();
        let model = reopened(&settings, "202612");
        assert_eq!(model.window_size(), size);
        assert_ne!(model.work_dir, "");
    }

    #[test]
    fn a_window_size_edited_by_hand_is_limited() {
        let dir = work_dir_with(&[]);
        let settings = dir.0.join("settings.toml");
        std::fs::write(&settings, "[window]\nwidth = 1\nheight = 700\n").expect("should write");
        let expected = WindowSize {
            width: 560,
            height: 700,
        };
        assert_eq!(reopened(&settings, "202611").window_size(), expected);
    }

    const INTERMEDIATE: &str = "intermediate_202611_t0.xlsx";
    const INTERMEDIATE_OCT: &str = "intermediate_202610_t0.xlsx";

    fn intermediate_of(model: &Model) -> &str {
        model.intermediate.rsplit('/').next().unwrap_or_default()
    }

    #[test]
    fn the_intermediate_file_follows_month_and_work_dir() {
        let dir = work_dir_with(&[INTERMEDIATE, INTERMEDIATE_OCT]);
        let mut model = Model::for_month("202611".into());
        model.set_path(Field::WorkDir, &dir.0);
        assert_eq!(intermediate_of(&model), INTERMEDIATE);
        for (month, expected) in [
            ("202610", INTERMEDIATE_OCT),
            ("202609", ""),
            ("202611", INTERMEDIATE),
        ] {
            model.month = month.into();
            model.month_edited();
            assert_eq!(intermediate_of(&model), expected);
        }
        let other = work_dir_with(&[]);
        model.set_path(Field::WorkDir, &other.0);
        assert_eq!(intermediate_of(&model), "");
    }

    #[test]
    fn the_intermediate_file_is_found_at_the_start() {
        let dir = work_dir_with(&[INTERMEDIATE]);
        let settings = dir.0.join("settings.toml");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        model.set_path(Field::WorkDir, &dir.0);
        assert_eq!(
            intermediate_of(&reopened(&settings, "202611")),
            INTERMEDIATE
        );
        assert_eq!(intermediate_of(&reopened(&settings, "202612")), "");
    }

    #[test]
    fn a_selected_intermediate_file_is_kept_until_the_month_changes() {
        let dir = work_dir_with(&[INTERMEDIATE, INTERMEDIATE_OCT]);
        let mut model = Model::for_month("202611".into());
        model.set_path(Field::WorkDir, &dir.0);
        model.set_path(Field::Intermediate, Path::new("/a/other.xlsx"));
        model.work_dir_edited();
        model.month_edited();
        model.set_path(Field::SalesReport, &dir.0.join(INTERMEDIATE));
        assert_eq!(intermediate_of(&model), "other.xlsx");
        model.month = "202610".into();
        model.month_edited();
        assert_eq!(intermediate_of(&model), INTERMEDIATE_OCT);
    }

    const RUN: &str = "20261201_100000";

    fn exports(model: &Model) -> Vec<String> {
        let name = |report| model.exported.path(report)?.file_name()?.to_str();
        REPORTS
            .into_iter()
            .filter_map(name)
            .map(ToString::to_string)
            .collect()
    }

    /// A working directory with an export run of two reports for each of the months.
    fn with_exports(months: &[&str]) -> TempDir {
        let names = months.iter().flat_map(|month| {
            ["banana", "details"].map(|report| format!("{report}_{month}_{RUN}.xlsx"))
        });
        let names: Vec<String> = names.collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        work_dir_with(&names)
    }

    fn run_of(month: &str) -> Vec<String> {
        ["banana", "details"]
            .map(|report| format!("{report}_{month}_{RUN}.xlsx"))
            .to_vec()
    }

    #[test]
    fn the_exported_reports_follow_month_and_work_dir() {
        let dir = with_exports(&["202610", "202611"]);
        let mut model = Model::for_month("202611".into());
        model.set_path(Field::WorkDir, &dir.0);
        assert_eq!(exports(&model), run_of("202611"));
        model.set_month("202610".into());
        assert_eq!(exports(&model), run_of("202610"));
        model.set_month("202609".into());
        assert!(exports(&model).is_empty());
        assert!(!model.exported.is_skipped("banana"));
        model.set_month("202611".into());
        assert_eq!(exports(&model), run_of("202611"));
        let other = work_dir_with(&[]);
        model.set_path(Field::WorkDir, &other.0);
        assert!(exports(&model).is_empty());
    }

    #[test]
    fn the_newest_export_is_found_at_the_start_unless_one_of_the_month_is_stored() {
        let dir = with_exports(&["202611", "202612"]);
        let settings = dir.0.join("settings.toml");
        let mut model = Model::restore("202611".into(), Some(settings.clone()));
        model.set_path(Field::WorkDir, &dir.0);
        for month in ["202611", "202612"] {
            assert_eq!(exports(&reopened(&settings, month)), run_of(month));
        }
        let banana = dir.0.join("banana_202611_mine.xlsx");
        std::fs::write(&banana, "").expect("should write");
        let mut saved = settings::load(&settings).unwrap_or_default();
        saved.export = Some(LastExport {
            month: "202611".into(),
            reports: [("banana".to_string(), banana.display().to_string())].into(),
        });
        assert_eq!(settings::save(&settings, &saved), Ok(()));
        assert_eq!(
            exports(&reopened(&settings, "202611")),
            ["banana_202611_mine.xlsx"]
        );
        assert_eq!(exports(&reopened(&settings, "202612")), run_of("202612"));
    }

    fn touch(path: &Path, offset: Duration) {
        let file = std::fs::File::options().append(true).open(path);
        let time = std::time::SystemTime::now() + offset;
        assert!(file.and_then(|f| f.set_modified(time)).is_ok());
    }

    #[test]
    fn an_intermediate_file_changed_after_the_export_drops_its_reports() {
        let (_dir, settings, mut model) = exported();
        model.drop_stale_exports();
        assert_eq!(offered(&model), REPORTS);
        touch(Path::new(&model.intermediate), Duration::from_mins(1));
        model.drop_stale_exports();
        assert!(offered(&model).is_empty());
        assert!(!model.exported.is_skipped("banana"));
        assert!(offered(&reopened(&settings, "202611")).is_empty());
    }

    #[rstest]
    #[case("/a/intermediate_202610_x.xlsx", Some("202610"))]
    #[case("/a/intermediate_202611_x.xlsx", None)]
    #[case(" /a/intermediate_202611_x.xlsx ", None)]
    #[case("", None)]
    #[case("/a/other.xlsx", None)]
    #[case("/a/intermediate_abcdef_x.xlsx", None)]
    fn the_month_of_the_intermediate_file_is_compared(
        #[case] path: &str,
        #[case] expected: Option<&str>,
    ) {
        let mut model = Model::for_month("202611".into());
        model.intermediate = path.into();
        assert_eq!(model.foreign_month().as_deref(), expected);
    }

    #[test]
    fn exporting_another_month_is_warned_about_and_stored_for_that_month() {
        let warned = |model: &Model| {
            model.log.iter().any(|entry| {
                matches!(entry, LogEntry::Warning(m)
                    if m.contains("November 2026") && m.contains("Oktober 2026"))
            })
        };
        let (_dir, settings, mut model) = exported();
        let intermediate = model.intermediate.clone();
        assert!(!warned(&model));
        model.set_month("202610".into());
        model.set_path(Field::Intermediate, Path::new(&intermediate));
        model.start(Command::Export, "t9", || ());
        run_to_completion(&mut model);
        assert!(warned(&model), "{:?}", model.log);
        assert_eq!(offered(&model), REPORTS);
        assert!(offered(&reopened(&settings, "202610")).is_empty());
        assert_eq!(offered(&reopened(&settings, "202611")), REPORTS);
    }
}
