use std::error::Error;
use std::fmt::{Debug, Display, Formatter};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::time::Duration;

use chrono::Local;
use eframe::egui;
use rfd::AsyncFileDialog;

use crate::gui::model::{Command, Field, LogEntry, Model, previous_month};
use crate::gui::window::{MIN_SIZE, ResizeTracker, SETTLE_TIME, WindowSize};
use crate::ts_now;

mod inputs;
mod model;
mod month;
mod settings;
mod window;

/// Opens the window and blocks until the user closes it.
pub fn run() -> Result<(), Box<dyn Error>> {
    let app = App::new();
    let size = app.model.window_size();
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size(to_vec2(size))
            .with_min_inner_size(to_vec2(MIN_SIZE)),
        ..Default::default()
    };
    eframe::run_native(
        concat!("LoLa SumUp ", env!("CARGO_PKG_VERSION")),
        options,
        Box::new(move |cc| {
            cc.egui_ctx.set_zoom_factor(1.15);
            Ok(Box::new(app))
        }),
    )
    .map_err(|e| WindowError(e.to_string()).into())
}

struct WindowError(String);

impl Display for WindowError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Das Fenster konnte nicht geöffnet werden: {}\nFür die Verwendung ohne Fenster siehe: lola-sumup --help",
            self.0
        )
    }
}

impl Debug for WindowError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

impl Error for WindowError {}

/// Returns the size of the window and the time, unless the size is not one chosen by resizing.
/// It is derived from the viewport, as Wayland does not provide the rectangle of the window.
fn resized(input: &egui::InputState) -> Option<(WindowSize, f64)> {
    let info = input.viewport();
    let special = [info.maximized, info.fullscreen, info.minimized];
    if special.contains(&Some(true)) {
        return None;
    }
    let native = info.native_pixels_per_point.unwrap_or(1.0);
    let size = input.viewport_rect().size() * input.pixels_per_point() / native;
    Some((to_window_size(size), input.time))
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // limited by the cast saturating
fn to_window_size(size: egui::Vec2) -> WindowSize {
    WindowSize {
        width: size.x.round() as u32,
        height: size.y.round() as u32,
    }
}

#[allow(clippy::cast_precision_loss)] // exact for the limited sizes
fn to_vec2(size: WindowSize) -> egui::Vec2 {
    egui::vec2(size.width as f32, size.height as f32)
}

const SELECT_BUTTON: egui::Vec2 = egui::vec2(96.0, 20.0);
const OPEN_BUTTON: egui::Vec2 = egui::vec2(72.0, 20.0);
const STALE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The reports in the order shown, with their labels.
const REPORTS: [(&str, &str); 5] = [
    ("mittagstisch", "Mittagstisch"),
    ("belegskontrolle", "Belegskontrolle"),
    ("accounting", "Accounting"),
    ("banana", "Banana"),
    ("details", "Details"),
];

/// What the user wants the window to do.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Request {
    Select(Field),
    Open(PathBuf),
}

struct App {
    model: Model,
    dialog: Option<(Field, Receiver<Option<PathBuf>>)>,
    open_errors: (Sender<String>, Receiver<String>),
    resize_tracker: ResizeTracker,
}

impl App {
    fn new() -> Self {
        Self {
            model: Model::restore(
                previous_month(Local::now().date_naive()),
                settings::default_path(),
            ),
            dialog: None,
            open_errors: channel(),
            resize_tracker: ResizeTracker::default(),
        }
    }

    /// Opens the dialog for `field`. It is created on the main thread, as macOS requires,
    /// but awaited on another one to keep the window responsive.
    fn open_dialog(&mut self, field: Field, ctx: &egui::Context, frame: &eframe::Frame) {
        let mut dialog = AsyncFileDialog::new().set_parent(frame);
        if !self.model.work_dir.trim().is_empty() {
            dialog = dialog.set_directory(self.model.work_dir.trim());
        }
        dialog = match field {
            Field::SalesReport | Field::TransactionReport => {
                dialog.add_filter("CSV", &["csv", "CSV"])
            }
            Field::Intermediate => dialog.add_filter("Excel", &["xlsx"]),
            Field::WorkDir => dialog,
        };
        let (sender, receiver) = channel();
        self.dialog = Some((field, receiver));
        let ctx = ctx.clone();
        let future: std::pin::Pin<Box<dyn Future<Output = Option<rfd::FileHandle>> + Send>> =
            if field == Field::WorkDir {
                Box::pin(dialog.pick_folder())
            } else {
                Box::pin(dialog.pick_file())
            };
        std::thread::spawn(move || {
            let path = pollster::block_on(future).map(|handle| handle.path().to_path_buf());
            let _ = sender.send(path);
            ctx.request_repaint();
        });
    }

    /// Opens the file with the default program, in the background as this waits for the launcher.
    fn open_file(&self, path: PathBuf, ctx: &egui::Context) {
        let sender = self.open_errors.0.clone();
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            let path = std::path::absolute(&path).unwrap_or(path);
            if let Err(e) = open::that_detached(&path) {
                let message = format!("{} konnte nicht geöffnet werden: {e}", path.display());
                let _ = sender.send(message);
                ctx.request_repaint();
            }
        });
    }

    /// Remembers the size of the window once the user is done resizing it.
    fn track_window_size(&mut self, ctx: &egui::Context) {
        let Some((size, now)) = ctx.input(resized) else {
            self.resize_tracker.discard();
            return;
        };
        if let Some(size) = self.resize_tracker.observe(size, now) {
            self.model.remember_window_size(size);
        }
        if self.resize_tracker.is_pending() {
            ctx.request_repaint_after(Duration::from_secs_f64(SETTLE_TIME));
        }
    }

    fn poll_dialog(&mut self) {
        let Some((field, receiver)) = &self.dialog else {
            return;
        };
        match receiver.try_recv() {
            Ok(path) => {
                if let Some(path) = path {
                    self.model.set_path(*field, &path);
                }
                self.dialog = None;
            }
            Err(TryRecvError::Disconnected) => self.dialog = None,
            Err(TryRecvError::Empty) => {}
        }
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, frame: &mut eframe::Frame) {
        self.model.poll();
        self.poll_dialog();
        while let Ok(message) = self.open_errors.1.try_recv() {
            self.model.log.push(LogEntry::Error(message));
        }
        self.track_window_size(ui.ctx());
        let enabled = self.dialog.is_none();
        let requested = egui::CentralPanel::default()
            .show(ui, |ui| {
                ui.add_enabled_ui(enabled, |ui| show_form(ui, &mut self.model))
                    .inner
            })
            .inner;
        match requested {
            Some(Request::Select(field)) => self.open_dialog(field, ui.ctx(), frame),
            Some(Request::Open(path)) => self.open_file(path, ui.ctx()),
            None => {}
        }
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        if let Some(size) = self.resize_tracker.flush() {
            self.model.remember_window_size(size);
        }
    }
}

/// Shows the form, returning what is to be done outside of it.
fn show_form(ui: &mut egui::Ui, model: &mut Model) -> Option<Request> {
    let mut requested = None;
    let mut command = None;
    let idle = !model.is_running();
    model.drop_stale_exports();
    // The intermediate file is edited in another program, so its changes do not repaint the window.
    ui.ctx().request_repaint_after(STALE_CHECK_INTERVAL);

    ui.add_enabled_ui(idle, |ui| {
        path_row(ui, model, Field::WorkDir, &mut requested);
        ui.separator();
        ui.heading("1. Vorbereiten");
        month_row(ui, model);
        path_row(ui, model, Field::SalesReport, &mut requested);
        path_row(ui, model, Field::TransactionReport, &mut requested);
        if action_button(ui, "Zwischendatei erstellen", None).clicked() {
            command = Some(Command::Prepare);
        }
        ui.separator();
        ui.heading("2. Exportieren");
        path_row(ui, model, Field::Intermediate, &mut requested);
        let hint = model
            .foreign_month()
            .map(|month| format!("Achtung: Zwischendatei vom {}", month::label(&month)));
        if action_button(ui, "Berichte exportieren", hint).clicked() {
            command = Some(Command::Export);
        }
        for (report, name) in REPORTS {
            report_row(ui, model, report, name, &mut requested);
        }
    });
    ui.separator();
    show_log(ui, model);

    if let Some(command) = command {
        let ctx = ui.ctx().clone();
        model.start(command, &ts_now(), move || ctx.request_repaint());
    }
    requested
}

fn label_of(field: Field) -> &'static str {
    match field {
        Field::SalesReport => "Verkaufsbericht",
        Field::TransactionReport => "Transaktionsbericht",
        Field::Intermediate => "Zwischendatei",
        Field::WorkDir => "Arbeitsordner",
    }
}

fn row_label(ui: &mut egui::Ui, text: &str) -> egui::Response {
    let layout = egui::Layout::left_to_right(egui::Align::Center);
    ui.allocate_ui_with_layout(egui::vec2(150.0, 20.0), layout, |ui| {
        ui.set_min_width(150.0);
        ui.label(text)
    })
    .inner
}

/// Offers the supported months up to the current one.
fn month_row(ui: &mut egui::Ui, model: &mut Model) {
    let current = model.month.clone();
    let mut selected = current.clone();
    ui.horizontal(|ui| {
        let label = row_label(ui, "Monat");
        let earlier = month::previous(&current).filter(|m| m.as_str() >= month::EARLIEST);
        arrow_button(ui, "‹", "Vorheriger Monat", earlier, &mut selected);
        egui::ComboBox::from_id_salt("month")
            .width(160.0)
            .selected_text(month::label(&current))
            .show_ui(ui, |ui| {
                for month in month::months_until(model.latest_month()) {
                    let label = month::label(&month);
                    ui.selectable_value(&mut selected, month, label);
                }
            })
            .response
            .labelled_by(label.id);
        let later = month::next(&current).filter(|m| m.as_str() <= model.latest_month());
        arrow_button(ui, "›", "Nächster Monat", later, &mut selected);
    });
    if selected != current {
        model.set_month(selected);
    }
}

fn arrow_button(
    ui: &mut egui::Ui,
    symbol: &str,
    name: &str,
    target: Option<String>,
    selected: &mut String,
) {
    let enabled = ui.is_enabled() && target.is_some();
    let button = ui.add_enabled(target.is_some(), egui::Button::new(symbol));
    button.widget_info(|| egui::WidgetInfo::labeled(egui::Role::Button, enabled, name));
    if button.on_hover_text(name).clicked()
        && let Some(target) = target
    {
        *selected = target;
    }
}

fn action_button(ui: &mut egui::Ui, text: &str, hint: Option<String>) -> egui::Response {
    let size = egui::vec2(ui.available_width(), SELECT_BUTTON.y);
    let layout = egui::Layout::right_to_left(egui::Align::Center);
    ui.allocate_ui_with_layout(size, layout, |ui| {
        let button = ui.button(text);
        if let Some(hint) = hint {
            ui.colored_label(ui.visuals().warn_fg_color, hint);
        }
        button
    })
    .inner
}

fn path_row(ui: &mut egui::Ui, model: &mut Model, field: Field, requested: &mut Option<Request>) {
    let name = label_of(field);
    let is_report = matches!(field, Field::SalesReport | Field::TransactionReport);
    let hint = if is_report && !model.work_dir.trim().is_empty() {
        "keine passende Datei im Arbeitsordner gefunden"
    } else {
        ""
    };
    ui.horizontal(|ui| {
        let label = row_label(ui, name);
        let spacing = ui.spacing().item_spacing.x;
        let mut width = ui.available_width() - SELECT_BUTTON.x - spacing;
        if field == Field::Intermediate {
            width -= OPEN_BUTTON.x + spacing;
        }
        let text = egui::TextEdit::singleline(model.path_mut(field)).hint_text(hint);
        let edit = ui
            .add_sized([width.max(100.0), SELECT_BUTTON.y], text)
            .labelled_by(label.id);
        if edit.lost_focus() {
            match field {
                Field::WorkDir => model.work_dir_edited(),
                Field::SalesReport | Field::TransactionReport => model.report_edited(),
                Field::Intermediate => {}
            }
        }
        if field == Field::Intermediate {
            let path = PathBuf::from(model.intermediate.trim());
            open_button(ui, name, Some(&path), requested);
        }
        let button = ui.add_sized(SELECT_BUTTON, egui::Button::new("Auswählen…"));
        button.widget_info(|| {
            egui::WidgetInfo::labeled(
                egui::Role::Button,
                ui.is_enabled(),
                format!("{name} auswählen"),
            )
        });
        if button.clicked() {
            *requested = Some(Request::Select(field));
        }
    });
}

fn report_row(
    ui: &mut egui::Ui,
    model: &Model,
    report: &str,
    name: &str,
    requested: &mut Option<Request>,
) {
    let path = model.exported.path(report);
    let file_name = path
        .and_then(Path::file_name)
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let hint = if model.exported.is_skipped(report) {
        "nicht erstellt (keine Zeilen)"
    } else {
        ""
    };
    ui.horizontal(|ui| {
        let label = row_label(ui, name);
        let width = ui.available_width() - OPEN_BUTTON.x - ui.spacing().item_spacing.x;
        let mut read_only = file_name.as_str();
        let text = egui::TextEdit::singleline(&mut read_only).hint_text(hint);
        let edit = ui
            .add_sized([width.max(100.0), OPEN_BUTTON.y], text)
            .labelled_by(label.id);
        if let Some(path) = path {
            edit.on_hover_text(path.display().to_string());
        }
        open_button(ui, name, path, requested);
    });
}

/// Offers to open the file at `path` unless it does not exist.
fn open_button(
    ui: &mut egui::Ui,
    name: &str,
    path: Option<&Path>,
    requested: &mut Option<Request>,
) {
    let path = path.filter(|path| path.is_file());
    let enabled = ui.is_enabled() && path.is_some();
    let button = ui
        .add_enabled_ui(path.is_some(), |ui| {
            ui.add_sized(OPEN_BUTTON, egui::Button::new("Öffnen"))
        })
        .inner;
    button.widget_info(|| {
        egui::WidgetInfo::labeled(egui::Role::Button, enabled, format!("{name} öffnen"))
    });
    if button.clicked()
        && let Some(path) = path
    {
        *requested = Some(Request::Open(path.to_path_buf()));
    }
}

fn show_log(ui: &mut egui::Ui, model: &Model) {
    if model.is_running() {
        ui.horizontal(|ui| {
            ui.spinner();
            ui.label("Verarbeitung läuft…");
        });
    }
    egui::ScrollArea::both()
        .auto_shrink(false)
        .stick_to_bottom(true)
        .show(ui, |ui| {
            for entry in &model.log {
                let (text, color) = match entry {
                    LogEntry::Info(text) => (text, ui.visuals().text_color()),
                    LogEntry::Success(text) => (text, egui::Color32::from_rgb(0, 140, 60)),
                    LogEntry::Warning(text) => (text, ui.visuals().warn_fg_color),
                    LogEntry::Error(text) => (text, ui.visuals().error_fg_color),
                };
                let text = egui::RichText::new(text).monospace().color(color);
                ui.add(egui::Label::new(text).extend().selectable(true));
            }
        });
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use egui_kittest::Harness;
    use egui_kittest::kittest::{NodeT, Queryable};
    use pretty_assertions::assert_eq;
    use rstest::rstest;

    use crate::gui::model::Exported;
    use crate::test_fixtures::write_sample_reports;
    use crate::test_utils::TempDir;

    use super::*;

    type State = (Model, Option<Request>);

    fn harness(model: Model) -> Harness<'static, State> {
        Harness::builder().with_size([820.0, 640.0]).build_ui_state(
            |ui, state: &mut State| {
                state.0.poll();
                if let Some(request) = show_form(ui, &mut state.0) {
                    state.1 = Some(request);
                }
            },
            (model, None),
        )
    }

    fn click_and_wait(harness: &mut Harness<'static, State>, label: &str) {
        harness.get_by_label(label).click();
        harness.run_steps(2);
        let start = Instant::now();
        while harness.state().0.is_running() && start.elapsed() < Duration::from_mins(1) {
            std::thread::sleep(Duration::from_millis(5));
            harness.step();
        }
        harness.run_steps(2);
    }

    #[test]
    fn a_window_that_cannot_be_opened_points_to_the_command_line() {
        assert_eq!(
            format!("{:?}", WindowError("no display".into())),
            "Das Fenster konnte nicht geöffnet werden: no display\nFür die Verwendung ohne Fenster siehe: lola-sumup --help"
        );
    }

    #[test]
    fn the_buttons_prepare_and_export() {
        let dir = TempDir::new("gui_buttons");
        let (sales, trx) = write_sample_reports(&dir.0);
        let mut model = Model::for_month("202611".into());
        model.sales_report = sales.display().to_string();
        model.transaction_report = trx.display().to_string();
        model.work_dir = dir.0.display().to_string();
        let mut harness = harness(model);

        click_and_wait(&mut harness, "Zwischendatei erstellen");
        click_and_wait(&mut harness, "Berichte exportieren");

        let mut reports: Vec<String> = std::fs::read_dir(&dir.0)
            .expect("should list the directory")
            .filter_map(|e| e.ok()?.file_name().into_string().ok())
            .filter_map(|name| name.split_once("_202611_").map(|(p, _)| p.to_string()))
            .collect();
        reports.sort();
        assert_eq!(
            reports,
            [
                "accounting",
                "banana",
                "belegskontrolle",
                "details",
                "intermediate",
                "mittagstisch"
            ]
        );
        assert!(harness.query_by_label("Fertig.").is_some());
    }

    #[test]
    fn an_invalid_input_is_shown() {
        let mut harness = harness(Model::for_month("202611".into()));
        click_and_wait(&mut harness, "Zwischendatei erstellen");
        assert!(
            harness
                .query_by_label("Bitte den Verkaufsbericht auswählen.")
                .is_some()
        );
    }

    #[rstest]
    #[case("Verkaufsbericht auswählen", Field::SalesReport)]
    #[case("Transaktionsbericht auswählen", Field::TransactionReport)]
    #[case("Zwischendatei auswählen", Field::Intermediate)]
    #[case("Arbeitsordner auswählen", Field::WorkDir)]
    fn a_path_can_be_requested(#[case] label: &str, #[case] expected: Field) {
        let mut harness = harness(Model::default());
        let found = harness.query_by_label(label).is_some();
        assert!(found, "no button {label}");
        harness.get_by_label(label).click();
        harness.run_steps(2);
        assert_eq!(harness.state().1, Some(Request::Select(expected)));
    }

    fn type_into(harness: &mut Harness<'static, State>, label: &str, text: &str) {
        let field = harness.get_by_role_and_label(egui::accesskit::Role::TextInput, label);
        field.focus();
        harness.run_steps(2);
        harness
            .get_by_role_and_label(egui::accesskit::Role::TextInput, label)
            .type_text(text);
        harness.run_steps(2);
    }

    #[test]
    fn a_typed_work_dir_fills_in_the_reports() {
        let dir = TempDir::unique("gui_typed");
        let report = dir.0.join("Verkaufsbericht-2026-11-01_2026-11-30.csv");
        std::fs::write(&report, "").expect("should write the report");
        let mut harness = harness(Model::for_month("202611".into()));
        type_into(&mut harness, "Arbeitsordner", &dir.0.display().to_string());
        assert_eq!(harness.state().0.sales_report, "");
        harness.key_press(egui::Key::Enter);
        harness.run_steps(2);
        assert_eq!(harness.state().0.sales_report, report.display().to_string());
    }

    #[test]
    fn a_report_that_is_not_found_is_explained() {
        let mut model = Model::for_month("202611".into());
        model.work_dir = "/tmp".into();
        let harness = harness(model);
        let hints = harness
            .query_all_by_role(egui::accesskit::Role::TextInput)
            .filter(|node| {
                node.accesskit_node().placeholder()
                    == Some("keine passende Datei im Arbeitsordner gefunden")
            })
            .count();
        assert_eq!(hints, 2);
    }

    #[test]
    fn a_typed_report_is_kept_when_leaving_the_work_dir() {
        let dir = TempDir::unique("gui_typed_report");
        let (sales, _) = write_sample_reports(&dir.0);
        let settings = dir.0.join("settings.toml");
        let mut harness = harness(Model::restore("202611".into(), Some(settings.clone())));
        type_into(
            &mut harness,
            "Verkaufsbericht",
            &sales.display().to_string(),
        );
        harness.key_press(egui::Key::Enter);
        harness.run_steps(2);
        let saved = settings::load(&settings).unwrap_or_default().selection;
        assert_eq!(
            saved.and_then(|s| s.sales_report),
            Some(sales.display().to_string())
        );
    }

    #[rstest]
    #[case(560.0)]
    #[case(820.0)]
    fn all_buttons_are_aligned_to_the_right(#[case] width: f32) {
        let mut harness = harness(Model::default());
        harness.set_size(egui::vec2(width, 640.0));
        harness.run_steps(3);
        let right_edges = [
            "Arbeitsordner auswählen",
            "Verkaufsbericht auswählen",
            "Transaktionsbericht auswählen",
            "Zwischendatei erstellen",
            "Zwischendatei auswählen",
            "Berichte exportieren",
            "Mittagstisch öffnen",
            "Details öffnen",
        ]
        .map(|label| harness.get_by_label(label).rect().right());
        let margin = width - right_edges[0];
        assert!((0.0..=10.0).contains(&margin), "margin: {margin}");
        assert!(
            right_edges.iter().all(|x| (x - right_edges[0]).abs() < 1.0),
            "{right_edges:?}"
        );
    }

    const OPEN_BUTTONS: [(&str, &str); 5] = [
        ("Mittagstisch öffnen", "mittagstisch"),
        ("Belegskontrolle öffnen", "belegskontrolle"),
        ("Accounting öffnen", "accounting"),
        ("Banana öffnen", "banana"),
        ("Details öffnen", "details"),
    ];

    fn button_enabled(harness: &Harness<'static, State>, label: &str) -> Option<bool> {
        let node = harness.query_by_label(label)?;
        Some(!node.accesskit_node().is_disabled())
    }

    fn text_of(harness: &Harness<'static, State>, label: &str) -> Option<String> {
        harness
            .query_by_role_and_label(egui::accesskit::Role::TextInput, label)?
            .value()
    }

    /// A directory containing all reports but `missing`, and a window offering all of them.
    fn offering(missing: &str) -> (TempDir, Harness<'static, State>) {
        let dir = TempDir::unique("gui_open");
        let mut model = Model::for_month("202611".into());
        let paths = OPEN_BUTTONS.map(|(_, report)| {
            let path = dir.0.join(format!("{report}_202611_ts.xlsx"));
            if report != missing {
                std::fs::write(&path, "").expect("should write");
            }
            (report.to_string(), path)
        });
        let intermediate = dir.0.join("intermediate_202611_ts.xlsx");
        std::fs::write(&intermediate, "").expect("should write");
        model.intermediate = intermediate.display().to_string();
        model.exported = Exported::Written(paths.into());
        let harness = harness(model);
        (dir, harness)
    }

    #[test]
    fn each_report_can_be_opened() {
        let (dir, mut harness) = offering("");
        for (label, report) in OPEN_BUTTONS {
            assert_eq!(button_enabled(&harness, label), Some(true), "{label}");
            harness.get_by_label(label).click();
            harness.run_steps(2);
            let path = dir.0.join(format!("{report}_202611_ts.xlsx"));
            assert_eq!(harness.state().1, Some(Request::Open(path)));
        }
        assert_eq!(
            text_of(&harness, "Banana").as_deref(),
            Some("banana_202611_ts.xlsx")
        );
    }

    #[test]
    fn the_intermediate_file_can_be_opened() {
        let (dir, mut harness) = offering("");
        let label = "Zwischendatei öffnen";
        assert_eq!(button_enabled(&harness, label), Some(true));
        harness.get_by_label(label).click();
        harness.run_steps(2);
        let path = dir.0.join("intermediate_202611_ts.xlsx");
        assert_eq!(harness.state().1, Some(Request::Open(path)));
        harness.state_mut().0.intermediate.clear();
        harness.run_steps(2);
        assert_eq!(button_enabled(&harness, label), Some(false));
    }

    #[test]
    fn reports_older_than_the_intermediate_file_are_no_longer_offered() {
        let (dir, mut harness) = offering("");
        assert_eq!(button_enabled(&harness, "Banana öffnen"), Some(true));
        let intermediate = std::fs::File::options()
            .append(true)
            .open(dir.0.join("intermediate_202611_ts.xlsx"));
        let later = std::time::SystemTime::now() + Duration::from_mins(1);
        assert!(intermediate.and_then(|f| f.set_modified(later)).is_ok());
        harness.run_steps(2);
        assert_eq!(button_enabled(&harness, "Banana öffnen"), Some(false));
        assert_eq!(text_of(&harness, "Banana").as_deref(), Some(""));
    }

    #[test]
    fn a_vanished_report_cannot_be_opened() {
        let (_dir, harness) = offering("banana");
        for (label, report) in OPEN_BUTTONS {
            assert_eq!(
                button_enabled(&harness, label),
                Some(report != "banana"),
                "{label}"
            );
        }
    }

    #[test]
    fn without_an_export_no_report_can_be_opened() {
        let harness = harness(Model::default());
        for (label, _) in OPEN_BUTTONS {
            assert_eq!(button_enabled(&harness, label), Some(false), "{label}");
        }
        assert_eq!(text_of(&harness, "Banana").as_deref(), Some(""));
    }

    #[test]
    fn a_skipped_report_is_explained() {
        let mut model = Model::default();
        model.exported = Exported::Written(std::collections::BTreeMap::default());
        let harness = harness(model);
        let hint = harness
            .query_by_role_and_label(egui::accesskit::Role::TextInput, "Banana")
            .and_then(|node| node.accesskit_node().placeholder().map(ToString::to_string));
        assert_eq!(hint.as_deref(), Some("nicht erstellt (keine Zeilen)"));
    }

    fn month_model(dir: &TempDir) -> Model {
        for month in ["2026-10-01_2026-10-31", "2026-11-01_2026-11-30"] {
            let report = dir.0.join(format!("Verkaufsbericht-{month}.csv"));
            std::fs::write(report, "").expect("should write the report");
        }
        let mut model = Model::for_month("202611".into());
        model.set_path(Field::WorkDir, &dir.0);
        model
    }

    fn month_and_report(harness: &Harness<'static, State>) -> (String, String) {
        let model = &harness.state().0;
        let report = Path::new(&model.sales_report).file_name();
        (
            model.month.clone(),
            report.map_or_else(String::new, |n| n.to_string_lossy().into_owned()),
        )
    }

    const OCTOBER: (&str, &str) = ("202610", "Verkaufsbericht-2026-10-01_2026-10-31.csv");
    const NOVEMBER: (&str, &str) = ("202611", "Verkaufsbericht-2026-11-01_2026-11-30.csv");

    #[rstest]
    #[case(&["Vorheriger Monat"], OCTOBER)]
    #[case(&["Vorheriger Monat", "Nächster Monat"], NOVEMBER)]
    #[case(&["Nächster Monat"], ("202612", ""))]
    fn the_arrows_change_the_month_and_its_paths(
        #[case] clicks: &[&str],
        #[case] expected: (&str, &str),
    ) {
        let dir = TempDir::unique("gui_month");
        let mut harness = harness(month_model(&dir));
        for label in clicks {
            assert!(button_enabled(&harness, label).is_some(), "no {label}");
            harness.get_by_label(label).click();
            harness.run_steps(2);
        }
        let (month, report) = month_and_report(&harness);
        assert_eq!((month.as_str(), report.as_str()), expected);
    }

    #[test]
    fn a_month_can_be_picked_from_the_list() {
        let dir = TempDir::unique("gui_month");
        let mut harness = harness(month_model(&dir));
        let combo = egui::accesskit::Role::ComboBox;
        assert!(harness.query_by_role(combo).is_some(), "no list of months");
        harness.get_by_role(combo).click();
        harness.run_steps(3);
        harness.get_by_label("Oktober 2026").click();
        harness.run_steps(3);
        let (month, report) = month_and_report(&harness);
        assert_eq!((month.as_str(), report.as_str()), OCTOBER);
    }

    #[rstest]
    #[case("202301", Some(false), Some(true))]
    #[case("202611", Some(true), Some(true))]
    #[case("202612", Some(true), Some(false))]
    fn the_arrows_end_at_the_first_supported_and_the_current_month(
        #[case] month: &str,
        #[case] previous: Option<bool>,
        #[case] next: Option<bool>,
    ) {
        let mut model = Model::for_month("202611".into());
        model.set_month(month.into());
        let harness = harness(model);
        assert_eq!(
            (
                button_enabled(&harness, "Vorheriger Monat"),
                button_enabled(&harness, "Nächster Monat")
            ),
            (previous, next)
        );
    }

    #[rstest]
    #[case("/a/intermediate_202610_x.xlsx", true)]
    #[case("/a/intermediate_202611_x.xlsx", false)]
    fn an_intermediate_file_of_another_month_is_pointed_out(
        #[case] path: &str,
        #[case] expected: bool,
    ) {
        let mut model = Model::for_month("202611".into());
        model.intermediate = path.into();
        let mut harness = harness(model);
        let button = |h: &Harness<'static, State>| h.get_by_label("Berichte exportieren").rect();
        let before = button(&harness);
        let warning = "Achtung: Zwischendatei vom Oktober 2026";
        assert_eq!(harness.query_by_label(warning).is_some(), expected);
        harness.state_mut().0.intermediate.clear();
        harness.run_steps(2);
        assert!(harness.query_by_label(warning).is_none());
        assert_eq!(button(&harness), before, "the layout must not jump");
    }
}
