use std::error::Error;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, TryRecvError, channel};

use chrono::Local;
use eframe::egui;
use rfd::AsyncFileDialog;

use crate::gui::model::{Command, Field, LogEntry, Model, previous_month};
use crate::ts_now;

mod inputs;
mod model;
mod settings;

/// Opens the window and blocks until the user closes it.
pub fn run() -> Result<(), Box<dyn Error>> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([900.0, 680.0])
            .with_min_inner_size([560.0, 420.0]),
        ..Default::default()
    };
    eframe::run_native(
        concat!("LoLa SumUp ", env!("CARGO_PKG_VERSION")),
        options,
        Box::new(|cc| {
            cc.egui_ctx.set_zoom_factor(1.15);
            Ok(Box::new(App::new()))
        }),
    )
    .map_err(|e| format!("Das Fenster konnte nicht geöffnet werden: {e}").into())
}

const SELECT_BUTTON: egui::Vec2 = egui::vec2(96.0, 20.0);

struct App {
    model: Model,
    dialog: Option<(Field, Receiver<Option<PathBuf>>)>,
}

impl App {
    fn new() -> Self {
        Self {
            model: Model::restore(
                previous_month(Local::now().date_naive()),
                settings::default_path(),
            ),
            dialog: None,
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
        let enabled = self.dialog.is_none();
        let requested = egui::CentralPanel::default()
            .show(ui, |ui| {
                ui.add_enabled_ui(enabled, |ui| show_form(ui, &mut self.model))
                    .inner
            })
            .inner;
        if let Some(field) = requested {
            self.open_dialog(field, ui.ctx(), frame);
        }
    }
}

/// Shows the form, returning the field the user wants to select a path for.
fn show_form(ui: &mut egui::Ui, model: &mut Model) -> Option<Field> {
    let mut requested = None;
    let mut command = None;
    let idle = !model.is_running();

    ui.add_enabled_ui(idle, |ui| {
        path_row(ui, model, Field::WorkDir, &mut requested);
        ui.separator();
        ui.heading("1. Vorbereiten");
        ui.horizontal(|ui| {
            let label = row_label(ui, "Monat (JJJJMM)");
            let edit = ui
                .add(egui::TextEdit::singleline(&mut model.month).desired_width(80.0))
                .labelled_by(label.id);
            if edit.changed() {
                model.month_edited();
            }
        });
        path_row(ui, model, Field::SalesReport, &mut requested);
        path_row(ui, model, Field::TransactionReport, &mut requested);
        if action_button(ui, "Zwischendatei erstellen").clicked() {
            command = Some(Command::Prepare);
        }
        ui.separator();
        ui.heading("2. Exportieren");
        path_row(ui, model, Field::Intermediate, &mut requested);
        if action_button(ui, "Berichte exportieren").clicked() {
            command = Some(Command::Export);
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

fn action_button(ui: &mut egui::Ui, text: &str) -> egui::Response {
    let size = egui::vec2(ui.available_width(), SELECT_BUTTON.y);
    let layout = egui::Layout::right_to_left(egui::Align::Center);
    ui.allocate_ui_with_layout(size, layout, |ui| ui.button(text))
        .inner
}

fn path_row(ui: &mut egui::Ui, model: &mut Model, field: Field, requested: &mut Option<Field>) {
    let name = label_of(field);
    let is_report = matches!(field, Field::SalesReport | Field::TransactionReport);
    let hint = if is_report && !model.work_dir.trim().is_empty() {
        "keine passende Datei im Arbeitsordner gefunden"
    } else {
        ""
    };
    ui.horizontal(|ui| {
        let label = row_label(ui, name);
        let width = ui.available_width() - SELECT_BUTTON.x - ui.spacing().item_spacing.x;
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
        let button = ui.add_sized(SELECT_BUTTON, egui::Button::new("Auswählen…"));
        button.widget_info(|| {
            egui::WidgetInfo::labeled(
                egui::Role::Button,
                ui.is_enabled(),
                format!("{name} auswählen"),
            )
        });
        if button.clicked() {
            *requested = Some(field);
        }
    });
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

    use crate::test_fixtures::write_sample_reports;
    use crate::test_utils::TempDir;

    use super::*;

    type State = (Model, Option<Field>);

    fn harness(model: Model) -> Harness<'static, State> {
        Harness::builder().with_size([820.0, 640.0]).build_ui_state(
            |ui, state: &mut State| {
                state.0.poll();
                if let Some(field) = show_form(ui, &mut state.0) {
                    state.1 = Some(field);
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
        assert_eq!(harness.state().1, Some(expected));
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
    fn typed_work_dir_and_month_fill_in_the_reports() {
        let dir = TempDir::unique("gui_typed");
        let report = dir.0.join("Verkaufsbericht-2026-11-01_2026-11-30.csv");
        std::fs::write(&report, "").expect("should write the report");
        let mut harness = harness(Model::for_month("20261".into()));

        type_into(&mut harness, "Arbeitsordner", &dir.0.display().to_string());
        harness.key_press(egui::Key::Enter);
        harness.run_steps(2);
        assert_eq!(harness.state().0.sales_report, "");

        type_into(&mut harness, "Monat (JJJJMM)", "1");
        assert_eq!(harness.state().0.month, "202611");
        assert_eq!(harness.state().0.sales_report, report.display().to_string());

        harness.state_mut().0.work_dir.clear();
        harness.state_mut().0.sales_report.clear();
        type_into(
            &mut harness,
            "Arbeitsordner",
            &format!("{}/.", dir.0.display()),
        );
        harness.key_press(egui::Key::Enter);
        harness.run_steps(2);
        assert!(harness.state().0.sales_report.ends_with("2026-11-30.csv"));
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
        ]
        .map(|label| harness.get_by_label(label).rect().right());
        let margin = width - right_edges[0];
        assert!((0.0..=10.0).contains(&margin), "margin: {margin}");
        assert!(
            right_edges.iter().all(|x| (x - right_edges[0]).abs() < 1.0),
            "{right_edges:?}"
        );
    }
}
