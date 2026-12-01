use std::error::Error;
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, TryRecvError, channel};

use chrono::Local;
use eframe::egui;
use rfd::AsyncFileDialog;

use crate::gui::model::{Command, Field, LogEntry, Model, previous_month};
use crate::ts_now;

mod model;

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

struct App {
    model: Model,
    dialog: Option<(Field, Receiver<Option<PathBuf>>)>,
}

impl App {
    fn new() -> Self {
        Self {
            model: Model::for_month(previous_month(Local::now().date_naive())),
            dialog: None,
        }
    }

    /// Opens the dialog for `field`. It is created on the main thread, as macOS requires,
    /// but awaited on another one to keep the window responsive.
    fn open_dialog(&mut self, field: Field, ctx: &egui::Context, frame: &eframe::Frame) {
        let mut dialog = AsyncFileDialog::new().set_parent(frame);
        if !self.model.output_dir.trim().is_empty() {
            dialog = dialog.set_directory(self.model.output_dir.trim());
        }
        dialog = match field {
            Field::SalesReport | Field::TransactionReport => {
                dialog.add_filter("CSV", &["csv", "CSV"])
            }
            Field::Intermediate => dialog.add_filter("Excel", &["xlsx"]),
            Field::OutputDir => dialog,
        };
        let (sender, receiver) = channel();
        self.dialog = Some((field, receiver));
        let ctx = ctx.clone();
        let future: std::pin::Pin<Box<dyn Future<Output = Option<rfd::FileHandle>> + Send>> =
            if field == Field::OutputDir {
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
        path_row(ui, model, Field::OutputDir, &mut requested);
        ui.separator();
        ui.heading("1. Vorbereiten");
        ui.horizontal(|ui| {
            let label = row_label(ui, "Monat (JJJJMM)");
            ui.add(egui::TextEdit::singleline(&mut model.month).desired_width(80.0))
                .labelled_by(label.id);
        });
        path_row(ui, model, Field::SalesReport, &mut requested);
        path_row(ui, model, Field::TransactionReport, &mut requested);
        if ui.button("Zwischendatei erstellen").clicked() {
            command = Some(Command::Prepare);
        }
        ui.separator();
        ui.heading("2. Exportieren");
        path_row(ui, model, Field::Intermediate, &mut requested);
        if ui.button("Berichte exportieren").clicked() {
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
        Field::OutputDir => "Zielordner",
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

fn path_row(ui: &mut egui::Ui, model: &mut Model, field: Field, requested: &mut Option<Field>) {
    let name = label_of(field);
    ui.horizontal(|ui| {
        let label = row_label(ui, name);
        let width = (ui.available_width() - 110.0).max(100.0);
        ui.add(egui::TextEdit::singleline(model.path_mut(field)).desired_width(width))
            .labelled_by(label.id);
        let button = ui.button("Auswählen…");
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
    use egui_kittest::kittest::Queryable;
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
        model.output_dir = dir.0.display().to_string();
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
    #[case("Zielordner auswählen", Field::OutputDir)]
    fn a_path_can_be_requested(#[case] label: &str, #[case] expected: Field) {
        let mut harness = harness(Model::default());
        let found = harness.query_by_label(label).is_some();
        assert!(found, "no button {label}");
        harness.get_by_label(label).click();
        harness.run_steps(2);
        assert_eq!(harness.state().1, Some(expected));
    }
}
