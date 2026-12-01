use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::gui::window::WindowSize;
use serde::{Deserialize, Serialize};

/// What is remembered from one start of the window to the next.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settings {
    pub work_dir: Option<String>,
    pub window: Option<WindowSize>,
    pub selection: Option<Selection>,
    pub export: Option<LastExport>,
}

/// The reports written by the last export, by their names.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LastExport {
    pub month: String,
    pub reports: BTreeMap<String, String>,
}

/// The reports in use once the user has selected at least one of them explicitly.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    pub month: String,
    pub sales_report: Option<String>,
    pub transaction_report: Option<String>,
}

/// Loads the settings from `path`, the defaults if there is no such file yet.
pub fn load(path: &Path) -> Result<Settings, String> {
    let error =
        |reason: String| format!("Einstellungen nicht lesbar ({}): {reason}", path.display());
    match std::fs::read_to_string(path) {
        Ok(text) => toml::from_str(&text).map_err(|e| error(e.to_string())),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Settings::default()),
        Err(e) => Err(error(e.to_string())),
    }
}

/// Replaces the file at `path` as a whole, so that an interrupted write leaves the old one intact.
pub fn save(path: &Path, settings: &Settings) -> Result<(), String> {
    let error = |reason: String| {
        format!(
            "Einstellungen nicht gespeichert ({}): {reason}",
            path.display()
        )
    };
    let text = toml::to_string(settings).map_err(|e| error(e.to_string()))?;
    let temporary = path.with_extension("toml.tmp");
    path.parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| std::fs::write(&temporary, text))
        .and_then(|()| std::fs::rename(&temporary, path))
        .map_err(|e| error(e.to_string()))
}

/// The location of the settings according to the conventions of the platform.
pub fn default_path() -> Option<PathBuf> {
    Some(dirs::config_dir()?.join("lola-sumup").join("settings.toml"))
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use crate::test_utils::TempDir;

    use super::*;

    #[test]
    fn settings_survive_saving_and_loading() {
        let dir = TempDir::unique("settings");
        let path = dir.0.join("new/dir/settings.toml");
        for work_dir in ["/a/b", "/mit \"Anführung\"/ü"] {
            let settings = Settings {
                work_dir: Some(work_dir.into()),
                ..Settings::default()
            };
            assert_eq!(save(&path, &settings), Ok(()));
            assert_eq!(load(&path), Ok(settings));
        }
        let files = std::fs::read_dir(dir.0.join("new/dir")).expect("should list");
        assert_eq!(files.count(), 1, "no temporary file may remain");
    }

    #[test]
    fn the_file_is_toml() {
        let dir = TempDir::unique("settings");
        let path = dir.0.join("settings.toml");
        let settings = Settings {
            work_dir: Some("/a/b".into()),
            ..Settings::default()
        };
        assert_eq!(save(&path, &settings), Ok(()));
        assert_eq!(
            std::fs::read_to_string(&path).unwrap_or_default(),
            "work_dir = \"/a/b\"\n"
        );
    }

    #[test]
    fn a_missing_file_yields_the_defaults() {
        assert_eq!(load(Path::new("/no/such/file")), Ok(Settings::default()));
    }

    #[test]
    fn a_corrupt_file_is_an_error() {
        let dir = TempDir::unique("settings");
        let path = dir.0.join("settings.toml");
        std::fs::write(&path, "work_dir = [").expect("should write");
        let message = load(&path).err().unwrap_or_default();
        assert!(
            message.starts_with("Einstellungen nicht lesbar"),
            "was: {message}"
        );
    }

    #[test]
    fn the_default_path_is_specific_to_the_program() {
        assert!(default_path().is_some_and(|path| path.ends_with("lola-sumup/settings.toml")));
    }

    #[test]
    fn a_file_without_selection_can_be_loaded_and_one_with_it_survives() {
        let dir = TempDir::unique("settings");
        let path = dir.0.join("settings.toml");
        std::fs::write(&path, "work_dir = \"/a/b\"\n").expect("should write");
        let mut settings = load(&path).unwrap_or_default();
        assert_eq!(settings.work_dir.as_deref(), Some("/a/b"));
        settings.selection = Some(Selection {
            month: "202611".into(),
            sales_report: Some("/a/b/s.csv".into()),
            transaction_report: None,
        });
        assert_eq!(save(&path, &settings), Ok(()));
        assert_eq!(load(&path), Ok(settings));
    }
}
