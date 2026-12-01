use std::path::{Path, PathBuf};
use std::time::SystemTime;

use chrono::NaiveDate;

/// Finds the most recently modified sales report in `dir` covering days of `month` (`<yyyymm>`) only.
pub fn newest_sales_report(dir: &Path, month: &str) -> Option<PathBuf> {
    newest(dir, "csv", |name| {
        let name = name.to_lowercase();
        let rest = name.strip_prefix("verkaufsbericht-")?;
        let (from, rest) = rest.split_once('_')?;
        Some(covers(month, "%Y-%m-%d", from, rest.get(..10)?))
    })
}

/// Finds the most recently modified transaction report in `dir` covering days of `month` (`<yyyymm>`) only.
pub fn newest_transaction_report(dir: &Path, month: &str) -> Option<PathBuf> {
    newest(dir, "csv", |name| {
        let name = name.to_lowercase();
        let (from, rest) = name.split_once('-')?;
        let (to, rest) = rest.split_once('-')?;
        Some(rest.contains("transactions-report") && covers(month, "%Y%m%d", from, to))
    })
}

fn covers(month: &str, format: &str, from: &str, to: &str) -> bool {
    [from, to].iter().all(|date| {
        NaiveDate::parse_from_str(date, format)
            .is_ok_and(|date| date.format("%Y%m").to_string() == month)
    })
}

/// Finds the most recently modified intermediate file of `month` (`<yyyymm>`) in `dir`.
/// The case matters, as it does for the export.
pub fn newest_intermediate(dir: &Path, month: &str) -> Option<PathBuf> {
    let prefix = format!("intermediate_{month}");
    newest(dir, "xlsx", |name| {
        let rest = name.strip_prefix(&prefix)?;
        Some(!rest.starts_with(|c: char| c.is_ascii_digit()))
    })
}

/// Finds the most recently modified file with the `extension` in `dir` whose name `matches`.
fn newest(dir: &Path, extension: &str, matches: impl Fn(&str) -> Option<bool>) -> Option<PathBuf> {
    std::fs::read_dir(dir)
        .ok()?
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            let name = path.file_name()?.to_str()?;
            let has_extension = path.extension()?.eq_ignore_ascii_case(extension);
            let wanted = has_extension && matches(name) == Some(true);
            let metadata = wanted.then(|| path.metadata().ok()).flatten()?;
            let modified = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            metadata.is_file().then_some((modified, path))
        })
        .max()
        .map(|(_, path)| path)
}

#[cfg(test)]
mod tests {
    use std::fs::File;
    use std::time::{Duration, SystemTime};

    use pretty_assertions::assert_eq;
    use rstest::rstest;

    use crate::test_utils::TempDir;

    use super::*;

    /// Creates the `files`, each one older by a minute than the one before.
    fn create(dir: &Path, files: &[&str]) {
        let mut time = SystemTime::now();
        for name in files {
            let file = File::create(dir.join(name)).expect("should create the file");
            file.set_modified(time).expect("should set the time");
            time -= Duration::from_mins(1);
        }
    }

    const SALES: &str = "Verkaufsbericht-2026-11-01_2026-11-30.csv";
    const SALES_COPY: &str = "Verkaufsbericht-2026-11-01_2026-11-30 (1).csv";
    const TRX: &str = "20261101-20261130-MABC1234-transactions-report.csv";
    const TRX_COPY: &str = "20261101-20261130-MABC1234-transactions-report-new.csv";

    #[rstest]
    #[case::none(&[], None, None)]
    #[case::both(&[SALES, TRX], Some(SALES), Some(TRX))]
    #[case::newest_first(&[SALES_COPY, SALES, TRX_COPY, TRX], Some(SALES_COPY), Some(TRX_COPY))]
    #[case::newest_last_by_name(&[SALES, SALES_COPY, TRX, TRX_COPY], Some(SALES), Some(TRX))]
    #[case::other_month(&["Verkaufsbericht-2026-10-01_2026-10-31.csv", "20261001-20261031-M-transactions-report.csv"], None, None)]
    #[case::other_month_newer(&["Verkaufsbericht-2026-12-01_2026-12-31.csv", SALES, "20261201-20261231-M-transactions-report.csv", TRX], Some(SALES), Some(TRX))]
    #[case::several_months(&["Verkaufsbericht-2026-11-01_2026-12-31.csv", "20261001-20261130-M-transactions-report.csv"], None, None)]
    #[case::other_files(&["Verkaufsbericht-2026-11-01_2026-11-30.xlsx", ".~lock.20261101-20261130-M-transactions-report.csv#", "20261101-20261130-M-other.csv", "Verkaufsbericht-ä2026-11.csv", "2026110ä-20261130-transactions-report.csv"], None, None)]
    #[case::upper_case_extension(&["Verkaufsbericht-2026-11-01_2026-11-30.CSV"], Some("Verkaufsbericht-2026-11-01_2026-11-30.CSV"), None)]
    fn newest_reports_of_the_month_are_found(
        #[case] files: &[&str],
        #[case] sales: Option<&str>,
        #[case] trx: Option<&str>,
    ) {
        let dir = TempDir::unique("inputs");
        create(&dir.0, files);
        assert_eq!(
            (
                newest_sales_report(&dir.0, "202611"),
                newest_transaction_report(&dir.0, "202611")
            ),
            (sales.map(|n| dir.0.join(n)), trx.map(|n| dir.0.join(n)))
        );
    }

    #[test]
    fn directories_are_ignored() {
        let dir = TempDir::unique("inputs");
        std::fs::create_dir(dir.0.join(SALES)).expect("should create the directory");
        assert_eq!(newest_sales_report(&dir.0, "202611"), None);
    }

    #[rstest]
    #[case::newest(&["intermediate_202611_20261201_1.xlsx", "intermediate_202611_20261202_1.xlsx"], Some("intermediate_202611_20261201_1.xlsx"))]
    #[case::edited_copy(&["intermediate_202611_1_mod.xlsx", "intermediate_202611_1.xlsx"], Some("intermediate_202611_1_mod.xlsx"))]
    #[case::without_timestamp(&["intermediate_202611.xlsx"], Some("intermediate_202611.xlsx"))]
    #[case::other_month(&["intermediate_202610_1.xlsx"], None)]
    #[case::longer_number(&["intermediate_2026110_1.xlsx"], None)]
    #[case::other_files(&["~$intermediate_202611_1.xlsx", ".~lock.intermediate_202611_1.xlsx#", "intermediate_202611_1.csv", "details_202611_1.xlsx"], None)]
    #[case::not_accepted_by_the_export(&["Intermediate_202611_1.xlsx"], None)]
    fn newest_intermediate_file_of_the_month_is_found(
        #[case] files: &[&str],
        #[case] expected: Option<&str>,
    ) {
        let dir = TempDir::unique("inputs");
        create(&dir.0, files);
        assert_eq!(
            newest_intermediate(&dir.0, "202611"),
            expected.map(|n| dir.0.join(n))
        );
    }
}
