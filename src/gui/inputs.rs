use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use chrono::{DateTime, Local, NaiveDate, NaiveDateTime, Timelike};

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

const REPORTS: [&str; 5] = [
    "mittagstisch",
    "belegskontrolle",
    "accounting",
    "banana",
    "details",
];

/// Finds the reports of the newest export of `month` (`<yyyymm>`) in `dir`, by their names.
/// The exports are told apart by the timestamp in the file names, as reports of different ones must not be mixed.
pub fn newest_export(dir: &Path, month: &str) -> BTreeMap<String, PathBuf> {
    let mut exports: BTreeMap<String, BTreeMap<String, PathBuf>> = BTreeMap::new();
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let path = entry.path();
        if let Some((report, timestamp)) = report_and_timestamp(&path, month)
            && path.is_file()
        {
            exports.entry(timestamp).or_default().insert(report, path);
        }
    }
    exports
        .pop_last()
        .map(|(_, reports)| reports)
        .unwrap_or_default()
}

/// Splits a name like `banana_202611_20261201_215628.xlsx` into the report and the digits of the timestamp.
fn report_and_timestamp(path: &Path, month: &str) -> Option<(String, String)> {
    let name = path.file_name()?.to_str()?.strip_suffix(".xlsx")?;
    let (report, rest) = name.split_once('_')?;
    let timestamp = rest
        .strip_prefix(month)?
        .strip_prefix('_')?
        .replacen('_', "", 1);
    let is_timestamp = timestamp.len() == 14 && timestamp.bytes().all(|b| b.is_ascii_digit());
    (REPORTS.contains(&report) && is_timestamp).then(|| (report.to_string(), timestamp))
}

/// The local time an export was written: the timestamp in its name, else the time it was last modified.
pub fn export_time(path: &Path) -> Option<NaiveDateTime> {
    let name = path.file_stem()?.to_str()?;
    let digits = |length: usize| {
        let (rest, timestamp) = name.split_at_checked(name.len().checked_sub(length)?)?;
        rest.ends_with('_').then(|| timestamp.replacen('_', "", 1))
    };
    let timestamp = [15, 14]
        .into_iter()
        .filter_map(digits)
        .find(|digits| digits.len() == 14 && digits.bytes().all(|b| b.is_ascii_digit()));
    match timestamp {
        Some(timestamp) => NaiveDateTime::parse_from_str(&timestamp, "%Y%m%d%H%M%S").ok(),
        None => modified_time(path),
    }
}

/// The local time the file at `path` was last modified, to the second.
pub fn modified_time(path: &Path) -> Option<NaiveDateTime> {
    let modified: DateTime<Local> = path.metadata().ok()?.modified().ok()?.into();
    modified.naive_local().with_nanosecond(0)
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

    #[rstest]
    #[case::timestamp("banana_202611_20261201_215628.xlsx", Some("2026-12-01 21:56:28"))]
    #[case::former_format("banana_202611_20261201215628.xlsx", Some("2026-12-01 21:56:28"))]
    #[case::no_timestamp("banana_202611_mine.xlsx", None)]
    #[case::incomplete_timestamp("banana_202611_1201_215628.xlsx", None)]
    fn the_time_of_an_export_is_taken_from_its_name_else_from_the_file(
        #[case] name: &str,
        #[case] expected: Option<&str>,
    ) {
        let dir = TempDir::unique("inputs");
        let path = dir.0.join(name);
        File::create(&path).expect("should create the file");
        let expected = expected.map_or_else(
            || modified_time(&path),
            |time| NaiveDateTime::parse_from_str(time, "%Y-%m-%d %H:%M:%S").ok(),
        );
        assert!(expected.is_some());
        assert_eq!(export_time(&path), expected);
    }

    #[rstest]
    #[case::none(&[], &[])]
    #[case::one_run(&["banana_202611_20261201_100000.xlsx", "details_202611_20261201_100000.xlsx"], &["banana_202611_20261201_100000.xlsx", "details_202611_20261201_100000.xlsx"])]
    #[case::runs_are_not_mixed(&["banana_202611_20261201_100000.xlsx", "details_202611_20261201_100000.xlsx", "details_202611_20261201_100001.xlsx"], &["details_202611_20261201_100001.xlsx"])]
    #[case::time_in_name_counts(&["details_202611_20261201_100000.xlsx", "details_202611_20261202_090000.xlsx"], &["details_202611_20261202_090000.xlsx"])]
    #[case::former_format(&["details_202611_20261201100000.xlsx"], &["details_202611_20261201100000.xlsx"])]
    #[case::former_format_is_older(&["details_202611_20261201100000.xlsx", "details_202611_20261201_100001.xlsx"], &["details_202611_20261201_100001.xlsx"])]
    #[case::incomplete_timestamp(&["details_202611_99999999.xlsx", "details_202611_20261201_100000.xlsx"], &["details_202611_20261201_100000.xlsx"])]
    #[case::other_month(&["details_202610_20261201_100000.xlsx"], &[])]
    #[case::other_files(&["summary_202611_20261201_100000.xlsx", "intermediate_202611_20261201_100000.xlsx", "details_202611_20261201_100000.csv", "details_202611_20261201_100000_mod.xlsx", "~$details_202611_20261201_100000.xlsx", "details_202611_x.xlsx", "details.xlsx", "details_202611_2026120ä_100000.xlsx"], &[])]
    fn the_newest_export_of_the_month_is_found(#[case] files: &[&str], #[case] expected: &[&str]) {
        let dir = TempDir::unique("inputs");
        create(&dir.0, files);
        let expected: BTreeMap<String, PathBuf> = expected
            .iter()
            .filter_map(|name| Some((name.split_once('_')?.0.to_string(), dir.0.join(name))))
            .collect();
        assert_eq!(newest_export(&dir.0, "202611"), expected);
    }
}
