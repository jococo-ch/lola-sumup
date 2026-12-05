#![warn(clippy::pedantic)]

use std::env;
use std::error::Error;
use std::path::PathBuf;

use chrono::Local;
use clap::{Parser, Subcommand};

use crate::export::export;
use crate::prepare::prepare;

mod excel;
mod export;
mod gui;
mod prepare;
mod report_log;

#[cfg(test)]
mod test_fixtures;
#[cfg(test)]
mod test_utils;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
#[command(propagate_version = true)]
#[command(after_help = "Without a command, a window is opened to run both steps.")]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Prepares an enriched intermediate file from the original `SumUp` sales report CSV and transaction report CSV.
    Prepare {
        /// the month for which transactions are to be processed (`<yyyymm>`, e.g. 202305)
        #[arg(value_parser = month_in_range)]
        month: String,

        /// the sales-report to process
        #[arg(short, long)]
        sales_report: PathBuf,

        /// the transaction-report to process
        #[arg(short, long)]
        transaction_report: PathBuf,

        /// the directory to write to, defaults to the current directory
        #[arg(short, long)]
        output_dir: Option<PathBuf>,
    },
    /// Consumes the (potentially redacted) intermediate file and exports to different special purpose Excel files.
    Export {
        /// the intermediate file to process
        intermediate_file: PathBuf,

        /// the directory to write to, defaults to the current directory
        #[arg(short, long)]
        output_dir: Option<PathBuf>,
    },
}

fn main() -> Result<(), Box<dyn Error>> {
    configure_the_environment();
    let cli = Cli::parse();
    let ts = &ts_now();
    match &cli.command {
        None => {
            configure_the_gui_environment();
            gui::run()
        }
        Some(Commands::Prepare {
            month,
            sales_report,
            transaction_report,
            output_dir,
        }) => prepare(
            sales_report,
            transaction_report,
            &output_dir
                .clone()
                .unwrap_or_default()
                .join(intermediate_file(month, ts)),
            month,
            &mut |message| println!("{message}"),
        ),
        Some(Commands::Export {
            intermediate_file,
            output_dir,
        }) => {
            let file_name = intermediate_file.as_os_str().to_str();
            let month = derive_month_from_intermediate(file_name)?;
            export(
                intermediate_file,
                &output_dir.clone().unwrap_or_default(),
                &month,
                ts,
                &mut |message| println!("{message}"),
            )
            .map(|_| ())
        }
    }
}

pub fn configure_the_environment() {
    unsafe {
        env::set_var("POLARS_FMT_TABLE_ROUNDED_CORNERS", "1");
        env::set_var("POLARS_FMT_MAX_COLS", "70");
        env::set_var("POLARS_FMT_MAX_ROWS", "100");
        env::set_var("POLARS_FMT_STR_LEN", "50");
    };
}

/// Keeps the tables of the log from being squeezed, as the window scrolls horizontally.
fn configure_the_gui_environment() {
    unsafe {
        env::set_var("POLARS_TABLE_WIDTH", "400");
    };
}

/// Returns the current timestamp in format `<yyyymmdd_HHMMSS>`.
fn ts_now() -> String {
    Local::now().format("%Y%m%d_%H%M%S").to_string()
}

/// Ensures the validity of the value of the month parameter.
fn month_in_range(input: &str) -> Result<String, String> {
    if input.len() != 6 || input.parse::<i32>().is_err() {
        Err("month must conform with pattern <yyyymm>.".into())
    } else {
        let year = &input[..=3].parse::<i32>().expect("must pass");
        let month_string = &input[4..=5];
        let month = &month_string.parse::<i32>().expect("must pass");
        let valid_years = 2023..=2100;
        let valid_months = 1..=12;
        if !valid_years.contains(year) {
            Err(format!(
                "Unsupported year '{year}' - only years 2023 to 2100 are supported."
            ))
        } else if !valid_months.contains(month) {
            Err(format!("Incorrect month: {month_string}."))
        } else {
            Ok(input.into())
        }
    }
}

/// Provides path for the intermediate file (`intermediate_<yyyymm>_<yyyymmdd_HHMMSS>.xlsx`)
/// with `<yyyymm>` standing for the month being processed and
/// `<yyyymmdd_HHMMSS>` representing the execution timestamp.
fn intermediate_file(month: &str, ts: &str) -> PathBuf {
    PathBuf::from(format!("intermediate_{month}_{ts}.xlsx"))
}

/// Derives the month from the intermediate filename (e.g. `intermediate_<yyyymm>.xlsx` -> `<yyyymm>`)
fn derive_month_from_intermediate(file: Option<&str>) -> Result<String, String> {
    derive_month_from(file, "intermediate", "xlsx")
}

/// Derives the month from the account filename (e.g. `konten_<yyyymm>.xls` -> `<yyyymm>`)
/// # Errors
/// Will return `Err` if `file` does not provide the information on the month.
pub fn derive_month_from_accounts(file: Option<&str>, extension: &str) -> Result<String, String> {
    derive_month_from(file, "konten", extension)
}

/// Derive the month from the file starting with specified prefix
fn derive_month_from(file: Option<&str>, prefix: &str, extension: &str) -> Result<String, String> {
    let min = format!("{prefix}_yyyymm.{extension}");
    let underscore_index = min.find('_').unwrap();
    let static_part = &min[0..=underscore_index];
    let Some(filename) = file
        .map(std::path::Path::new)
        .and_then(std::path::Path::file_name)
        .and_then(std::ffi::OsStr::to_str)
    else {
        return Err("Unable to derive filename for intermediate file.".into());
    };
    if filename.len() < min.len() {
        Err(format!(
            "Filename '{filename}' should have at least {} characters ({min}), but has only {}.",
            min.len(),
            filename.len()
        ))
    } else if !filename.starts_with(static_part) {
        Err(format!("Filename must start with '{static_part}'."))
    } else {
        let path = std::path::Path::new(filename);
        if path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case(extension))
        {
            let start_index = underscore_index + 1;
            let end_index = start_index + 5;
            filename
                .get(start_index..=end_index)
                .map(Into::into)
                .ok_or_else(|| {
                    format!("Filename must contain the month (yyyymm) after '{static_part}'.")
                })
        } else {
            Err(format!("Filename must have extension .{extension}.").to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::error::ErrorKind;
    use pretty_assertions::assert_eq;
    use rstest::rstest;

    use super::*;

    #[test]
    fn verify_cli() {
        use ::clap::CommandFactory;
        Cli::command().debug_assert();
    }

    fn parsed(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once(&"lola-sumup").chain(args))
    }

    #[test]
    fn without_a_command_the_window_is_requested() {
        assert!(parsed(&[]).is_ok_and(|cli| cli.command.is_none()));
    }

    #[rstest]
    #[case::prepare(&["prepare", "202611", "-s", "s.csv", "-t", "t.csv"])]
    #[case::export(&["export", "intermediate_202611.xlsx"])]
    fn a_command_does_not_request_the_window(#[case] args: &[&str]) {
        assert!(parsed(args).is_ok_and(|cli| cli.command.is_some()));
    }

    #[rstest]
    #[case::typo(&["prepar"], ErrorKind::InvalidSubcommand)]
    #[case::removed(&["gui"], ErrorKind::InvalidSubcommand)]
    #[case::unknown_option(&["--foo"], ErrorKind::UnknownArgument)]
    #[case::empty(&[""], ErrorKind::InvalidSubcommand)]
    #[case::help(&["--help"], ErrorKind::DisplayHelp)]
    #[case::version(&["--version"], ErrorKind::DisplayVersion)]
    #[case::incomplete(&["prepare"], ErrorKind::MissingRequiredArgument)]
    fn anything_else_does_not_open_the_window(#[case] args: &[&str], #[case] expected: ErrorKind) {
        assert_eq!(parsed(args).err().map(|e| e.kind()), Some(expected));
    }

    #[test]
    fn the_help_mentions_the_window() {
        let help = parsed(&["--help"]).err().map(|e| e.to_string());
        assert!(
            help.unwrap_or_default()
                .contains("Without a command, a window is opened")
        );
    }

    #[test]
    fn test_ts_new() {
        let ts = ts_now();
        println!("timestamp: {ts}");
        assert!(&ts[..8].parse::<i64>().is_ok());
        assert_eq!("_", &ts[8..9]);
        assert!(&ts[9..].parse::<i64>().is_ok());
    }

    #[rstest]
    #[case("202301", "202301")]
    #[case("202412", "202412")]
    #[case("20231", "month must conform with pattern <yyyymm>.")]
    #[case("2023110", "month must conform with pattern <yyyymm>.")]
    #[case("202x11", "month must conform with pattern <yyyymm>.")]
    #[case(
        "202012",
        "Unsupported year '2020' - only years 2023 to 2100 are supported."
    )]
    #[case("202300", "Incorrect month: 00.")]
    #[case("202313", "Incorrect month: 13.")]
    fn test_month_in_range(#[case] input: String, #[case] expected: String) {
        let result = month_in_range(input.as_str());
        match result {
            Ok(month) => assert_eq!(month, expected),
            Err(msg) => assert_eq!(msg, expected),
        }
    }

    #[rstest]
    #[case(Some("intermediate_202303.xlsx"), "202303")]
    #[case(Some("intermediate_202312_mod.xlsx"), "202312")]
    #[case(Some("/some/dir/intermediate_202312_mod.xlsx"), "202312")]
    #[case(Some("./intermediate_202312.xlsx"), "202312")]
    #[case(
        Some("/some/directory/abc_202312.xlsx"),
        "Filename 'abc_202312.xlsx' should have at least 24 characters (intermediate_yyyymm.xlsx), but has only 15."
    )]
    #[case(
        Some("intermediate_20230ä.xlsx"),
        "Filename must contain the month (yyyymm) after 'intermediate_'."
    )]
    #[case(None, "Unable to derive filename for intermediate file.")]
    #[case(
        Some("intermediat_202303.xlsx"),
        "Filename 'intermediat_202303.xlsx' should have at least 24 characters (intermediate_yyyymm.xlsx), but has only 23."
    )]
    #[case(
        Some("abcdefghijkl_202303.xlsx"),
        "Filename must start with 'intermediate_'."
    )]
    #[case(
        Some("intermediate_202303_.xls"),
        "Filename must have extension .xlsx."
    )]
    #[case(
        Some("intermediate_202303aaaaa"),
        "Filename must have extension .xlsx."
    )]
    fn test_derive_month_from_intermediate(#[case] input: Option<&str>, #[case] expected: String) {
        let result = derive_month_from_intermediate(input);
        match result {
            Ok(month) => assert_eq!(month, expected),
            Err(msg) => assert_eq!(msg, expected),
        }
    }

    #[rstest]
    #[case(Some("konten_202409.xlsx"), "xlsx", "202409")]
    #[case(Some("konten_202410_20241113090027.xlsx"), "xlsx", "202410")]
    #[case(Some("konten_202410.xls"), "xls", "202410")]
    fn test_derive_month_from_accounts(
        #[case] input: Option<&str>,
        #[case] extension: &str,
        #[case] expected: String,
    ) {
        let result = derive_month_from_accounts(input, extension);
        match result {
            Ok(month) => assert_eq!(month, expected),
            Err(msg) => assert_eq!(msg, expected),
        }
    }
}
