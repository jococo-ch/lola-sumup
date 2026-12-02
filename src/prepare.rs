use std::error::Error;
use std::fmt::{Debug, Display, Formatter};
use std::path::Path;

use polars::datatypes::DataType;
use polars::frame::DataFrame;
use polars::io::SerReader;
use polars::prelude::*;
use polars::series::Series;
use polars_excel_writer::PolarsExcelWriter;
use serde::{Deserialize, Serialize};
use strum_macros::{Display, EnumIter, EnumString};

use crate::report_log::{first_empty_sheet, per_sheet_phrase, sheets_phrase};

/// Processes the sumup input files (sales-report and transaction report) to produce an intermediate file.
/// Some derived fields are prepared based on heuristics in a best-effort approach (Topic, Owner, Purpose).
/// The user may optionally redact those where the heuristics are not sufficient.
/// The (potentially redacted) intermediate file will be the input for the exports.
pub fn prepare(
    sales_report: &Path,
    transaction_report: &Path,
    output_path: &Path,
    month: &str,
    log: &mut dyn FnMut(String),
) -> Result<(), Box<dyn Error>> {
    let df = process_input(sales_report, transaction_report)?;
    warn_on_zero_value_trx(&df, log)?;
    let df = df.sort(
        ["Date", "Time", "Transaction ID", "Description"],
        SortMultipleOptions::new()
            .with_multithreaded(false)
            .with_maintain_order(true),
    )?;
    let sheets = [(month, df.height())];
    if let Some(empty_sheet) = first_empty_sheet(&sheets) {
        log(intermediate_skipped_message(empty_sheet));
        return Ok(());
    }

    let mut excel_writer = PolarsExcelWriter::new();
    excel_writer.set_worksheet_name(month)?;
    excel_writer.set_autofit(true);
    excel_writer.set_column_format("Date", "dd.mm.YYYY");
    excel_writer.set_dtype_float_format("#,##0.00");
    excel_writer.set_freeze_panes(1, 2);
    excel_writer.write_dataframe(&df)?;
    excel_writer.save(output_path)?;

    log(intermediate_written_message(output_path, &sheets));
    Ok(())
}

/// German message stating that the intermediate file was skipped because sheet `empty_sheet` has no rows.
fn intermediate_skipped_message(empty_sheet: &str) -> String {
    format!(
        "Zwischendatei übersprungen: keine Zeilen zum Schreiben (Blatt «{empty_sheet}» ist leer)."
    )
}

/// German message stating that the intermediate file was written to `path`, listing the rows per sheet.
fn intermediate_written_message(path: &Path, sheets: &[(&str, usize)]) -> String {
    format!(
        "Zwischendatei nach {} geschrieben, mit {} ({}).",
        path.display(),
        sheets_phrase(sheets.len()),
        per_sheet_phrase(sheets)
    )
}

/// Reads the two input csv files from filesystem, processes the data returns it as dataframe.
fn process_input(
    sales_report: &Path,
    transaction_report: &Path,
) -> Result<DataFrame, Box<dyn Error>> {
    let sr_df = CsvReadOptions::default()
        .with_has_header(true)
        .with_infer_schema_length(Some(1500))
        .with_parse_options(CsvParseOptions::default().with_separator(b','))
        .try_into_reader_with_file_path(Some(sales_report.into()))?
        .finish()?
        .lazy()
        .with_column(
            col("Preis (netto)")
                .fill_null(col("Preis (brutto)"))
                .alias("Preis (netto)"),
        )
        .with_column(
            when(
                col("Beschreibung")
                    .eq(lit("SCHICHTWECHSEL"))
                    .or(col("Beschreibung").eq(lit("Mittagstisch-Nachmittag")))
                    .or(col("Beschreibung").eq(lit("Nachmittag-Abend"))),
            )
            .then(0.0)
            .otherwise(col("Preis (brutto)"))
            .alias("Preis (brutto)"),
        )
        .with_column(
            when(
                col("Beschreibung")
                    .eq(lit("SCHICHTWECHSEL"))
                    .or(col("Beschreibung").eq(lit("Mittagstisch-Nachmittag")))
                    .or(col("Beschreibung").eq(lit("Nachmittag-Abend"))),
            )
            .then(0.0)
            .otherwise(col("Preis (netto)"))
            .alias("Preis (netto)"),
        )
        .collect()?;
    let raw_txr_df = CsvReadOptions::default()
        .with_has_header(true)
        .with_infer_schema_length(Some(1500))
        .with_parse_options(CsvParseOptions::default().with_separator(b';'))
        .try_into_reader_with_file_path(Some(transaction_report.into()))?
        .finish()?;
    let txr_df = normalize_transaction_report(&raw_txr_df)?;

    fail_on_missing_trx(&txr_df, &sr_df)?;
    combine_input_dfs(&sr_df, &txr_df)
}

/// Normalizes the raw transaction report: see README, section "Expected input files".
fn normalize_transaction_report(raw_txr_df: &DataFrame) -> PolarsResult<DataFrame> {
    let timestamp_format = "%Y-%m-%d %H:%M:%S";
    let local_timezone = TimeZone::opt_try_new(Some("Europe/Zurich"))?
        .ok_or_else(|| polars_err!(ComputeError: "Time zone Europe/Zurich is not available"))?;
    raw_txr_df
        .clone()
        .lazy()
        .filter(
            col("Transaktionsart")
                .eq(lit("Zahlung"))
                .and(col("Zahlungsmethode").neq_missing(lit("CASH"))),
        )
        .with_column(
            col("Zeitstempel")
                .str()
                .to_datetime(
                    Some(TimeUnit::Milliseconds),
                    None,
                    StrptimeOptions {
                        format: Some(timestamp_format.into()),
                        strict: true,
                        exact: true,
                        ..Default::default()
                    },
                    lit("raise"),
                )
                .dt()
                .replace_time_zone(Some(TimeZone::UTC), lit("raise"), NonExistent::Raise)
                .dt()
                .convert_time_zone(local_timezone)
                .dt()
                .to_string(timestamp_format),
        )
        .select([
            col("Zeitstempel"),
            col("Referenz"),
            col("Transaktionsart"),
            col("Status"),
            col("Beschreibung"),
            col("Betrag").cast(DataType::Float64),
            col("Gebührenbetrag").cast(DataType::Float64),
        ])
        .collect()
}

enum MissingTrxViolationError {
    MissingInSalesReport(DataFrame),
    MissingInTrxReport(DataFrame),
}

impl Display for MissingTrxViolationError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            MissingTrxViolationError::MissingInSalesReport(df) => {
                write!(f, "Some Transaktionsnummer missing in sales report! {df}")
            }
            MissingTrxViolationError::MissingInTrxReport(df) => {
                write!(
                    f,
                    "Some Transaktionsnummer missing in transaction report! {df}"
                )
            }
        }
    }
}

impl Debug for MissingTrxViolationError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

impl Error for MissingTrxViolationError {}

struct RefundViolationError(DataFrame);

impl Display for RefundViolationError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Refund not fully compensating the sales transactions! If this is due to partial refund, clear the sales transactions file manually.\n{}",
            self.0
        )
    }
}

impl Debug for RefundViolationError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

impl Error for RefundViolationError {}

/// Abort if valid transactions are found in transaction report but not in sales report - or vice versa
fn fail_on_missing_trx(txr_df: &DataFrame, sr_df: &DataFrame) -> Result<(), Box<dyn Error>> {
    let valid_stati = vec!["Erfolgreich", "Geplant"];
    let txr = txr_df
        .clone()
        .lazy()
        .filter(
            col("Status")
                .is_in(
                    lit(Series::from_iter(valid_stati.clone())).implode(false),
                    false,
                )
                .and(col("Referenz").is_not_null()),
        )
        .select([col("Referenz")]);
    let sr = sr_df
        .clone()
        .lazy()
        .filter(
            col("Transaktionsnummer")
                .is_not_null()
                .and(col("Zahlungsmethode").neq(lit("Bar"))),
        )
        .select([col("Transaktionsnummer")]);
    let missing_in_sr = txr
        .clone()
        .join(
            sr.clone(),
            [col("Referenz")],
            [col("Transaktionsnummer")],
            JoinType::Anti.into(),
        )
        .collect()?;
    if missing_in_sr.shape().0 > 0 {
        Err(Box::from(MissingTrxViolationError::MissingInSalesReport(
            missing_in_sr,
        )))
    } else {
        let missing_in_txr = sr
            .join(
                txr,
                [col("Transaktionsnummer")],
                [col("Referenz")],
                JoinType::Anti.into(),
            )
            .collect()?;
        if missing_in_txr.shape().0 > 0 {
            Err(Box::from(MissingTrxViolationError::MissingInTrxReport(
                missing_in_txr,
            )))
        } else {
            Ok(())
        }
    }
}

/// Combines the sales report and transaction report dataframes into the intermediate dataframe.
#[allow(clippy::too_many_lines)]
fn combine_input_dfs(sr_df: &DataFrame, txr_df: &DataFrame) -> Result<DataFrame, Box<dyn Error>> {
    let raw_date_format = StrptimeOptions {
        format: Some("%d.%m.%Y".into()),
        strict: true,
        exact: true,
        ..Default::default()
    };
    let time_format = StrptimeOptions {
        format: Some("%H:%M:%S".into()),
        strict: true,
        exact: true,
        ..Default::default()
    };
    let raw_date_format_txr = StrptimeOptions {
        format: Some("%Y-%m-%d".into()),
        strict: true,
        exact: true,
        ..Default::default()
    };

    // sales report - Typ: "Refund" until 2026-01, "Rückerstattung from 2026-02 onwards"
    let refund_filter = col("Typ")
        .eq(lit("Rückerstattung"))
        .or(col("Typ").eq(lit("Refund")));

    let refunded_transaction_ids = sr_df
        .clone()
        .lazy()
        .filter(refund_filter.clone())
        .select([col("Transaktionsnummer")])
        .collect()?;

    let violations = refunded_transaction_ids
        .clone()
        .lazy()
        .join(
            sr_df.clone().lazy(),
            [col("Transaktionsnummer")],
            [col("Transaktionsnummer")],
            JoinType::Inner.into(),
        )
        .group_by([col("Transaktionsnummer")])
        .agg([col("Preis (netto)").sum().alias("Total Netto")])
        .filter(col("Total Netto").neq(0.0))
        .collect()?;

    if violations.shape().0 > 0 {
        return Err(Box::from(RefundViolationError(violations)));
    }
    let refunded_ids = sr_df
        .clone()
        .lazy()
        .filter(refund_filter)
        .select([col("Transaktionsnummer").implode(false)])
        .collect()?
        .column("Transaktionsnummer")?
        .as_materialized_series()
        .clone();

    // Filter out transactions that are in the refunded list
    let clean_txr_df = txr_df
        .clone()
        .lazy()
        .filter(col("Referenz").is_in(lit(refunded_ids), true).not())
        .collect()?;
    let clean_sr_df = sr_df
        .clone()
        .lazy()
        .with_column(
            col("Datum")
                .str()
                .extract(lit(r".?(\d\d\.\d\d\.\d\d\d\d), "), 1)
                .str()
                .strptime(DataType::Date, raw_date_format.clone(), Expr::default())
                .alias("Date"),
        )
        .with_column(
            col("Date")
                .dt()
                .weekday()
                .cast(DataType::Int64)
                .is_in(
                    lit(Series::from_vec("we".into(), vec![6, 7])).implode(false),
                    false,
                )
                .alias("is_weekend"),
        )
        .with_column(
            col("Date")
                .dt()
                .weekday()
                .cast(DataType::Int64)
                .is_in(
                    lit(Series::from_vec("mo".into(), vec![1])).implode(false),
                    false,
                )
                .alias("is_monday"),
        )
        .with_column(
            (col("Datum").str().extract(lit(r".{10}, (\d\d:\d\d)"), 1) + lit(":00"))
                .str()
                .to_time(time_format.clone())
                .alias("Time"),
        )
        .with_column(
            concat_str(
                [
                    col("Date").dt().to_string("%Y-%m-%d"),
                    col("Time").dt().to_string("%H:%M:%S"),
                ],
                " ",
                false,
            )
            .alias("Date_trx"),
        )
        .join(
            refunded_transaction_ids.lazy(),
            [col("Transaktionsnummer")],
            [col("Transaktionsnummer")],
            JoinArgs::new(JoinType::Anti),
        )
        .collect()?;

    // derive virtual transactions for cache payments from sales report
    let cash_txr_df = clean_sr_df
        .clone()
        .lazy()
        .filter(
            col("Typ")
                .eq(lit("Verkauf"))
                .and(col("Zahlungsmethode").eq(lit("Bar"))),
        )
        .group_by([col("Konto"), col("Date_trx"), col("Transaktionsnummer")])
        .agg([
            col("Preis (netto)").sum().alias("Total Netto"),
            col("Beschreibung").first().alias("Beschreibung_orig"),
            len().alias("Anzahl_Zeilen"),
        ])
        .select([
            col("Date_trx").alias("Zeitstempel"),
            col("Transaktionsnummer").alias("Referenz"),
            lit("Zahlung").alias("Transaktionsart"),
            lit("Erfolgreich").alias("Status"),
            when(col("Anzahl_Zeilen").eq(lit(1u32)))
                .then(col("Beschreibung_orig"))
                .otherwise(lit("aggregated"))
                .alias("Beschreibung"),
            col("Total Netto").alias("Betrag"),
            lit(0.0).alias("Gebührenbetrag"),
        ])
        .collect()?;
    let clean_enriched_txr_df = clean_txr_df.vstack(&cash_txr_df)?;

    let mut change_of_shift_df = clean_enriched_txr_df
        .clone()
        .lazy()
        .filter(
            col("Beschreibung")
                .str()
                .contains(lit("SCHICHTWECHSEL"), true),
        )
        .with_column(
            col("Zeitstempel")
                .str()
                .extract(lit(r"(\d\d\d\d\-\d\d\-\d\d)"), 1)
                .str()
                .strptime(DataType::Date, raw_date_format_txr.clone(), Expr::default())
                .alias("Date"),
        )
        .with_column(
            col("Date")
                .dt()
                .weekday()
                .cast(DataType::Int64)
                .is_in(
                    lit(Series::from_vec("we".into(), vec![6, 7])).implode(false),
                    false,
                )
                .alias("is_weekend"),
        )
        .with_column(
            (col("Zeitstempel")
                .str()
                .extract(lit(r".{11}(\d\d:\d\d:\d\d)"), 1))
            .str()
            .to_time(time_format.clone())
            .alias("Time"),
        )
        .filter(
            col("is_weekend")
                .eq(lit(false))
                .and(col("Time").gt(lit("12:00:00").str().to_time(time_format.clone())))
                .and(col("Time").lt(lit("16:00:00").str().to_time(time_format.clone()))),
        )
        .select([col("Date"), col("Time").alias("ChangeOfShift")])
        .group_by([col("Date")])
        .agg([col("ChangeOfShift").max().alias("ChangeOfShift")])
        .collect()?;
    change_of_shift_df.rechunk_mut();

    let mut commission_df = clean_txr_df
        .clone()
        .lazy()
        .filter(
            col("Transaktionsart")
                .eq(lit("Zahlung"))
                .and(col("Status").eq(lit("Erfolgreich"))),
        )
        .select([
            col("Referenz"),
            col("Betrag").alias("Commissioned Total"),
            col("Gebührenbetrag").alias("Commission"),
        ])
        .collect()?;
    commission_df.rechunk_mut();

    let mut txr_timestamped_df = clean_enriched_txr_df
        .clone()
        .lazy()
        .filter(
            col("Transaktionsart")
                .eq(lit("Zahlung"))
                .and(col("Status").eq(lit("Erfolgreich"))),
        )
        .with_column(
            (col("Zeitstempel")
                .str()
                .extract(lit(r".{11}(\d\d:\d\d:\d\d)"), 1))
            .str()
            .to_time(time_format.clone())
            .alias("TimeTrx"),
        )
        .select([col("Referenz").alias("Referenz2"), col("TimeTrx")])
        .collect()?;
    txr_timestamped_df.rechunk_mut();

    let df = clean_sr_df
        .lazy()
        .with_column(
            col("Beschreibung")
                .str()
                .strip_chars(lit(NULL))
                .alias("Beschreibung"),
        )
        .with_column(
            when(col("Steuer").eq(0.0))
                .then(lit(NULL))
                .otherwise(col("Steuer"))
                .alias("Tax"),
        )
        .with_column(
            when(col("Steuersatz").eq(lit("")))
                .then(lit(NULL))
                .when(col("Steuersatz").eq(lit("0%")))
                .then(lit(NULL))
                .otherwise(col("Steuersatz"))
                .alias("Tax rate"),
        )
        .with_column(
            when(col("Beschreibung").eq(lit("SCHICHTWECHSEL")))
                .then(lit(0.0))
                .otherwise(col("Preis (brutto)"))
                .alias("Preis (brutto)"),
        )
        .with_column(
            when(col("Beschreibung").eq(lit("SCHICHTWECHSEL")))
                .then(lit(0.0))
                .otherwise(col("Preis (netto)"))
                .alias("Preis (netto)"),
        )
        .join(
            commission_df.lazy(),
            [col("Transaktionsnummer")],
            [col("Referenz")],
            JoinType::Left.into(),
        )
        .join(
            txr_timestamped_df.lazy(),
            [col("Transaktionsnummer")],
            [col("Referenz2")],
            JoinType::Left.into(),
        )
        .join(
            change_of_shift_df.lazy(),
            [col("Date")],
            [col("Date")],
            JoinType::Left.into(),
        )
        .with_column(
            (col("Preis (brutto)") / col("Commissioned Total") * col("Commission"))
                .round(4, RoundMode::HalfToEven)
                .fill_nan(0.0)
                .alias("Commission"),
        )
        .with_column(
            col("ChangeOfShift")
                .fill_null(lit("14:15:00").str().to_time(time_format.clone()))
                .alias("ChangeOfShift"),
        )
        .with_column(infer_payment_method().alias("Payment Method"))
        .with_column(infer_type().alias("Type"))
        .with_column(infer_topic(&time_format).alias("Topic"))
        .with_column(join_late_menu()?.alias("Topic"))
        .select([
            col("Konto").alias("Account"),
            col("Date"),
            col("TimeTrx").alias("Time"),
            col("Type"),
            col("Transaktionsnummer").alias("Transaction ID"),
            col("Payment Method"),
            col("Menge").cast(DataType::Int32).alias("Quantity"),
            col("Beschreibung").alias("Description"),
            col("Währung").alias("Currency"),
            col("Preis (brutto)").alias("Price (Gross)"),
            col("Preis (netto)").alias("Price (Net)"),
            col("Commission"),
            col("Topic"),
            infer_owner().alias("Owner"),
            infer_purpose().alias("Purpose"),
            lit(NULL).alias("Comment"),
        ])
        .collect()?;
    Ok(df)
}

/// Accepts Typ with various values, returning either `Cash` or `Card`
fn infer_type() -> Expr {
    when(col("Typ").eq(lit("Verkauf")))
        .then(lit(RecordType::Sales.to_string()))
        .otherwise(lit(RecordType::Refund.to_string()))
}

/// Normalize payment methods
fn infer_payment_method() -> Expr {
    when(col("Zahlungsmethode").eq(lit("Bar")))
        .then(lit(PaymentMethod::Cash.to_string()))
        .otherwise(lit(PaymentMethod::Card.to_string()))
}

/// Infers the `Topic` from category or from the time of sale:
/// - if the `Category` is "Mittagstisch" the Topic is `MiTi` regardless of the time of the day
/// - if the `Category` contains " (PO)", the Topic is `Culture` regardless of the time of the day
/// - before 06:00 and after 18:00 -> `Culture` or if it is a week-end.
/// - between 06:00 and `ChangeOfShift` -> `MiTi`
/// - between `ChangeOfShift` and 18:00 -> `Cafe` unless it's Monday
/// - If the description starts with "Recircle Tupper Depot", the topic will be `Packaging` regardless of time or day.
/// - If the description is "Miete", the topic will be `Rental` regardless of time or day.
/// - If the description starts with "Kerze", the topic will be Culture regardless of time or day.
fn infer_topic(time_options: &StrptimeOptions) -> Expr {
    when(col("Kategorie").eq(lit("Mittagstisch")))
        .then(lit(Topic::MiTi.to_string()))
        .when(col("Kategorie").str().contains(lit(" \\(PO\\)"), true))
        .then(lit(Topic::Culture.to_string()))
        .when(
            col("Beschreibung")
                .str()
                .starts_with(lit("Recircle Tupper Depot")),
        )
        .then(lit(Topic::Packaging.to_string()))
        .when(col("Beschreibung").str().starts_with(lit("Kerze")))
        .then(lit(Topic::Culture.to_string()))
        .when(col("Beschreibung").eq(lit("Miete")))
        .then(lit(Topic::Rental.to_string()))
        .when(
            col("TimeTrx")
                .gt_eq(lit("06:00:00").str().to_time(time_options.clone()))
                .and(col("TimeTrx").lt(lit("18:00:00").str().to_time(time_options.clone())))
                .and(col("is_weekend").eq(lit(true))),
        )
        .then(lit(Topic::Culture.to_string()))
        .when(
            col("TimeTrx")
                .gt_eq(lit("06:00:00").str().to_time(time_options.clone()))
                .and(col("TimeTrx").lt_eq(col("ChangeOfShift")))
                .and(col("is_weekend").eq(lit(false))),
        )
        .then(lit(Topic::MiTi.to_string()))
        .when(
            col("is_monday")
                .eq(lit(true))
                .and(col("TimeTrx").lt(lit("18:00:00").str().to_time(time_options.clone()))),
        )
        .then(lit(Topic::MiTi.to_string()))
        .when(
            col("TimeTrx")
                .gt(col("ChangeOfShift"))
                .and(col("TimeTrx").lt(lit("18:00:00").str().to_time(time_options.clone())))
                .and(col("is_weekend").eq(lit(false))),
        )
        .then(lit(Topic::Cafe.to_string()))
        .otherwise(lit(Topic::Culture.to_string()))
}

/// Turns `Cafe` into `MiTi` for the items of a transaction containing an item of category "Mittagstisch",
/// as such a menu may be typed after the change of shift together with the items sold with it.
fn join_late_menu() -> PolarsResult<Expr> {
    let has_menu = col("Kategorie")
        .eq(lit("Mittagstisch"))
        .any(true)
        .over([col("Transaktionsnummer")])?;
    Ok(
        when(col("Topic").eq(lit(Topic::Cafe.to_string())).and(has_menu))
            .then(lit(Topic::MiTi.to_string()))
            .otherwise(col("Topic")),
    )
}

/// Infers the `Owner` from `Topic` and `Category` and `Beschreibung`:
/// - if `Topic` is neither `MiTi` nor `Culture`, the `Owner` will be blank
/// - if `Category` is `Mittagstisch`, the owner is `MiTi`
/// - if `Category` contains ' (PO)', the owner is `PaidOut`
/// - for `Topic::Culture`, the Owner is `PaidOut` if the category or the description ends with ' (PO)'
/// - for `Topic::MiTi`, the Owner is `MiTi` if the description matches one of a hardcoded list of Strings.
/// - Otherwise the owner is `LoLa` (for both `MiTi` and `Culture`)
fn infer_owner() -> Expr {
    when(
        col("Topic")
            .neq(lit(Topic::MiTi.to_string()))
            .and(col("Topic").neq(lit(Topic::Culture.to_string()))),
    )
    .then(lit(NULL))
    .when(col("Kategorie").eq(lit("Mittagstisch")))
    .then(lit(Owner::MiTi.to_string()))
    .when(col("Kategorie").str().contains(lit(" \\(PO\\)"), true))
    .then(lit(Owner::PaidOut.to_string()))
    .when(
        col("Topic")
            .eq(lit(Topic::Culture.to_string()))
            .and(col("Beschreibung").str().contains(lit(" \\(PO\\)"), true)),
    )
    .then(lit(Owner::PaidOut.to_string()))
    .when(
        col("Topic").eq(lit(Topic::MiTi.to_string())).and(
            col("Beschreibung")
                .str()
                .contains(lit("Hauptgang"), true)
                .or(col("Beschreibung")
                    .str()
                    .contains(lit("Kinderteller"), true))
                .or(col("Beschreibung")
                    .str()
                    .contains(lit("Senioren-Mittagstisch"), true))
                .or(col("Beschreibung")
                    .str()
                    .contains(lit("Seniorenmittagstisch"), true))
                .or(col("Beschreibung").str().contains(lit("Kindermenü"), true))
                .or(col("Beschreibung").str().contains(lit("Kinderpasta"), true))
                .or(col("Beschreibung").str().contains(lit("Menü"), true))
                .or(col("Beschreibung").str().contains(lit("Dessert"), true))
                .or(col("Beschreibung").str().contains(lit("Praktik"), true))
                .or(col("Beschreibung").str().contains(lit("Vorspeise"), true))
                .or(col("Beschreibung")
                    .str()
                    .contains(lit("Vorsp\\. \\+ Hauptsp\\."), true))
                .or(col("Beschreibung").str().contains(lit("Hauptspeise"), true))
                .or(col("Beschreibung").str().contains(lit("Trinkgeld"), true))
                .or(col("Beschreibung")
                    .str()
                    .strip_chars(lit(NULL))
                    .eq(lit(""))
                    .and(col("Preis (brutto)").gt_eq(5.0))),
        ),
    )
    .then(lit(Owner::MiTi.to_string()))
    .otherwise(lit(Owner::LoLa.to_string()))
}

/// Infers the purpose based on the `Description`: Description "Trinkgeld" leads to `Tip`,
/// `Consumption` otherwise.
fn infer_purpose() -> Expr {
    when(col("Beschreibung").str().contains(lit("Trinkgeld"), true))
        .then(lit(Purpose::Tip.to_string()))
        .otherwise(lit(Purpose::Consumption.to_string()))
}

/// Logs a warning if one or more transactions with a net price 0.0 are found
pub fn warn_on_zero_value_trx(
    df: &DataFrame,
    log: &mut dyn FnMut(String),
) -> Result<(), Box<dyn Error>> {
    let violating = df
        .clone()
        .lazy()
        .filter(
            col("Price (Net)")
                .eq(lit(0.0))
                .or(col("Price (Net)").is_null()),
        )
        .filter(
            col("Description")
                .neq(lit("Mittagstisch-Nachmittag"))
                .and(col("Description").neq(lit("Nachmittag-Abend")))
                .and(col("Description").neq(lit("SCHICHTWECHSEL"))),
        )
        .collect()?;
    if violating.shape().0 > 0 {
        log(format!(
            "Records found in intermediate document with net price missing or 0.0:\n{violating:?}\nPlease verify is this is correct and adjust if necessary."
        ));
    }
    Ok(())
}

//Different types of transactions, in data currently only Verkauf (`Sales`)
#[derive(Debug, Deserialize, Serialize, PartialEq, EnumString, Display, EnumIter)]
pub enum RecordType {
    Sales,
    Refund,
}

/// Payment method as defined in the sumup sales report
#[derive(Debug, Deserialize, Serialize, PartialEq, EnumString, Display, EnumIter)]
pub enum PaymentMethod {
    /// Sales paid with cash
    Cash,
    /// Sales paid with card
    Card,
}

/// Derived Topics, based on time of day
#[derive(Debug, Deserialize, Serialize, PartialEq, EnumString, Display, EnumIter)]
pub enum Topic {
    /// "Mittags-Tisch", managed by Verein Mittagstisch, includes the morning café
    MiTi,
    /// Afternoon café, managed by `LoLa`
    Cafe,
    /// ("Vermietung") Room rentals by third parties, managed by `LoLa`
    Verm,
    /// ("Sommerfest" or summer party) Items sold during summer party
    SoFe,
    /// Key deposit
    Deposit,
    /// Rental fee
    Rental,
    /// Cultural Payments
    Culture,
    /// Sold reusable packaging material - reduces the material costs.
    Packaging,
}

/// Derived purpose
#[derive(Debug, Deserialize, Serialize, PartialEq, EnumString, Display, EnumIter)]
pub enum Purpose {
    /// Sold products
    Consumption,
    /// Optional tips
    Tip,
}

/// Derived main owner of the income of sales by Mittagstisch.
/// Sales by `LoLa` directly does not have an owner.
#[derive(Debug, Deserialize, Serialize, PartialEq, EnumString, Display, EnumIter)]
pub enum Owner {
    /// `LoLa` as main owner of sales by Mittags-Tisch (Topic `MiTi`) or Cooperation partners (Topic Culture)
    LoLa,
    /// Mittags-Tisch as main owner of sales by Mittags-Tisch.
    MiTi,
    /// Cooparation partner as main owner of their sales (-> `PaidOut`)
    PaidOut,
}

#[cfg(test)]
mod tests {
    use rstest::*;

    use crate::test_fixtures::{
        intermediate_df_01, intermediate_df_07, intermediate_df_09, intermediate_df_11,
        intermediate_df_12, intermediate_df_13, intermediate_df_14, raw_transaction_report,
        sales_report_df_01, sales_report_df_02, sales_report_df_07, sales_report_df_09,
        sales_report_df_09legacy, sales_report_df_10, sales_report_df_11, sales_report_df_12,
        sales_report_df_13, sales_report_df_14, transaction_report_df_01, transaction_report_df_02,
        transaction_report_df_07, transaction_report_df_09, transaction_report_df_10,
        transaction_report_df_11, transaction_report_df_12, transaction_report_df_13,
        transaction_report_df_14,
    };
    use crate::test_utils::assert_dataframe;

    use super::*;

    #[test]
    fn test_intermediate_skipped_message() {
        assert_eq!(
            intermediate_skipped_message("202607"),
            "Zwischendatei übersprungen: keine Zeilen zum Schreiben (Blatt «202607» ist leer)."
        );
    }

    #[test]
    fn test_intermediate_written_message() {
        assert_eq!(
            intermediate_written_message(
                Path::new("intermediate_202607_20260805_202727.xlsx"),
                &[("202607", 253)],
            ),
            "Zwischendatei nach intermediate_202607_20260805_202727.xlsx geschrieben, mit 1 Blatt («202607»: 253 Zeilen)."
        );
    }

    #[rstest]
    fn given_trx_in_both_frames_when_asserting_we_should_not_fail(
        transaction_report_df_01: DataFrame,
        sales_report_df_01: DataFrame,
    ) {
        let result = fail_on_missing_trx(&transaction_report_df_01, &sales_report_df_01);
        assert!(result.is_ok(), "trx should be present in both data frames");
    }

    #[rstest]
    fn given_trx_not_in_sales_report_when_asserting_we_should_fail(
        transaction_report_df_01: DataFrame,
        sales_report_df_02: DataFrame,
    ) {
        let result = fail_on_missing_trx(&transaction_report_df_01, &sales_report_df_02);
        assert!(result.is_err(), "trx should not be found in sales report");
    }

    #[rstest]
    fn given_trx_not_in_trx_report_when_asserting_we_should_fail(
        transaction_report_df_02: DataFrame,
        sales_report_df_01: DataFrame,
    ) {
        let result = fail_on_missing_trx(&transaction_report_df_02, &sales_report_df_01);
        assert!(result.is_err(), "trx should not be found in sales report");
    }

    #[rstest]
    fn test_combine_input_dfs(
        sales_report_df_01: DataFrame,
        transaction_report_df_01: DataFrame,
        intermediate_df_01: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_01, &transaction_report_df_01)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_01);
    }

    #[rstest]
    fn test_combine_input_dfs_with_multiple_changes_of_shift(
        sales_report_df_07: DataFrame,
        transaction_report_df_07: DataFrame,
        intermediate_df_07: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_07, &transaction_report_df_07)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_07);
    }

    #[rstest]
    fn test_combine_input_dfs_with_refunds_legacy(
        sales_report_df_09legacy: DataFrame,
        transaction_report_df_09: DataFrame,
        intermediate_df_09: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_09legacy, &transaction_report_df_09)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_09);
    }

    #[rstest]
    fn test_combine_input_dfs_with_refunds(
        sales_report_df_09: DataFrame,
        transaction_report_df_09: DataFrame,
        intermediate_df_09: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_09, &transaction_report_df_09)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_09);
    }

    #[rstest]
    fn test_combine_input_dfs_with_non_matching_refunds_throws(
        sales_report_df_10: DataFrame,
        transaction_report_df_10: DataFrame,
    ) {
        let message = combine_input_dfs(&sales_report_df_10, &transaction_report_df_10)
            .map_or_else(|e| format!("{e:?}"), |_| String::new());
        assert!(
            message.contains("Refund not fully compensating")
                && message.contains("\n│ Transaktionsnummer"),
            "combining input_dfs with refunds that don't net to 0 should fail with the details, but was: {message}"
        );
    }

    #[rstest]
    fn test_multiple_cash_payments_with_same_trx_id(
        sales_report_df_11: DataFrame,
        transaction_report_df_11: DataFrame,
        intermediate_df_11: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_11, &transaction_report_df_11)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_11);
    }

    /// Bug 589: With only cash payments (with no transactions in the report anymore since September 26)
    /// SCHICHTWECHSEL after the default fallback 14:15 are not recognized anymore.
    /// The Kaffee at 14:17 should still be considered MiTi/LoLa instead of Cafe.
    #[rstest]
    fn test_cash_trx_after_fallback_schichtwechsel_should_still_be_miti(
        sales_report_df_12: DataFrame,
        transaction_report_df_12: DataFrame,
        intermediate_df_12: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_12, &transaction_report_df_12)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_12);
    }

    // #590: LoLa Cafe only on Tue to Fri
    #[rstest]
    fn test_cafe_on_weekdays_except_monday(
        sales_report_df_13: DataFrame,
        transaction_report_df_13: DataFrame,
        intermediate_df_13: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_13, &transaction_report_df_13)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_13);
    }

    /// Bug 377: Items sold together with a menu typed after the change of shift stay with the menu.
    #[rstest]
    fn test_items_sold_with_a_late_menu_are_miti(
        sales_report_df_14: DataFrame,
        transaction_report_df_14: DataFrame,
        intermediate_df_14: DataFrame,
    ) {
        let out = combine_input_dfs(&sales_report_df_14, &transaction_report_df_14)
            .expect("should be able to combine input dfs");
        assert_dataframe(&out, &intermediate_df_14);
    }

    #[rstest]
    #[case::winter_time("2026-11-03 11:30:15", "2026-11-03 12:30:15")]
    #[case::summer_time("2026-09-03 10:30:15", "2026-09-03 12:30:15")]
    #[case::before_switch_to_winter_time("2026-10-25 00:59:59", "2026-10-25 02:59:59")]
    #[case::after_switch_to_winter_time("2026-10-25 01:00:00", "2026-10-25 02:00:00")]
    #[case::next_local_day("2026-11-03 23:30:00", "2026-11-04 00:30:00")]
    fn test_normalize_transaction_report_converts_utc_to_local_time(
        #[case] utc: &str,
        #[case] expected_local: &str,
    ) {
        let raw = raw_transaction_report(&[("T1", utc, "Zahlung", Some("POS"), 16.0)]);
        let out = normalize_transaction_report(&raw).expect("should be able to normalize");
        let actual = out.column("Zeitstempel").unwrap().str().unwrap().get(0);
        assert_eq!(actual, Some(expected_local));
    }

    #[rstest]
    #[case::card_payment("Zahlung", Some("POS"), 1)]
    #[case::payment_without_method("Zahlung", None, 1)]
    #[case::cash_payment("Zahlung", Some("CASH"), 0)]
    #[case::refund("Rückerstattung", None, 0)]
    fn test_normalize_transaction_report_keeps_non_cash_payments_only(
        #[case] transaction_type: &str,
        #[case] payment_method: Option<&str>,
        #[case] expected_rows: usize,
    ) {
        let raw = raw_transaction_report(&[(
            "T1",
            "2026-11-03 11:30:15",
            transaction_type,
            payment_method,
            16.0,
        )]);
        let out = normalize_transaction_report(&raw).expect("should be able to normalize");
        assert_eq!(out.height(), expected_rows);
    }

    const SALES_HEADER: &str = "Datum,Typ,Transaktionsnummer,Zahlungsmethode,Menge,Beschreibung,Kategorie,Artikelnummer,Währung,Preis vor Rabatt,Rabatt,Preis (brutto),Preis (netto),Steuer,Steuersatz,Konto,Refund Reason";
    const CASH_SALE: &str = "\"03.11.2026, 12:31\",Verkauf,T1,Bar,1,Kaffee,Heissgetränke,,CHF,3.50,0.00,3.50,3.50,0.00,,a@b.ch,";
    const CARD_SALE: &str = "\"03.11.2026, 14:30\",Verkauf,T2,Visa - Debitkarte,1,Kaffee,Heissgetränke,,CHF,4.00,0.00,4.00,4.00,0.00,,a@b.ch,";
    const TRX_HEADER: &str = "Konto;Zeitstempel;Richtung;Referenz;Transaktionsart;Status;Kartensystem;Letzte 4 Ziffern der Karte;Kartentyp;Zahlungsmethode;Eingabemodus;Autorisierungscode;Beschreibung;Währung;Betrag;Gebührenbetrag;Auszahlungs-ID";
    const CASH_TRX: &str = "a@b.ch;2026-11-03 11:31:10;CREDIT;T1;Zahlung;Erfolgreich;;;;CASH;;;1 x Kaffee, 1 x foo;CHF;3.50;0.00;";
    const CARD_TRX: &str = "a@b.ch;2026-11-03 13:30:20;CREDIT;T2;Zahlung;Erfolgreich;VISA;1234;DEBIT;POS;CHIP;ABC123;1 x Kaffee;CHF;4.00;0.10;xxx";
    const FAILED_TRX: &str = "a@b.ch;2026-11-03 13:29:20;CREDIT;T3;Zahlung;Fehlgeschlagen;;;;POS;;;1 x Kaffee;CHF;4.00;0.00;";

    fn process_csv(name: &str, sales: &[&str], trx: &[&str]) -> Result<DataFrame, Box<dyn Error>> {
        let dir = std::env::temp_dir().join(format!("lola-sumup-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let sales_path = dir.join("sales.csv");
        let trx_path = dir.join("trx.csv");
        std::fs::write(
            &sales_path,
            [&[SALES_HEADER], sales].concat().join("\n") + "\n",
        )?;
        std::fs::write(&trx_path, [&[TRX_HEADER], trx].concat().join("\n") + "\n")?;
        let result = process_input(&sales_path, &trx_path);
        std::fs::remove_dir_all(&dir)?;
        result
    }

    #[rstest]
    #[case::cash_and_card("mixed", &[CASH_SALE, CARD_SALE], &[CASH_TRX, CARD_TRX, FAILED_TRX], &[("12:31:00", "MiTi", None), ("14:30:20", "Cafe", Some(0.1))])]
    #[case::cash_only("cash", &[CASH_SALE], &[CASH_TRX], &[("12:31:00", "MiTi", None)])]
    #[case::empty_transaction_report("empty", &[CASH_SALE], &[], &[("12:31:00", "MiTi", None)])]
    fn test_process_input_with_transaction_report(
        #[case] name: &str,
        #[case] sales: &[&str],
        #[case] trx: &[&str],
        #[case] expected: &[(&str, &str, Option<f64>)],
    ) {
        let actual = process_csv(name, sales, trx).and_then(|df| {
            let time = df.column("Time")?.cast(&DataType::String)?;
            let commission = df.column("Commission")?.cast(&DataType::Float64)?;
            let topic = df.column("Topic")?.str()?.clone();
            (0..df.height())
                .map(|n| {
                    Ok((
                        time.str()?
                            .get(n)
                            .unwrap_or_default()
                            .chars()
                            .take(8)
                            .collect::<String>(),
                        topic.get(n).unwrap_or_default().to_string(),
                        commission.f64()?.get(n),
                    ))
                })
                .collect::<Result<Vec<_>, Box<dyn Error>>>()
        });
        let expected: Vec<_> = expected
            .iter()
            .map(|(time, topic, commission)| {
                ((*time).to_string(), (*topic).to_string(), *commission)
            })
            .collect();
        assert_eq!(actual.map_err(|e| e.to_string()), Ok(expected));
    }

    #[rstest]
    #[case::missing_in_transaction_report("no_trx", &[CASH_SALE, CARD_SALE], &[CASH_TRX])]
    #[case::missing_in_sales_report("no_sale", &[CASH_SALE], &[CASH_TRX, CARD_TRX])]
    fn test_process_input_fails_on_missing_card_transaction(
        #[case] name: &str,
        #[case] sales: &[&str],
        #[case] trx: &[&str],
    ) {
        let message =
            process_csv(name, sales, trx).map_or_else(|e| e.to_string(), |_| String::new());
        assert!(
            message.contains("Some Transaktionsnummer missing"),
            "unexpected outcome: {message}"
        );
    }

    #[fixture]
    fn topic_sample_df() -> DataFrame {
        let rtd = "Recircle Tupper Depot";
        df! [
            "Beschreibung" => [
                "X", "X",
                "X", "X",
                "X", "X",
                "X", "X",
                "X", "X",
                "X", "X",
                "X", "X",
                "X (PO)", "X (PO)", "X (PO) x" ,"X (PO)",
                rtd, rtd, rtd, rtd, rtd, rtd, rtd, rtd,
                "Miete", "Miete",
                "Kerze 4", "Kerze 2", "Kerze klein",
                "X", "X",
            ],
            "TimeTrx" => [
                "00:00:00", "05:59:59",
                "06:00:00", "14:15:00",
                "06:00:00", "14:15:00",
                "14:15:01", "17:59:59",
                "14:28:01", "14:30:00",
                "14:15:01", "17:59:59",
                "18:00:00", "23:59:59",
                "00:00:00", "05:59:59", "18:00:00", "23:59:59",
                "00:00:00", "05:59:59", "06:00:00", "14:15:00", "14:15:01", "17:59:59", "18:00:00", "23:59:59",
                "00:00:00", "12:00:00",
                "09:00:00", "14:00:00", "18:00:00",
                "14:15:01", "17:59:59",
            ],
            "ChangeOfShift" => [
                "14:15:00", "14:15:00",
                "14:15:00", "14:15:00",
                "14:15:00", "14:15:00",
                "14:15:00", "14:15:00",
                "14:29:00", "14:30:00",
                "14:15:00", "14:15:00",
                "14:15:00", "14:15:00",
                "14:15:00", "14:15:00", "14:15:00", "14:15:00",
                "14:15:00", "14:15:00", "14:15:00", "14:15:00", "14:15:00", "14:15:00", "14:15:00", "14:15:00",
                "14:15:00", "14:15:00",
                "14:15:00", "14:15:00", "14:15:00",
                "14:15:00", "14:15:00",
            ],
            "is_weekend" => [
                false, false,
                false, false,
                true, true,
                false, false,
                false, false,
                true, true,
                true, true,
                false, false, true, true,
                false, false, false, false, false, true, true, false,
                false, true,
                false, true, false,
                false, false,
            ],
            "is_monday" => [
                false, false,
                false, false,
                false, false,
                false, false,
                false, false,
                false, false,
                false, false,
                false, false, false, false,
                false, false, false, false, false, false, false, false,
                false, false,
                false, false, false,
                false, false,
            ],
            "Kategorie" => [
           	    "", "",
                "", "",
                "", "",
                "", "",
                "", "",
                "", "",
                "", "",
                "", "", "", "",
                "", "", "", "", "", "", "", "",
                "", "",
                "", "", "",
                "Mittagstisch", "foo (PO)",
            ],
        ]
        .unwrap()
    }

    #[fixture]
    fn topic_expected_df() -> DataFrame {
        let culture = Topic::Culture.to_string();
        let miti = Topic::MiTi.to_string();
        let cafe = Topic::Cafe.to_string();
        let pkg = Topic::Packaging.to_string();
        let rental = Topic::Rental.to_string();
        df![
           "Topic" => [
               culture.clone(), culture.clone(),
               miti.clone(), miti.clone(),
               culture.clone(), culture.clone(),
               cafe.clone(), cafe.clone(),
               miti.clone(), miti.clone(),
               culture.clone(), culture.clone(),
               culture.clone(), culture.clone(),
               culture.clone(), culture.clone(), culture.clone(), culture.clone(),
               pkg.clone(), pkg.clone(), pkg.clone(), pkg.clone(), pkg.clone(), pkg.clone(), pkg.clone(), pkg,
               rental.clone(), rental,
               culture.clone(), culture.clone(), culture.clone(),
               miti, culture,
           ]
       ].unwrap()
    }

    #[rstest]
    fn test_infer_topic(topic_sample_df: DataFrame, topic_expected_df: DataFrame) {
        let time_format = StrptimeOptions {
            format: Some("%H:%M:%S".into()),
            strict: true,
            exact: true,
            ..Default::default()
        };
        let result = topic_sample_df
            .lazy()
            .with_column(infer_topic(&time_format).alias("Topic"))
            .select([col("Topic")])
            .collect()
            .unwrap();
        assert_eq!(result, topic_expected_df);
    }

    #[fixture]
    fn owner_sample_df() -> DataFrame {
        let culture = Topic::Culture.to_string();
        let miti = Topic::MiTi.to_string();
        let cafe = Topic::Cafe.to_string();
        let pkg = Topic::Packaging.to_string();
        let rental = Topic::Rental.to_string();

        df! [
            "Beschreibung" => [
                "foo", "bar", "baz",
                "Dessert", "Hauptgang Vegi Standard", "unbekannte bechreibung",
                "bar (PO)", "foo",
            ],
            "Kategorie" => [
                "Alkoholfrei", "Heissgetränke", "Schichtwechsel",
                "Mittagstisch", "Mittagstisch", "Mittagstisch",
                "Kultur Essen (PO)", "Any (PO)",
            ],
            "Preis (brutto)" => [
                3.5, 6.0, 0.01,
                4.0, 13.0, 17.0,
                4.0, 7.0,
            ],
            "Topic" => [
                cafe, pkg, rental,
                miti.clone(), miti.clone(), miti,
                culture.clone(), culture,
            ],
        ]
        .unwrap()
    }

    #[fixture]
    fn owner_expected_df() -> DataFrame {
        let miti = Owner::MiTi.to_string();
        let paidout = Owner::PaidOut.to_string();
        df![
            "Owner" => [
                None::<String>, None::<String>, None::<String>,
                Some(miti.clone()), Some(miti.clone()), Some(miti),
                Some(paidout.clone()), Some(paidout),
            ],
        ]
        .unwrap()
    }

    #[rstest]
    fn test_infer_owner(owner_sample_df: DataFrame, owner_expected_df: DataFrame) {
        let result = owner_sample_df
            .lazy()
            .with_column(infer_owner().alias("Owner"))
            .select([col("Owner")])
            .collect()
            .unwrap();
        assert_eq!(result, owner_expected_df);
    }
}
