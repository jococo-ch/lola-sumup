use std::borrow::Cow;
use std::error::Error;

use chrono::{DateTime, NaiveDate, NaiveTime, TimeDelta};
use polars::prelude::*;
use rust_xlsxwriter::{Format, IntoExcelData, Table, Worksheet};

const DATE_COLUMN: &str = "Date";
const DATE_COLUMN_FORMAT: &str = "dd.mm.YYYY";
const FLOAT_FORMAT: &str = "#,##0.00";
const DATE_FORMAT: &str = "yyyy\\-mm\\-dd;@";
const TIME_FORMAT: &str = "hh:mm:ss;@";
const DATE_COLUMN_WIDTH: f64 = 10.0;
const AUTOFIT_MAX_WIDTH: u32 = 300;
const AUTOFIT_MAX_ROW: u32 = 200;

/// Writes `df` with a header row as an Excel table starting at A1, autofits the columns
/// and freezes the panes at (`freeze_row`, `freeze_col`).
///
/// Floats get a thousands separator and two decimals, the column `Date` is formatted
/// `dd.mm.yyyy`, other dates and times get an ISO format.
pub fn write_dataframe(
    df: &DataFrame,
    worksheet: &mut Worksheet,
    freeze_row: u32,
    freeze_col: u16,
) -> Result<(), Box<dyn Error>> {
    let mut df = Cow::Borrowed(df);
    if df.first_col_n_chunks() > 1 {
        df.to_mut().rechunk_mut();
    }

    for (col_num, column) in df.columns().iter().enumerate() {
        let col = u16::try_from(col_num)?;
        worksheet.write(0, col, column.name().as_str())?;
        let format = format_for(column.name(), column.dtype());
        for (row_num, value) in column.as_materialized_series().iter().enumerate() {
            let row = u32::try_from(row_num)? + 1;
            write_value(worksheet, row, col, value, format.as_ref())?;
        }
    }

    let (rows, cols) = df.shape();
    worksheet.add_table(
        0,
        0,
        u32::try_from(rows)?,
        u16::try_from(cols)? - 1,
        &Table::new(),
    )?;
    worksheet.set_autofit_max_width(AUTOFIT_MAX_WIDTH);
    worksheet.set_autofit_max_row(AUTOFIT_MAX_ROW);
    worksheet.autofit();
    worksheet.set_freeze_panes(freeze_row, freeze_col)?;
    Ok(())
}

/// Returns the number format for a column, the column name taking precedence over the type.
fn format_for(name: &str, dtype: &DataType) -> Option<Format> {
    let num_format = if name == DATE_COLUMN {
        DATE_COLUMN_FORMAT
    } else {
        match dtype {
            DataType::Float32 | DataType::Float64 => FLOAT_FORMAT,
            DataType::Date => DATE_FORMAT,
            DataType::Time => TIME_FORMAT,
            _ => return None,
        }
    };
    Some(Format::new().set_num_format(num_format))
}

/// Writes a single cell. A null value is left empty, or written blank if the column has a format.
fn write_value(
    worksheet: &mut Worksheet,
    row: u32,
    col: u16,
    value: AnyValue,
    format: Option<&Format>,
) -> Result<(), Box<dyn Error>> {
    match value {
        AnyValue::Null => {
            if format.is_some() {
                write_cell(worksheet, row, col, "", format)?;
            }
        }
        AnyValue::Boolean(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::Int8(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::Int16(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::Int32(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::Int64(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::UInt8(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::UInt16(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::UInt32(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::UInt64(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::Float32(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::Float64(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::String(v) => write_cell(worksheet, row, col, v, format)?,
        AnyValue::StringOwned(v) => write_cell(worksheet, row, col, v.as_str(), format)?,
        AnyValue::Date(days) => {
            write_cell(worksheet, row, col, &date_from_days(days)?, format)?;
            worksheet.set_column_width(col, DATE_COLUMN_WIDTH)?;
        }
        AnyValue::Time(nanos) => {
            write_cell(worksheet, row, col, &time_from_nanos(nanos)?, format)?;
        }
        other => {
            return Err(format!("Data type '{}' cannot be written to Excel", other.dtype()).into());
        }
    }
    Ok(())
}

fn write_cell(
    worksheet: &mut Worksheet,
    row: u32,
    col: u16,
    value: impl IntoExcelData,
    format: Option<&Format>,
) -> Result<(), Box<dyn Error>> {
    match format {
        Some(format) => worksheet.write_with_format(row, col, value, format)?,
        None => worksheet.write(row, col, value)?,
    };
    Ok(())
}

/// Converts a polars date (days since 1970-01-01) to a `NaiveDate`.
fn date_from_days(days: i32) -> Result<NaiveDate, Box<dyn Error>> {
    DateTime::UNIX_EPOCH
        .date_naive()
        .checked_add_signed(TimeDelta::days(days.into()))
        .ok_or_else(|| format!("Date {days} days after 1970-01-01 is out of range").into())
}

/// Converts a polars time (nanoseconds since midnight) to a `NaiveTime`.
fn time_from_nanos(nanos: i64) -> Result<NaiveTime, Box<dyn Error>> {
    let secs = u32::try_from(nanos.div_euclid(1_000_000_000))?;
    let subsec_nanos = u32::try_from(nanos.rem_euclid(1_000_000_000))?;
    NaiveTime::from_num_seconds_from_midnight_opt(secs, subsec_nanos)
        .ok_or_else(|| format!("Time {nanos} ns after midnight is out of range").into())
}
