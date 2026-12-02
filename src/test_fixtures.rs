use std::path::{Path, PathBuf};

use chrono::{Days, Duration, NaiveDate, NaiveTime};
use polars::df;
use polars::frame::DataFrame;
use polars::prelude::AnyValue;
use polars::prelude::*;
use rstest::fixture;

#[fixture]
pub fn sample_date() -> NaiveDate {
    NaiveDate::parse_from_str("24.3.23", "%d.%m.%y").expect("valid date")
}

#[fixture]
pub fn sample_date_monday() -> NaiveDate {
    NaiveDate::parse_from_str("12.10.26", "%d.%m.%y").expect("valid date")
}

#[fixture]
pub fn sample_time() -> NaiveTime {
    NaiveTime::parse_from_str("12:32", "%H:%M").expect("valid time")
}

#[fixture]
pub fn sample_time_minus_5(sample_time: NaiveTime) -> NaiveTime {
    sample_time - Duration::minutes(5)
}

#[fixture]
pub fn sample_time_plus_5(sample_time: NaiveTime) -> NaiveTime {
    sample_time + Duration::minutes(5)
}

#[fixture]
pub fn sample_time_after_fallback_schichtwechsel() -> NaiveTime {
    NaiveTime::parse_from_str("14:17", "%H:%M").expect("valid time")
}

#[fixture]
pub fn sample_time_schichtwechsel() -> NaiveTime {
    NaiveTime::parse_from_str("14:20", "%H:%M").expect("valid time")
}

//region::01 - from raw files to intermediate

/// Sample record 01 matching the structure of the sumup sales report csv file
#[fixture]
pub fn sales_report_df_01(sample_date: NaiveDate, sample_time: NaiveTime) -> DataFrame {
    sales_report_with_trx_id("TEGUCXAGDE", sample_date, sample_time)
}

#[fixture]
pub fn sales_report_df_02(sample_date: NaiveDate, sample_time: NaiveTime) -> DataFrame {
    sales_report_with_trx_id("other", sample_date, sample_time)
}

fn sales_report_with_trx_id(
    trx_id: &str,
    sample_date: NaiveDate,
    sample_time: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%d.%m.%Y").to_string();
    let time = sample_time.format("%H:%M").to_string();
    df!(
        "Datum" => &[format!("{date}, {time}")],
        "Typ" => &["Verkauf"],
        "Transaktionsnummer" => &[trx_id],
        "Zahlungsmethode" => &["MC"],
        "Menge" => &[1_i64],
        "Beschreibung" => &[" foo "],
        "Kategorie" => &["Alkoholfrei"],
        "Artikelnummer" => &[""],
        "Währung" => &["CHF"],
        "Preis vor Rabatt" => &[16.0],
        "Rabatt" => &[0.0],
        "Preis (brutto)" => &[16.0],
        "Preis (netto)" => &[16.0],
        "Steuer" => &[0.0],
        "Steuersatz" => &[""],
        "Konto" => &["a@b.ch"],
    )
    .expect("valid dataframe sales report data frame")
}

/// Sample record 01 matching the structure of the sumup transaction report csv file
#[fixture]
pub fn transaction_report_df_01(sample_date: NaiveDate, sample_time: NaiveTime) -> DataFrame {
    transaction_report_with_trx_id("TEGUCXAGDE", sample_date, sample_time)
}

#[fixture]
pub fn transaction_report_df_02(sample_date: NaiveDate, sample_time: NaiveTime) -> DataFrame {
    transaction_report_with_trx_id("other", sample_date, sample_time)
}

fn transaction_report_with_trx_id(
    trx_id: &str,
    sample_date: NaiveDate,
    sample_time: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%Y-%m-%d").to_string();
    let time = sample_time.format("%H:%M:%S").to_string();
    df!(
        "Zeitstempel" => &[format!("{date} {time}")],
        "Referenz" => &[trx_id],
        "Transaktionsart" => &["Zahlung"],
        "Status" => &["Erfolgreich"],
        "Beschreibung" => &[" foo "],
        "Betrag" => &[17.0],
        "Gebührenbetrag" => &[0.24],
    )
    .expect("valid dataframe transaction report data frame 02")
}

/// Sample record 01 matching the structure of the intermediate csv file,
/// It is the result of processing `sales_report_df_01` and `transaction_report_df_01`
#[fixture]
pub fn intermediate_df_01(sample_date: NaiveDate, sample_time: NaiveTime) -> DataFrame {
    df!(
        "Account" => &["a@b.ch"],
        "Date" => &[sample_date],
        "Time" => &[sample_time],
        "Type" => &["Sales"],
        "Transaction ID" => &["TEGUCXAGDE"],
        "Payment Method" => &["Card"],
        "Quantity" => &[1_i64],
        "Description" => &["foo"],
        "Currency" => &["CHF"],
        "Price (Gross)" => &[16.0],
        "Price (Net)" => &[16.0],
        "Commission" => &[0.2259],
        "Topic" => &["MiTi"],
        "Owner" => &["LoLa"],
        "Purpose" => &["Consumption"],
        "Comment" => &[AnyValue::Null],
    )
    .expect("valid intermediate dataframe 01")
}

//endregion

//region:02 - from intermediate to details

/// Sample record 02 matching the structure of the intermediate csv file
#[fixture]
pub fn intermediate_df_02(sample_date: NaiveDate) -> DataFrame {
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a@B.ch", "a@B.ch", "a@B.ch", "a@B.ch", "a@B.ch", "a@B.ch", "a@B.ch"],
        "Date" => &[sample_date, sample_date, sample_date, sample_date, sample_date, sample_date, sample_date, sample_date, sample_date, sample_date, sample_date, sample_date],
        "Time" => &["12:32:00", "12:33:00", "12:34:00", "12:35:00", "12:36:00", "12:37:00", "12:40:00", "13:50:00", "13:51:00", "13:52:00", "13:53:00", "13:54:00"],
        "Type" => &["Sales", "Sales", "Sales", "Sales", "Sales", "Sales", "Sales", "Sales", "Sales", "Sales", "Sales", "Sales"],
        "Transaction ID" => &["TEGUCXAGDE", "TEGUCXAGDF", "TEGUCXAGDG", "TEGUCXAGDH", "TEGUCXAGDI", "TEGUCXAGDJ", "EGUCXAGDK", "EGUCXAGDI", "EGUCXAGDJ", "EGUCXAGDK", "EGUCXAGDL", "EGUCXAGDM"],
        "Payment Method" => &["Card", "Cash", "Card", "Card", "Card", "Card", "Card", "Cash", "Card", "Card", "Cash", "Cash"],
        "Quantity" => &[1, 1, 4, 1, 1, 1, 1, 1, 1, 1, 1, 1],
        "Description" => &["Hauptgang, normal", "Kaffee", "Cappuccino", "Schlüsseldepot", "Kulturevent", "Rental fee", "Sold by renter, paid out in cash", "SoFe 1", "SoFe 2", "Recircle Tupper Depot", "Recircle Tupper Depot", "Hauptgang Fleisch  Reduziert"],
        "Currency" => &["CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF"],
        "Price (Gross)" => &[16.0, 3.50, 20.0, 100.0, 400.0, 500.0, 100.0, 10.0, 20.0, 10.0, 20.0, 13.0],
        "Price (Net)" => &[16.0, 3.50, 20.0, 100.0, 400.0, 500.0, 100.0, 10.0, 20.0, 10.0, 20.0, 13.0],
        "Commission" =>[0.24123, 0.0, 0.3, 1.5, 6.0, 7.5, 1.5, 0.0, 0.3, 0.15, 0.0, 0.0],
        "Topic" => &["MiTi", "MiTi", "MiTi", "Deposit", "Culture", "Rental", "Culture", "SoFe", "SoFe", "Packaging", "Packaging", "MiTi"],
        "Owner" => &["MiTi", "LoLa", "LoLa", "", "LoLa", "", "PaidOut", "", "", "", "", "MiTi"],
        "Purpose" => &["Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption"],
        "Comment" => &[None::<String>, None::<String>, None::<String>, None::<String>, None::<String>, None::<String>, None::<String>, None::<String>, None::<String>, None::<String>, None::<String>, None::<String>],
    )
        .expect("valid intermediate dataframe 02")
}

/// Sample record 02 matching the details df, created from `intermediate_df_02`
/// details
#[fixture]
pub fn details_df_02(sample_date: NaiveDate) -> DataFrame {
    df!(
        "Date" => &[sample_date],
        "SU Cash" => &[Some(46.5)],
        "SU Card" => &[Some(1166.0)],
        "SU Total" => &[Some(1212.5)],
        "SU Tips" => &[0.0],
        "MiTi_Cash" => &[Some(16.5)],
        "MiTi_Card" => &[Some(36.0)],
        "MiTi Total" => &[52.5],
        "Cafe_Cash" => &[None::<f64>],
        "Cafe_Card" => &[None::<f64>],
        "Cafe Total" => &[0.0],
        "Culture_Cash" => &[None::<f64>],
        "Culture_Card" => &[500.0],
        "Culture Total" => &[500.0],
        "Culture (LoLa) Cash" => &[None::<f64>],
        "Culture (LoLa) Card" => &[400.0],
        "Culture (LoLa) Total" => &[400.0],
        "Culture (PaidOut) Cash" => &[None::<f64>],
        "Culture (PaidOut) Card" => &[100.0],
        "Culture (PaidOut) Total" => &[100.0],
        "Verm_Cash" => &[None::<f64>],
        "Verm_Card" => &[None::<f64>],
        "Verm Total" => &[0.0],
        "Packaging_Cash" => &[Some(20.0)],
        "Packaging_Card" => &[Some(10.0)],
        "Packaging Total" => &[Some(30.0)],
        "Deposit_Cash" => &[None::<f64>],
        "Deposit_Card" => &[Some(100.0)],
        "Deposit Total" => &[100.0],
        "Rental_Cash" => &[None::<f64>],
        "Rental_Card" => &[500.0],
        "Rental Total" => &[500.0],
        "SoFe_Cash" => &[Some(10.0)],
        "SoFe_Card" => &[Some(20.0)],
        "SoFe Total" => &[30.0],
        "Gross Cash" => &[Some(46.5)],
        "Tips_Cash" => &[None::<f64>],
        "SumUp Cash" => &[Some(46.5)],
        "Gross Card" => &[Some(1166.0)],
        "Tips_Card" => &[None::<f64>],
        "SumUp Card" => &[Some(1166.0)],
        "Gross Total" => &[Some(1212.5)],
        "Tips Total" => &[0.0],
        "SumUp Total" => &[Some(1212.5)],
        "Gross Card MiTi" => &[36.0],
        "MiTi_Commission" => &[Some(0.24)],
        "Net Card MiTi" => &[35.76],
        "Gross Card LoLa" => &[Some(1130.0)],
        "LoLa_Commission" => &[Some(17.25)],
        "LoLa_Commission_MiTi" => &[0.3],
        "Net Card LoLa" => &[Some(1112.75)],
        "Gross Card Total" => &[Some(1166.0)],
        "Total Commission" => &[Some(17.49)],
        "Net Card Total" => &[Some(1148.51)],
        "Net Payment SumUp MiTi" => &[35.46],
        "MiTi_Tips_Cash" => &[None::<f64>],
        "MiTi_Tips_Card" => &[None::<f64>],
        "MiTi_Tips" => &[None::<f64>],
        "Cafe_Tips" => &[None::<f64>],
        "Culture_Tips" => &[None::<f64>],
        "Verm_Tips" => &[None::<f64>],
        "Gross MiTi (MiTi)" => &[Some(29.0)],
        "Gross MiTi (LoLa)" => &[Some(23.5)],
        "Gross MiTi (MiTi) Card" => &[Some(16.0)],
        "Net MiTi (MiTi) Card" => &[15.76],
        "Net MiTi (LoLa)" => &[23.2],
        "Contribution MiTi" => &[4.64],
        "Net MiTi (LoLA) - Share LoLa" => &[18.56],
        "Sponsored Reductions" => &[2.0],
        "Debt to MiTi" => &[18.9],
        "Income LoLa MiTi" => &[18.86],
        "PaidOut Sumup" => &[1148.51],
        "MealCount_Regular" => &[1_i64],
        "MealCount_Reduced" => &[1_i64],
        "MealCount_Children" => &[None::<i64>],
        "MealCount_Praktikum" => &[None::<i64>],
        "Total Praktikum" => &[None::<i64>],
    )
    .expect("valid details dataframe 02")
}

//endregion

//region:03 - from details to accounting / miti

/// Sample record 03 matching the details dataframe created from the intermediate csv file
/// accounting
/// miti
#[fixture]
pub fn details_df_03(sample_date: NaiveDate) -> DataFrame {
    df!(
        "Date" => &[sample_date],
        "SU Cash" => &[289.0],
        "SU Card" => &[1354.0],
        "SU Total" => &[1643.0],
        "SU Tips" => &[5.0],
        "MiTi_Cash" => &[123.0],
        "MiTi_Card" => &[191.0],
        "MiTi Total" => &[314.0],
        "Cafe_Cash" => &[29.5],
        "Cafe_Card" => &[20.0],
        "Cafe Total" => &[49.5],
        "Culture_Cash" => &[0.0],
        "Culture_Card" => &[500.0],
        "Culture Total" => &[500.0],
        "Culture (LoLa) Cash" => &[0.0],
        "Culture (LoLa) Card" => &[400.0],
        "Culture (LoLa) Total" => &[400.0],
        "Culture (PaidOut) Cash" => &[0.0],
        "Culture (PaidOut) Card" => &[100.0],
        "Culture (PaidOut) Total" => &[100.0],
        "Verm_Cash" => &[102.5],
        "Verm_Card" => &[12.0],
        "Verm Total" => &[114.5],
        "Packaging_Cash" => &[20.0],
        "Packaging_Card" => &[10.0],
        "Packaging Total" => &[30.0],
        "Deposit_Cash" => &[0.0],
        "Deposit_Card" => &[100.0],
        "Deposit Total" => &[100.0],
        "Rental_Cash" => &[0.0],
        "Rental_Card" => &[500.0],
        "Rental Total" => &[500.0],
        "SoFe_Cash" => &[10.0],
        "SoFe_Card" => &[20.0],
        "SoFe Total" => &[30.0],
        "Gross Cash" => &[685.0],
        "Tips_Cash" => &[4.0],
        "SumUp Cash" => &[289.0],
        "Gross Card" => &[1353.0],
        "Tips_Card" => &[1.0],
        "Gross Total" => &[1628.0],
        "Tips Total" => &[5.0],
        "SumUp Total" => &[1643.0],
        "Gross Card MiTi" => &[191.0],
        "MiTi_Commission" => &[2.75],
        "Net Card MiTi" => &[188.25],
        "Gross Card LoLa" => &[1162.0],
        "LoLa_Commission" => &[17.99],
        "LoLa_Commission_MiTi" => &[0.44],
        "Net Card LoLa" => &[1144.01],
        "Gross Card Total" => &[1353],
        "Total Commission" => &[20.24],
        "Net Card Total" => &[1412.76],
        "Net Payment SumUp MiTi" => &[187.81],
        "MiTi_Tips_Cash" => &[0.5],
        "MiTi_Tips_Card" => &[1.0],
        "MiTi_Tips" => &[1.5],
        "Cafe_Tips" => &[3.5],
        "Culture_Tips" => &[0.0],
        "Verm_Tips" => &[0.0],
        "Gross MiTi (MiTi)" => &[261.0],
        "Gross MiTi (LoLa)" => &[53.0],
        "Gross MiTi (MiTi) Card" => &[167.0],
        "Net MiTi (MiTi) Card" => &[164.25],
        "Net MiTi (LoLa)" => &[52.56],
        "Contribution MiTi" => &[10.51],
        "Net MiTi (LoLA) - Share LoLa" => &[42.05],
        "Sponsored Reductions" => &[2.0],
        "Debt to MiTi" => &[147.76],
        "Income LoLa MiTi" => &[42.49],
        "PaidOut Sumup" => &[1413.76],
        "MealCount_Regular" => &[14],
        "MealCount_Reduced" => &[0],
        "MealCount_Children" => &[1],
        "MealCount_Praktikum" => &[1],
        "Total Praktikum" => &[11.0],
    )
    .expect("valid details dataframe 02")
}

/// Sample record 03 matching the accounting and reconcoliation dataframes created from `details_df_03`
#[fixture]
pub fn accounting_df_03(sample_date: NaiveDate) -> DataFrame {
    df!(
        "Date" => &[sample_date],
        "Payment SumUp" => &[1413.76],
        "Total Cash Debit" => &[462.0],
        "Total Card Debit" => &[1162.0],
        "10000/23050" => &[0.0],
        "10000/30200" => &[29.5],
        "10000/30700" => &[102.5],
        "10000/30810" => &[10.0],
        "10000/31000" => &[0.0],
        "10000/32000" => &[0.0],
        "10000/46000" => &[20.0],
        "10000/20121" => &[0.0],
        "10920/20121" => &[100.0],
        "20121/10000" => &[100.0],
        "10920/23050" => &[100.0],
        "10920/30200" => &[20.0],
        "10920/30700" => &[12.0],
        "10920/30810" => &[20.0],
        "10920/31000" => &[500.0],
        "10920/32000" => &[400.0],
        "10920/46000" => &[10.0],
        "10920/20051" => &[189.25],
        "10920/10910" => &[0.0],
        "68450/10920" => &[17.99],
        "59991/20051" => &[2.0],
        "59991/20120" => &[11.0],
        "20051/10930" => &[147.76],
        "20051/30500" => &[42.49],
        "10930/10100" => &[147.76],
    )
    .expect("Valid accounting df 03")
}

/// Sample record 03 matching the miti dataframe created from `details_df_03`
#[fixture]
pub fn miti_df_03(sample_date: NaiveDate) -> DataFrame {
    df!(
        "Datum" => &[sample_date],
        "Hauptgang" => &[14],
        "Reduziert" => &[1],
        "Kind" => &[1],
        "Küche" => &[Some(261.0)],
        "Total Bar" => &[Some(53.0)],
        "Anteil LoLa" => &[Some(42.4)],
        "Anteil MiTi" => &[Some(10.6)],
        "Einnahmen barz." => &[123.5],
        "davon TG barz." => &[Some(0.5)],
        "Einnahmen Karte" => &[192.0],
        "davon TG Karte" => &[Some(1.0)],
        "Total Einnahmen (oT)" => &[314.0],
        "Kommission Bar" => &[0.44],
        "Netto Bar" => &[52.56],
        "Karte MiTi" => &[Some(167.0)],
        "Kommission MiTi" => &[2.75],
        "Netto Karte MiTi" => &[164.25],
        "Net Total Karte" => &[187.81],
        "Verkauf LoLa (80%)" => &[-42.05],
        "Gesponsort" => &[2.0],
        "Überweisung" => &[147.76],
    )
    .expect("Valid miti df 03")
}

/// Sample record 03 matching the miti dataframe created from `details_df_03`
#[fixture]
pub fn reconciliation_df_03(sample_date: NaiveDate) -> DataFrame {
    df!(
        "Datum" => &[sample_date],
        "Cafe Cash" => &[29.5],
        "Cafe Card" => &[20.0],
        "Cafe Tips" => &[3.5],
        "Culture Cash" => &[0.0],
        "Culture Card" => &[500.0],
        "Culture Tips" => &[0.0],
        "PaidOut" => &[100.0],
    )
    .expect("Valid reconciliation df 03")
}

//endregion

//region:04 - from intermediate to details - validating total row

#[fixture]
pub fn sample_date2() -> NaiveDate {
    NaiveDate::parse_from_str("25.3.23", "%d.%m.%y").expect("valid date")
}

#[fixture]
pub fn sample_date3() -> NaiveDate {
    NaiveDate::parse_from_str("26.3.2023", "%d.%m.%Y").expect("valid date")
}

#[fixture]
pub fn sample_date_lom() -> NaiveDate {
    NaiveDate::parse_from_str("31.3.2023", "%d.%m.%Y").expect("valid date")
}

#[fixture]
pub fn intermediate_df_04(
    sample_date: NaiveDate,
    sample_date2: NaiveDate,
    sample_date3: NaiveDate,
) -> DataFrame {
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch"],
        "Date" => &[sample_date, sample_date2, sample_date3],
        "Time" => &["21:00:00", "13:47:00", "12:30:00"],
        "Type" => &["Sales", "Sales", "Sales"],
        "Transaction ID" => &["TEGUCXAGDE", "TEGUCXAGDE", "TEGUCXAGDE"],
        "Payment Method" => &["Cash", "Card", "Cash"],
        "Quantity" => &[1_i64, 3_i64, 1_i64],
        "Description" => &["foo", "Kindermenü", "Hauptgang Vegi Praktikum"],
        "Currency" => &["CHF", "CHF", "CHF"],
        "Price (Gross)" => &[489.1, 20.0, 11.0],
        "Price (Net)" => &[489.1, 20.0, 11.0],
        "Commission" => &[0.0, 0.3, 0.0],
        "Topic" => &["Culture", "MiTi", "MiTi"],
        "Owner" => &["LoLa", "MiTi", "MiTi"],
        "Purpose" => &["Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 03")
}

#[fixture]
pub fn details_df_04(
    sample_date: NaiveDate,
    sample_date2: NaiveDate,
    sample_date3: NaiveDate,
) -> DataFrame {
    df!(
        "Date" => &[Some(sample_date), Some(sample_date2), Some(sample_date3), None],
        "SU Cash" => &[Some(489.1), Some(0.0), Some(11.0), Some(500.1)],
        "SU Card" => &[Some(0.0), Some(20.0), Some(0.0), Some(20.0)],
        "SU Total" => &[Some(489.1), Some(20.0), Some(11.0), Some(520.1)],
        "SU Tips" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "MiTi_Cash" => &[None::<f64>, None::<f64>, Some(11.0), Some(11.0)],
        "MiTi_Card" => &[None::<f64>, Some(20.0), None::<f64>, Some(20.0)],
        "MiTi Total" =>&[Some(0.0), Some(20.0), Some(11.0), Some(31.0)],
        "Cafe_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Cafe_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Cafe Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Culture_Cash" => &[Some(489.1), None::<f64>, None::<f64>, Some(489.1)],
        "Culture_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Culture Total" => &[Some(489.1), Some(0.0), Some(0.0), Some(489.1)],
        "Culture (LoLa) Cash" => &[Some(489.1), None::<f64>, None::<f64>, Some(489.1)],
        "Culture (LoLa) Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Culture (LoLa) Total" => &[Some(489.1), Some(0.0), Some(0.0), Some(489.1)],
        "Culture (PaidOut) Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Culture (PaidOut) Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Culture (PaidOut) Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Verm_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Verm_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Verm Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Packaging_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Packaging_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Packaging Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Deposit_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Deposit_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Deposit Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Rental_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Rental_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Rental Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "SoFe_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "SoFe_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "SoFe Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Gross Cash" => &[Some(489.1), Some(0.0), Some(11.0), Some(500.1)],
        "Tips_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "SumUp Cash" => &[Some(489.1), Some(0.0), Some(11.0), Some(500.1)],
        "Gross Card" => &[Some(0.0), Some(20.0), Some(0.0), Some(20.0)],
        "Tips_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "SumUp Card" => &[Some(0.0), Some(20.0), Some(0.0), Some(20.0)],
        "Gross Total" => &[Some(489.1), Some(20.0), Some(11.0), Some(520.1)],
        "Tips Total" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "SumUp Total" => &[Some(489.1), Some(20.0), Some(11.0), Some(520.1)],
        "Gross Card MiTi" => &[Some(0.0), Some(20.0), Some(0.0), Some(20.0)],
        "MiTi_Commission" => &[None::<f64>, Some(0.3), Some(0.0),  Some(0.3)],
        "Net Card MiTi" => &[Some(0.0), Some(19.7), Some(0.0), Some(19.7)],
        "Gross Card LoLa" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "LoLa_Commission" => &[Some(0.0), None::<f64>, None::<f64>, Some(0.0)],
        "LoLa_Commission_MiTi" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Net Card LoLa" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Gross Card Total" => &[Some(0.0), Some(20.0), Some(0.0), Some(20.0)],
        "Total Commission" => &[Some(0.0), Some(0.3), Some(0.0), Some(0.3)],
        "Net Card Total" => &[Some(0.0), Some(19.7), Some(0.0), Some(19.7)],
        "Net Payment SumUp MiTi" => &[Some(0.0), Some(19.7), Some(0.0), Some(19.7)],
        "MiTi_Tips_Cash" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "MiTi_Tips_Card" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "MiTi_Tips" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Cafe_Tips" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Culture_Tips" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Verm_Tips" => &[None::<f64>, None::<f64>, None::<f64>, Some(0.0)],
        "Gross MiTi (MiTi)" => &[None::<f64>, Some(20.0), Some(11.0), Some(31.0)],
        "Gross MiTi (LoLa)" => &[None::<f64>, None::<f64>,None::<f64>,  Some(0.0)],
        "Gross MiTi (MiTi) Card" => &[None::<f64>, Some(20.0), None::<f64>, Some(20.0)],
        "Net MiTi (MiTi) Card" => &[Some(0.0), Some(19.7), Some(0.0), Some(19.7)],
        "Net MiTi (LoLa)" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Contribution MiTi" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Net MiTi (LoLA) - Share LoLa" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Sponsored Reductions" =>[Some(0.0), Some(0.0), Some(2.0), Some(2.0)],
        "Debt to MiTi" => &[Some(0.0), Some(19.7), Some(2.0), Some(21.7)],
        "Income LoLa MiTi" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "PaidOut Sumup" =>&[Some(0.0), Some(19.7), Some(0.0), Some(19.7)],
        "MealCount_Regular" => &[None::<i64>, None::<i64>, None::<i64>, Some(0)],
        "MealCount_Reduced" => &[None::<i64>, None::<i64>, None::<i64>, Some(0)],
        "MealCount_Children" => &[None::<i64>, Some(3), None::<i64>, Some(3)],
        "MealCount_Praktikum" => &[None::<i64>, None::<i64>, Some(1), Some(1)],
        "Total Praktikum" => &[None::<f64>, None::<f64>, Some(11.0), Some(11.0)],
    )
    .expect("valid details dataframe 04")
}

//end region

//region:05 closing

#[fixture]
pub fn journal_df_01() -> DataFrame {
    df!(
        "Date" => &["2025-01-01", "2025-05-16", "2025-07-20"],
        "Description" => &["Posting 1", "Posting 2", "Posting 3"],
        "Debit" => &["10100", "36000", "30100"],
        "Credit" => &["30100", "30700", "31000"],
        "Amount" => &[1000.0, 200.0, 100.0],
    )
    .expect("valid journal dataframe 01")
}

#[fixture]
pub fn aggregated_df_01_202505() -> DataFrame {
    df!(
       "Group" => ["Ertrag Restauration", "Spenden"],
       "Budget 2025" => [30.01, 360.01],
       "1.1.-31.5.25" => [1200.0, -200.0],
       "Verbleibend" => [1169.99, -560.01],
    )
    .expect("valid journal dataframe 01")
}

#[fixture]
pub fn aggregated_df_01_202507() -> DataFrame {
    df!(
       "Group" => ["Ertrag Restauration", "Ertrag Vermietungen", "Spenden"],
       "Budget 2025" => [30.01, 31.01, 360.01],
       "1.1.-31.7.25" => [1100.0, 100.0, -200.0],
       "Verbleibend" => [1069.99, 68.99, -560.01],
    )
    .expect("valid journal dataframe 01")
}

//end region

// region:06 banana details

#[fixture]
pub fn intermediate_df_06(
    sample_date: NaiveDate,
    sample_date2: NaiveDate,
    sample_time: NaiveTime,
) -> DataFrame {
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch"],
        "Date" => &[sample_date, sample_date, sample_date, sample_date2, sample_date2],
        "Time" => &[sample_time, sample_time, sample_time, sample_time, sample_time],
        "Type" => &["Sales", "Sales", "Sales", "Sales", "Sales"],
        "Transaction ID" => &["T1", "T2", "T3", "T4", "T5"],
        "Payment Method" => &["Cash", "Card", "Cash", "Cash", "Card"],
        "Quantity" => &[1_i64, 1_i64, 1_i64, 1_i64, 1_i64],
        "Description" => &["Hauptgang Vegi Standard", "Rental A", "Rental B", "Rental C", "Rental D"],
        "Currency" => &["CHF", "CHF", "CHF", "CHF", "CHF"],
        "Price (Gross)" => &[13.0, 400.0, 600.0, 100.0, 200.0],
        "Price (Net)" => &[13.0, 400.0, 600.0, 100.0, 200.0],
        "Commission" => &[0.0, 6.0, 0.0, 0.0, 3.0],
        "Topic" => &["MiTi", "Rental", "Rental", "Rental", "Rental"],
        "Owner" => &["MiTi", "", "", "", ""],
        "Purpose" => &["Consumption", "Consumption", "Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 06")
}

#[fixture]
pub fn details_df_06(sample_date: NaiveDate, sample_date2: NaiveDate) -> DataFrame {
    df!(
        "Date" => &[Some(sample_date), Some(sample_date2)],
        "SU Cash" => &[Some(613.0), Some(100.0)],
        "SU Card" => &[Some(400.0), Some(200.0)],
        "SU Total" => &[Some(1013.0), Some(300.0)],
        "SU Tips" => &[0.0, 0.0],
        "MiTi_Cash" => &[Some(13.0), None::<f64>],
        "MiTi_Card" => &[None::<f64>, None::<f64>],
        "MiTi Total" => &[13.0, 0.0],
        "Cafe_Cash" => &[None::<f64>, None::<f64>],
        "Cafe_Card" => &[None::<f64>, None::<f64>],
        "Cafe Total" => &[0.0, 0.0],
        "Culture_Cash" => &[None::<f64>, None::<f64>],
        "Culture_Card" => &[None::<f64>, None::<f64>],
        "Culture Total" => &[0.0, 0.0],
        "Culture (LoLa) Cash" => &[None::<f64>, None::<f64>],
        "Culture (LoLa) Card" => &[None::<f64>, None::<f64>],
        "Culture (LoLa) Total" => &[Some(0.0), Some(0.0)],
        "Culture (PaidOut) Cash" => &[None::<f64>, None::<f64>],
        "Culture (PaidOut) Card" => &[None::<f64>, None::<f64>],
        "Culture (PaidOut) Total" => &[Some(0.0), Some(0.0)],
        "Verm_Cash" => &[None::<f64>, None::<f64>],
        "Verm_Card" => &[None::<f64>, None::<f64>],
        "Verm Total" => &[0.0, 0.0],
        "Packaging_Cash" => &[None::<f64>, None::<f64>],
        "Packaging_Card" => &[None::<f64>, None::<f64>],
        "Packaging Total" => &[0.0, 0.0],
        "Deposit_Cash" => &[None::<f64>, None::<f64>],
        "Deposit_Card" => &[None::<f64>, None::<f64>],
        "Deposit Total" => &[0.0, 0.0],
        "Rental_Cash" => &[600.0, 100.0],
        "Rental_Card" => &[400.0, 200.0],
        "Rental Total" => &[1000.0, 300.0],
        "SoFe_Cash" => &[None::<f64>, None::<f64>],
        "SoFe_Card" => &[None::<f64>, None::<f64>],
        "SoFe Total" => &[0.0, 0.0],
        "Gross Cash" => &[Some(613.0), Some(100.0)],
        "Tips_Cash" => &[None::<f64>, None::<f64>],
        "SumUp Cash" => &[Some(613.0), Some(100.0)],
        "Gross Card" => &[Some(400.0), Some(200.0)],
        "Tips_Card" => &[None::<f64>, None::<f64>],
        "SumUp Card" => &[Some(400.0), Some(200.0)],
        "Gross Total" => &[Some(1013.0), Some(300.0)],
        "Tips Total" => &[0.0, 0.0],
        "SumUp Total" => &[Some(1013.0), Some(300.0)],
        "Gross Card MiTi" => &[0.0, 0.0],
        "MiTi_Commission" => &[Some(0.0), None::<f64>],
        "Net Card MiTi" => &[0.0, 0.0],
        "Gross Card LoLa" => &[400.0, 200.0],
        "LoLa_Commission" => &[Some(6.0), Some(3.0)],
        "LoLa_Commission_MiTi" => &[None::<f64>, None::<f64>],
        "Net Card LoLa" => &[(Some(394.0)), Some(197.0)],
        "Gross Card Total" => &[Some(400.0), Some(200.0)],
        "Total Commission" => &[Some(6.0), Some(3.0)],
        "Net Card Total" => &[Some(394.0), Some(197.0)],
        "Net Payment SumUp MiTi" => &[0.0, 0.0],
        "MiTi_Tips_Cash" => &[None::<f64>, None::<f64>],
        "MiTi_Tips_Card" => &[None::<f64>, None::<f64>],
        "MiTi_Tips" => &[None::<f64>, None::<f64>],
        "Cafe_Tips" => &[None::<f64>, None::<f64>],
        "Culture_Tips" => &[None::<f64>, None::<f64>],
        "Verm_Tips" => &[None::<f64>, None::<f64>],
        "Gross MiTi (MiTi)" => &[Some(13.0), None::<f64>],
        "Gross MiTi (LoLa)" => &[None::<f64>, None::<f64>],
        "Gross MiTi (MiTi) Card" => &[None::<f64>, None::<f64>],
        "Net MiTi (MiTi) Card" => &[0.0, 0.0],
        "Net MiTi (LoLa)" => &[0.0, 0.0],
        "Contribution MiTi" => &[0.0, 0.0],
        "Net MiTi (LoLA) - Share LoLa" => &[0.0, 0.0],
        "Sponsored Reductions" => &[0.0, 0.0],
        "Debt to MiTi" => &[0.0, 0.0],
        "Income LoLa MiTi" => &[0.0, 0.0],
        "PaidOut Sumup" => &[Some(394.0), Some(197.0)],
        "MealCount_Regular" => &[Some(1_i64), None::<i64>],
        "MealCount_Reduced" => &[None::<i64>, None::<i64>],
        "MealCount_Children" => &[None::<i64>, None::<i64>],
        "MealCount_Praktikum" => &[None::<i64>, None::<i64>],
        "Total Praktikum" => &[None::<i64>, None::<i64>],
    )
    .expect("valid details dataframe 06")
}

#[fixture]
pub fn accounting_df_06(sample_date: NaiveDate, sample_date2: NaiveDate) -> DataFrame {
    df!(
        "Date" => &[sample_date, sample_date2],
        "Payment SumUp" => &[394.0, 197.0],
        "Total Cash Debit" => &[600.0, 100.0],
        "Total Card Debit" => &[400.0, 200.0],
        "10000/23050" => &[None::<f64>, None::<f64>],
        "10000/30200" => &[None::<f64>, None::<f64>],
        "10000/30700" => &[None::<f64>, None::<f64>],
        "10000/30810" => &[None::<f64>, None::<f64>],
        "10000/31000" => &[600.0, 100.0],
        "10000/32000" => &[None::<f64>, None::<f64>],
        "10000/46000" => &[None::<f64>, None::<f64>],
        "10000/20121" => &[None::<f64>, None::<f64>],
        "10920/20121" => &[None::<f64>, None::<f64>],
        "20121/10000" => &[0.0, 0.0],
        "10920/23050" => &[None::<f64>, None::<f64>],
        "10920/30200" => &[None::<f64>, None::<f64>],
        "10920/30700" => &[None::<f64>, None::<f64>],
        "10920/30810" => &[None::<f64>, None::<f64>],
        "10920/31000" => &[400.0, 200.0],
        "10920/32000" => &[None::<f64>, None::<f64>],
        "10920/46000" => &[None::<f64>, None::<f64>],
        "10920/20051" => &[0.0, 0.0],
        "10920/10910" => &[0.0, 0.0],
        "68450/10920" => &[6.0, 3.0],
        "59991/20051" => &[0.0, 0.0],
        "59991/20120" => &[None::<f64>, None::<f64>],
        "20051/10930" => &[0.0, 0.0],
        "20051/30500" => &[0.0, 0.0],
        "10930/10100" => &[0.0, 0.0],
    )
    .expect("Valid accounting df 06")
}

#[fixture]
pub fn banana_df_06(sample_date_lom: NaiveDate) -> DataFrame {
    df!(
    "Datum" => &[sample_date_lom, sample_date_lom, sample_date_lom],
    "Beleg" => &["", "", ""],
    "Rechnung" => &["", "", ""],
    "Beschreibung" => &["SU Vermietungen bar", "SU Vermietungen Karte", "SU Kartenkommission"],
    "KtSoll" => &["10000", "10920", "68450"],
    "KtHaben" => &["31000", "31000", "10920"],
    "Anzahl" => &["", "", ""],
    "Einheit" => &["", "", ""],
    "Preis/Einheit" => &["", "", ""],
    "Betrag CHF" => &[700.0, 600.0, 9.0],
    )
    .expect("Valid banana df 06")
}

#[fixture]
pub fn banana_df_ext_06(
    sample_date: NaiveDate,
    sample_date2: NaiveDate,
    sample_date_lom: NaiveDate,
) -> DataFrame {
    df!(
        "Datum" => &[sample_date, sample_date, sample_date2, sample_date2, sample_date_lom],
        "Beleg" => &["", "", "", "", ""],
        "Rechnung" => &["", "", "", "", ""],
        "Beschreibung" => &["Rental A", "Rental B", "Rental C", "Rental D", "SU Kartenkommission"],
        "KtSoll" => &["10920", "10000", "10000", "10920", "68450"],
        "KtHaben" => &["31000", "31000", "31000", "31000", "10920"],
        "Anzahl" => &["", "", "", "", ""],
        "Einheit" => &["", "", "", "", ""],
        "Preis/Einheit" => &["", "", "", "", ""],
        "Betrag CHF" => &[400.0, 600.0, 100.0, 200.0, 9.0],
    )
    .expect("Valid banana df ext 06")
}

//end region

//region:07

#[fixture]
pub fn sales_report_df_07(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_minus_5: NaiveTime,
    sample_time_plus_5: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%d.%m.%Y").to_string();
    let time1 = sample_time_minus_5.format("%H:%M").to_string();
    let time2 = sample_time.format("%H:%M").to_string();
    let time3 = sample_time_plus_5.format("%H:%M").to_string();
    df!(
    	"Datum" => &[format!("{date}, {time1}"), format!("{date}, {time2}"), format!("{date}, {time3}")],
        "Typ" => &["Verkauf", "Verkauf", "Verkauf"],
        "Transaktionsnummer" => &["T1", "T2", "T3"],
        "Zahlungsmethode" => &["Bar", "MC", "Bar"],
        "Menge" => &[1_i64, 1_i64, 1_i64],
        "Beschreibung" => &["SCHICHTWECHSEL", "Kaffee", "SCHICHTWECHSEL"],
        "Kategorie" => &["Schichtwechsel", "Heissgetränke", "Schichtwechsel"],
        "Artikelnummer" => &["", "", ""],
        "Währung" => &["CHF", "CHF", "CHF"],
        "Preis vor Rabatt" => &[0.01, 3.50, 0.01],
        "Rabatt" => &[0.0, 0.0, 0.0],
        "Preis (brutto)" => &[0.01, 3.50, 0.01],
        "Preis (netto)" => &[0.01, 3.50, 0.01],
        "Steuer" => &[0.0, 0.0, 0.0],
        "Steuersatz" => &["", "", ""],
        "Konto" => &["a@b.ch", "a@b.ch", "a@b.ch"],
    )
    .expect("valid dataframe sales report data frame 01")
}

#[fixture]
pub fn transaction_report_df_07(sample_date: NaiveDate, sample_time: NaiveTime) -> DataFrame {
    let date = sample_date.format("%Y-%m-%d").to_string();
    let time2 = sample_time.format("%H:%M:%S").to_string();
    df!(
        "Zeitstempel" => &[format!("{date} {time2}")],
        "Referenz" => &["T2"],
        "Transaktionsart" => &["Zahlung"],
        "Status" => &["Erfolgreich"],
        "Beschreibung" => &["Kaffee"],
        "Betrag" => &[3.5],
        "Gebührenbetrag" => &[0.05],
    )
    .expect("valid dataframe transaction report data frame 07")
}

#[fixture]
pub fn intermediate_df_07(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_minus_5: NaiveTime,
    sample_time_plus_5: NaiveTime,
) -> DataFrame {
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch"],
        "Date" => &[sample_date, sample_date, sample_date],
        "Time" => &[sample_time_minus_5, sample_time, sample_time_plus_5],
        "Type" => &["Sales", "Sales", "Sales"],
        "Transaction ID" => &["T1", "T2", "T3"],
        "Payment Method" => &["Cash", "Card", "Cash"],
        "Quantity" => &[1_i32, 1_i32, 1_i32 ],
        "Description" => &["SCHICHTWECHSEL", "Kaffee", "SCHICHTWECHSEL"],
        "Currency" => &["CHF", "CHF", "CHF"],
        "Price (Gross)" => &[0.0, 3.5, 0.0],
        "Price (Net)" => &[0.0, 3.5, 0.0],
        "Commission" => &[None, Some(0.05), None],
        "Topic" => &["MiTi", "MiTi", "MiTi"],
        "Owner" => &["LoLa", "LoLa", "LoLa"],
        "Purpose" => &["Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 07")
}

//end region

// region:08 banana details paidout

#[fixture]
pub fn intermediate_df_08(
    sample_date: NaiveDate,
    sample_date2: NaiveDate,
    sample_time: NaiveTime,
) -> DataFrame {
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch"],
        "Date" => &[sample_date, sample_date, sample_date, sample_date2, sample_date2],
        "Time" => &[sample_time, sample_time, sample_time, sample_time, sample_time],
        "Type" => &["Sales", "Sales", "Sales", "Sales", "Sales"],
        "Transaction ID" => &["T1", "T2", "T3", "T4", "T5"],
        "Payment Method" => &["Cash", "Card", "Cash", "Cash", "Card"],
        "Quantity" => &[1_i32, 1_i32, 1_i32, 1_i32, 1_i32],
        "Description" => &["Hauptgang Vegi Standard", "Buffet 1 (PO)", "Buffet 1 (PO)", "Buffet 2 (PO)", "Buffet 2 (PO)"],
        "Currency" => &["CHF", "CHF", "CHF", "CHF", "CHF"],
        "Price (Gross)" => &[13.0, 400.0, 600.0, 100.0, 200.0],
        "Price (Net)" => &[13.0, 400.0, 600.0, 100.0, 200.0],
        "Commission" => &[0.0, 6.0, 0.0, 0.0, 3.0],
        "Topic" => &["MiTi", "Culture", "Culture", "Culture", "Culture"],
        "Owner" => &["MiTi", "PaidOut", "PaidOut", "PaidOut", "PaidOut"],
        "Purpose" => &["Consumption", "Consumption", "Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 08")
}

#[fixture]
pub fn details_df_08(sample_date: NaiveDate, sample_date2: NaiveDate) -> DataFrame {
    df!(
        "Date" => &[Some(sample_date), Some(sample_date2)],
        "SU Cash" => &[Some(613.0), Some(100.0)],
        "SU Card" => &[Some(400.0), Some(200.0)],
        "SU Total" => &[Some(1013.0), Some(300.0)],
        "SU Tips" => &[0.0, 0.0],
        "MiTi_Cash" => &[Some(13.0), None::<f64>],
        "MiTi_Card" => &[None::<f64>, None::<f64>],
        "MiTi Total" => &[13.0, 0.0],
        "Cafe_Cash" => &[None::<f64>, None::<f64>],
        "Cafe_Card" => &[None::<f64>, None::<f64>],
        "Cafe Total" => &[0.0, 0.0],
        "Culture_Cash" => &[600.0, 100.0],
        "Culture_Card" => &[400.0, 200.0],
        "Culture Total" => &[1000.0, 300.0],
        "Culture (LoLa) Cash" => &[None::<f64>, None::<f64>],
        "Culture (LoLa) Card" => &[None::<f64>, None::<f64>],
        "Culture (LoLa) Total" => &[0.0, 0.0],
        "Culture (PaidOut) Cash" => &[600.0, 100.0],
        "Culture (PaidOut) Card" => &[400.0, 200.0],
        "Culture (PaidOut) Total" => &[1000.0, 300.0],
        "Verm_Cash" => &[None::<f64>, None::<f64>],
        "Verm_Card" => &[None::<f64>, None::<f64>],
        "Verm Total" => &[0.0, 0.0],
        "Packaging_Cash" => &[None::<f64>, None::<f64>],
        "Packaging_Card" => &[None::<f64>, None::<f64>],
        "Packaging Total" => &[0.0, 0.0],
        "Deposit_Cash" => &[None::<f64>, None::<f64>],
        "Deposit_Card" => &[None::<f64>, None::<f64>],
        "Deposit Total" => &[0.0, 0.0],
        "Rental_Cash" => &[None::<f64>, None::<f64>],
        "Rental_Card" => &[None::<f64>, None::<f64>],
        "Rental Total" => &[0.0, 0.0],
        "SoFe_Cash" => &[None::<f64>, None::<f64>],
        "SoFe_Card" => &[None::<f64>, None::<f64>],
        "SoFe Total" => &[0.0, 0.0],
        "Gross Cash" => &[Some(613.0), Some(100.0)],
        "Tips_Cash" => &[None::<f64>, None::<f64>],
        "SumUp Cash" => &[Some(613.0), Some(100.0)],
        "Gross Card" => &[Some(400.0), Some(200.0)],
        "Tips_Card" => &[None::<f64>, None::<f64>],
        "SumUp Card" => &[Some(400.0), Some(200.0)],
        "Gross Total" => &[Some(1013.0), Some(300.0)],
        "Tips Total" => &[0.0, 0.0],
        "SumUp Total" => &[Some(1013.0), Some(300.0)],
        "Gross Card MiTi" => &[0.0, 0.0],
        "MiTi_Commission" => &[Some(0.0), None::<f64>],
        "Net Card MiTi" => &[0.0, 0.0],
        "Gross Card LoLa" => &[400.0, 200.0],
        "LoLa_Commission" => &[Some(6.0), Some(3.0)],
        "LoLa_Commission_MiTi" => &[None::<f64>, None::<f64>],
        "Net Card LoLa" => &[(Some(394.0)), Some(197.0)],
        "Gross Card Total" => &[Some(400.0), Some(200.0)],
        "Total Commission" => &[Some(6.0), Some(3.0)],
        "Net Card Total" => &[Some(394.0), Some(197.0)],
        "Net Payment SumUp MiTi" => &[0.0, 0.0],
        "MiTi_Tips_Cash" => &[None::<f64>, None::<f64>],
        "MiTi_Tips_Card" => &[None::<f64>, None::<f64>],
        "MiTi_Tips" => &[None::<f64>, None::<f64>],
        "Cafe_Tips" => &[None::<f64>, None::<f64>],
        "Culture_Tips" => &[None::<f64>, None::<f64>],
        "Verm_Tips" => &[None::<f64>, None::<f64>],
        "Gross MiTi (MiTi)" => &[Some(13.0), None::<f64>],
        "Gross MiTi (LoLa)" => &[None::<f64>, None::<f64>],
        "Gross MiTi (MiTi) Card" => &[None::<f64>, None::<f64>],
        "Net MiTi (MiTi) Card" => &[0.0, 0.0],
        "Net MiTi (LoLa)" => &[0.0, 0.0],
        "Contribution MiTi" => &[0.0, 0.0],
        "Net MiTi (LoLA) - Share LoLa" => &[0.0, 0.0],
        "Sponsored Reductions" => &[0.0, 0.0],
        "Debt to MiTi" => &[0.0, 0.0],
        "Income LoLa MiTi" => &[0.0, 0.0],
        "PaidOut Sumup" => &[Some(394.0), Some(197.0)],
        "MealCount_Regular" => &[Some(1_i64), None::<i64>],
        "MealCount_Reduced" => &[None::<i64>, None::<i64>],
        "MealCount_Children" => &[None::<i64>, None::<i64>],
        "MealCount_Praktikum" => &[None::<i64>, None::<i64>],
        "Total Praktikum" => &[None::<i64>, None::<i64>],
    )
    .expect("valid details dataframe 08")
}

#[fixture]
pub fn accounting_df_08(sample_date: NaiveDate, sample_date2: NaiveDate) -> DataFrame {
    df!(
        "Date" => &[sample_date, sample_date2],
        "Payment SumUp" => &[394.0, 197.0],
        "Total Cash Debit" => &[-400.0, -200.0],
        "Total Card Debit" => &[400.0, 200.0],
        "10000/23050" => &[None::<f64>, None::<f64>],
        "10000/30200" => &[None::<f64>, None::<f64>],
        "10000/30700" => &[None::<f64>, None::<f64>],
        "10000/30810" => &[None::<f64>, None::<f64>],
        "10000/31000" => &[None::<f64>, None::<f64>],
        "10000/32000" => &[None::<f64>, None::<f64>],
        "10000/46000" => &[None::<f64>, None::<f64>],
        "10000/20121" => &[600.0, 100.0],
        "10920/20121" => &[400.0, 200.0],
        "20121/10000" => &[1000.0, 300.0],
        "10920/23050" => &[None::<f64>, None::<f64>],
        "10920/30200" => &[None::<f64>, None::<f64>],
        "10920/30700" => &[None::<f64>, None::<f64>],
        "10920/30810" => &[None::<f64>, None::<f64>],
        "10920/31000" => &[None::<f64>, None::<f64>],
        "10920/32000" => &[None::<f64>, None::<f64>],
        "10920/46000" => &[None::<f64>, None::<f64>],
        "10920/20051" => &[0.0, 0.0],
        "10920/10910" => &[0.0, 0.0],
        "68450/10920" => &[6.0, 3.0],
        "59991/20051" => &[0.0, 0.0],
        "59991/20120" => &[None::<f64>, None::<f64>],
        "20051/10930" => &[0.0, 0.0],
        "20051/30500" => &[0.0, 0.0],
        "10930/10100" => &[0.0, 0.0],
    )
    .expect("Valid accounting df 08")
}

#[fixture]
pub fn banana_df_08(sample_date_lom: NaiveDate) -> DataFrame {
    df!(
    "Datum" => &[sample_date_lom, sample_date_lom, sample_date_lom, sample_date_lom],
    "Beleg" => &["", "", "", ""],
    "Rechnung" => &["", "", "", ""],
    "Beschreibung" => &["SU Kooperation bar", "SU Kooperation Karte", "SU Kooperation Ausbezahlt", "SU Kartenkommission"],
    "KtSoll" => &["10000", "10920", "20121", "68450"],
    "KtHaben" => &["20121", "20121", "10000", "10920"],
    "Anzahl" => &["", "", "", ""],
    "Einheit" => &["", "", "", ""],
    "Preis/Einheit" => &["", "", "", ""],
    "Betrag CHF" => &[700.0, 600.0, 1300.0, 9.0],
    )
    .expect("Valid banana df 08")
}

#[fixture]
pub fn banana_df_ext_08(
    sample_date: NaiveDate,
    sample_date2: NaiveDate,
    sample_date_lom: NaiveDate,
) -> DataFrame {
    df!(
        "Datum" => &[sample_date, sample_date, sample_date2, sample_date2, sample_date_lom, sample_date_lom],
        "Beleg" => &["", "", "", "", "", ""],
        "Rechnung" => &["", "", "", "", "", ""],
        "Beschreibung" => &["SU Kooperation bar", "SU Kooperation Karte", "SU Kooperation bar", "SU Kooperation Karte", "SU Kooperation Ausbezahlt", "SU Kartenkommission"],
        "KtSoll" => &["10000", "10920", "10000", "10920", "20121", "68450"],
        "KtHaben" => &["20121", "20121", "20121", "20121", "10000", "10920"],
        "Anzahl" => &["", "", "", "", "", ""],
        "Einheit" => &["", "", "", "", "", ""],
        "Preis/Einheit" => &["", "", "", "", "", ""],
        "Betrag CHF" => &[400.0, 600.0, 100.0, 200.0, 1300.0, 9.0],
    )
    .expect("Valid banana df ext 08")
}

//end region

//region 09 - refunds
#[fixture]
pub fn sales_report_df_09legacy(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
    sample_time_minus_5: NaiveTime,
) -> DataFrame {
    sales_report_df_09_10(
        sample_date,
        sample_time,
        sample_time_plus_5,
        sample_time_minus_5,
        0.0,
        "Refund",
    )
}

#[fixture]
pub fn sales_report_df_09(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
    sample_time_minus_5: NaiveTime,
) -> DataFrame {
    sales_report_df_09_10(
        sample_date,
        sample_time,
        sample_time_plus_5,
        sample_time_minus_5,
        0.0,
        "Rückerstattung",
    )
}

fn sales_report_df_09_10(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
    sample_time_minus_5: NaiveTime,
    delta_refund: f64,
    refund_text: &str,
) -> DataFrame {
    let date = sample_date.format("%d.%m.%Y").to_string();
    let time1 = sample_time.format("%H:%M").to_string();
    let time2 = sample_time_plus_5.format("%H:%M").to_string();
    let time3 = sample_time_minus_5.format("%H:%M").to_string();
    let d1 = format!("{date}, {time1}");
    let d2 = format!("{date}, {time2}");
    let d3 = format!("{date}, {time3}");
    let trx_id = "TAAAZFC7HSH";
    let refund = -19.0 - delta_refund;
    df!(
        "Datum" => &[d1.clone(), d1, d2, d3],
        "Typ" => &["Verkauf", "Verkauf", refund_text, "Verkauf"],
        "Transaktionsnummer" => &[trx_id, trx_id, trx_id, "TAAAZFCAHD7"],
        "Zahlungsmethode" => &["Mastercard - Debitkarte", "Mastercard - Debitkarte", "Mastercard - Debitkarte", "Visa - Debitkarte"],
        "Menge" => &[1_i64, 2_i64, 1_i64, 1_i64],
        "Beschreibung" => &["Hauptgang Vegi Standard", "Vorspeise/Dessert Standard", "", "Hauptgang Vegi Reduziert"],
        "Kategorie" => &["Mittagstisch", "Mittagstisch", "", "Mittagstisch"],
        "Artikelnummer" => &["", "", "", ""],
        "Währung" => &["CHF", "CHF", "CHF", "CHF"],
        "Preis vor Rabatt" => &[13.0, 6.0, -19.0, 11.0],
        "Rabatt" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Preis (brutto)" => &[13.0, 6.0, refund, 11.0],
        "Preis (netto)" => &[Some(13.0), Some(6.0), Some(refund), Some(11.0)],
        "Steuer" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Steuersatz" => &["", "", "", ""],
        "Konto" => &[Some("a@b.ch"), Some("a@b.ch"), None, Some("a@b.ch")],
    )
    .expect("valid dataframe sales report data frame 09")
}

#[fixture]
pub fn transaction_report_df_09(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
    sample_time_minus_5: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%Y-%m-%d").to_string();
    let time1 = sample_time.format("%H:%M:%S").to_string();
    let time2 = sample_time_plus_5.format("%H:%M:%S").to_string();
    let time3 = sample_time_minus_5.format("%H:%M:%S").to_string();
    let d1 = format!("{date} {time1}");
    let d2 = format!("{date} {time2}");
    let d3 = format!("{date} {time3}");
    let trx_id = "TAAAZFC7HSH";
    df!(
        "Zeitstempel" => &[d2, d1, d3],
        "Referenz" => &[trx_id, trx_id, "TAAAZFCAHD7"],
        "Transaktionsart" => &["Rückerstattung", "Zahlung", "Zahlung"],
        "Status" => &[None, Some("Erfolgreich"), Some("Erfolgreich")],
        "Beschreibung" => &[Some(""), Some("1 x Hauptgang Vegi, 2 x Vorspeise/Dessert"), Some("1 x Hauptgang Vegi")],
        "Betrag" => &[-19.0, 19.0, 11.0],
        "Gebührenbetrag" => &[Some(0.0), Some(0.0), Some(0.17)],
    )
    .expect("valid dataframe transaction report data frame 09")
}

#[fixture]
pub fn intermediate_df_09(sample_date: NaiveDate, sample_time_minus_5: NaiveTime) -> DataFrame {
    df!(
        "Account" => &["a@b.ch"],
        "Date" => &[sample_date],
        "Time" => &[sample_time_minus_5],
        "Type" => &["Sales"],
        "Transaction ID" => &["TAAAZFCAHD7"],
        "Payment Method" => &["Card"],
        "Quantity" => &[1_i64],
        "Description" => &["Hauptgang Vegi Reduziert"],
        "Currency" => &["CHF"],
        "Price (Gross)" => &[11.0],
        "Price (Net)" => &[11.0],
        "Commission" => &[0.17],
        "Topic" => &["MiTi"],
        "Owner" => &["MiTi"],
        "Purpose" => &["Consumption"],
        "Comment" => &[AnyValue::Null],
    )
    .expect("valid intermediate dataframe 09")
}

//end region

//region - mismatching refunds
#[fixture]
pub fn sales_report_df_10(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
    sample_time_minus_5: NaiveTime,
) -> DataFrame {
    sales_report_df_09_10(
        sample_date,
        sample_time,
        sample_time_plus_5,
        sample_time_minus_5,
        1.0,
        "Rückerstattung",
    )
}

#[fixture]
pub fn transaction_report_df_10(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
    sample_time_minus_5: NaiveTime,
) -> DataFrame {
    transaction_report_df_09(
        sample_date,
        sample_time,
        sample_time_plus_5,
        sample_time_minus_5,
    )
}
//endregion

//region
#[fixture]
pub fn sales_report_df_11(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%d.%m.%Y").to_string();
    let time1 = sample_time.format("%H:%M").to_string();
    let time2 = sample_time_plus_5.format("%H:%M").to_string();
    let d1 = format!("{date}, {time1}");
    let d2 = format!("{date}, {time2}");
    let trx_id = "TAAAZFC7HSH";
    df!(
        "Datum" => &[d1.clone(), d1, d2],
        "Typ" => &["Verkauf", "Verkauf", "Verkauf"],
        "Transaktionsnummer" => &[trx_id, trx_id, "TAAAZFCAHD7"],
        "Zahlungsmethode" => &["Bar", "Bar", "Mastercard - Debitkarte"],
        "Menge" => &[1_i64, 2_i64, 1_i64],
        "Beschreibung" => &["Hauptgang Vegi Standard", "Vorspeise/Dessert Standard", "Hauptgang Vegi Reduziert"],
        "Kategorie" => &["Mittagstisch", "Mittagstisch", "Mittagstisch"],
        "Artikelnummer" => &["", "", ""],
        "Währung" => &["CHF", "CHF", "CHF"],
        "Preis vor Rabatt" => &[13.0, 6.0, 11.0],
        "Rabatt" => &[Some(0.0), Some(0.0), Some(0.0)],
        "Preis (brutto)" => &[13.0, 6.0, 11.0],
        "Preis (netto)" => &[Some(13.0), Some(6.0), Some(11.0)],
        "Steuer" => &[Some(0.0), Some(0.0), Some(0.0)],
        "Steuersatz" => &["", "", ""],
        "Konto" => &[Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch")],
    )
    .expect("valid dataframe sales report data frame 11")
}

#[fixture]
pub fn transaction_report_df_11(
    sample_date: NaiveDate,
    sample_time_plus_5: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%Y-%m-%d").to_string();
    let time = sample_time_plus_5.format("%H:%M:%S").to_string();
    let d3 = format!("{date} {time}");
    df!(
        "Zeitstempel" => &[d3],
        "Referenz" => &["TAAAZFCAHD7"],
        "Transaktionsart" => &["Zahlung"],
        "Status" => &[Some("Erfolgreich")],
        "Beschreibung" => &[Some("1 x Hauptgang Vegi")],
        "Betrag" => &[11.0],
        "Gebührenbetrag" => &[Some(0.17)],
    )
    .expect("valid dataframe transaction report data frame 11")
}

#[fixture]
pub fn intermediate_df_11(
    sample_date: NaiveDate,
    sample_time: NaiveTime,
    sample_time_plus_5: NaiveTime,
) -> DataFrame {
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch"],
        "Date" => &[sample_date, sample_date, sample_date],
        "Time" => &[sample_time, sample_time, sample_time_plus_5],
        "Type" => &["Sales", "Sales", "Sales"],
        "Transaction ID" => &["TAAAZFC7HSH", "TAAAZFC7HSH", "TAAAZFCAHD7"],
        "Payment Method" => &["Cash", "Cash", "Card"],
        "Quantity" => &[1_i64, 2_i64, 1_i64],
        "Description" => &["Hauptgang Vegi Standard", "Vorspeise/Dessert Standard", "Hauptgang Vegi Reduziert"],
        "Currency" => &["CHF", "CHF", "CHF"],
        "Price (Gross)" => &[13.0, 6.0, 11.0],
        "Price (Net)" => &[13.0, 6.0, 11.0],
        "Commission" => &[None, None, Some(0.17)],
        "Topic" => &["MiTi", "MiTi", "MiTi"],
        "Owner" => &["MiTi", "MiTi", "MiTi"],
        "Purpose" => &["Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 11")
}

//end region

//region
// MiTi longer than fallback SCHICHTWECHSEL, All Cash, with no trx in the trx report
#[fixture]
pub fn sales_report_df_12(
    sample_date: NaiveDate,
    sample_time_after_fallback_schichtwechsel: NaiveTime,
    sample_time_schichtwechsel: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%d.%m.%Y").to_string();
    let time1 = sample_time_after_fallback_schichtwechsel
        .format("%H:%M")
        .to_string();
    let time2 = sample_time_schichtwechsel.format("%H:%M").to_string();
    let d1 = format!("{date}, {time1}");
    let d2 = format!("{date}, {time2}");
    let trx_id = "TAAAZFC7HSH";
    df!(
        "Datum" => &[d1.clone(), d1, d2],
        "Typ" => &["Verkauf", "Verkauf", "Verkauf"],
        "Transaktionsnummer" => &[trx_id, trx_id, "TAAAZFCAHD7"],
        "Zahlungsmethode" => &["Bar", "Bar", "Bar"],
        "Menge" => &[2_i64, 1_i64, 1_i64],
        "Beschreibung" => &["Hauptgang Vegi Standard", "Kaffee", "SCHICHTWECHSEL"],
        "Kategorie" => &["Mittagstisch", "Alkoholfrei", "Mittagstisch"],
        "Artikelnummer" => &["", "", ""],
        "Währung" => &["CHF", "CHF", "CHF"],
        "Preis vor Rabatt" => &[26.0, 3.5, 0.01],
        "Rabatt" => &[Some(0.0), Some(0.0), Some(0.0)],
        "Preis (brutto)" => &[26.0, 3.5, 0.01],
        "Preis (netto)" => &[Some(26.0), Some(3.5), Some(0.01)],
        "Steuer" => &[Some(0.0), Some(0.0), Some(0.0)],
        "Steuersatz" => &["", "", ""],
        "Konto" => &[Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch")],
    )
    .expect("valid dataframe sales report data frame 12")
}

#[fixture]
pub fn empty_transaction_report() -> DataFrame {
    let schema = Schema::from_iter([
        Field::new("Zeitstempel".into(), DataType::String),
        Field::new("Referenz".into(), DataType::String),
        Field::new("Transaktionsart".into(), DataType::String),
        Field::new("Status".into(), DataType::String),
        Field::new("Beschreibung".into(), DataType::String),
        Field::new("Betrag".into(), DataType::Float64),
        Field::new("Gebührenbetrag".into(), DataType::Float64),
    ]);
    DataFrame::empty_with_schema(&schema)
}

#[fixture]
pub fn transaction_report_df_12() -> DataFrame {
    empty_transaction_report()
}

#[fixture]
pub fn intermediate_df_12(
    sample_date: NaiveDate,
    sample_time_after_fallback_schichtwechsel: NaiveTime,
    sample_time_schichtwechsel: NaiveTime,
) -> DataFrame {
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch"],
        "Date" => &[sample_date, sample_date, sample_date],
        "Time" => &[sample_time_after_fallback_schichtwechsel, sample_time_after_fallback_schichtwechsel, sample_time_schichtwechsel],
        "Type" => &["Sales", "Sales", "Sales"],
        "Transaction ID" => &["TAAAZFC7HSH", "TAAAZFC7HSH", "TAAAZFCAHD7"],
        "Payment Method" => &["Cash", "Cash", "Cash"],
        "Quantity" => &[2_i64, 1_i64, 1_i64],
        "Description" => &["Hauptgang Vegi Standard", "Kaffee", "SCHICHTWECHSEL"],
        "Currency" => &["CHF", "CHF", "CHF"],
        "Price (Gross)" => &[26.0, 3.5, 0.0],
        "Price (Net)" => &[26.0, 3.5, 0.0],
        "Commission" => &[None::<i64>, None, None],
        "Topic" => &["MiTi", "MiTi", "MiTi"],
        "Owner" => &[Some("MiTi"), Some("LoLa"), Some("MiTi")],
        "Purpose" => &["Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 12")
}
//end region

//begin region
#[fixture]
pub fn sales_report_df_13(
    sample_date_monday: NaiveDate,
    sample_time_after_fallback_schichtwechsel: NaiveTime,
) -> DataFrame {
    let fmt = |n: u64| -> String {
        sample_date_monday
            .checked_add_days(Days::new(n))
            .expect("Unable to create day")
            .format("%d.%m.%Y")
            .to_string()
    };
    let mon = fmt(0);
    let tue = fmt(1);
    let wed = fmt(2);
    let thu = fmt(3);
    let fri = fmt(4);
    let sat = fmt(5);
    let sun = fmt(6);
    let time = sample_time_after_fallback_schichtwechsel
        .format("%H:%M")
        .to_string();
    let d1 = format!("{mon}, {time}");
    let d2 = format!("{tue}, {time}");
    let d3 = format!("{wed}, {time}");
    let d4 = format!("{thu}, {time}");
    let d5 = format!("{fri}, {time}");
    let d6 = format!("{sat}, {time}");
    let d7 = format!("{sun}, {time}");
    df!(
        "Datum" => &[d1, d2, d3, d4, d5, d6, d7],
        "Typ" => &["Verkauf", "Verkauf", "Verkauf", "Verkauf", "Verkauf", "Verkauf", "Verkauf"],
        "Transaktionsnummer" => &["TAAAZFC7HSHa", "TAAAZFC7HSHb", "TAAAZFC7HSHc", "TAAAZFC7HSHd", "TAAAZFC7HSHe", "TAAAZFC7HSHf", "TAAAZFC7HSHg"],
        "Zahlungsmethode" => &["Bar", "Bar", "Bar", "Bar", "Bar", "Bar", "Bar"],
        "Menge" => &[1_i64, 1_i64, 1_i64, 1_i64, 1_i64, 1_i64, 1_i64],
        "Beschreibung" => &["Kaffee", "Kaffee", "Kaffee", "Kaffee", "Kaffee", "Kaffee", "Kaffee"],
        "Kategorie" => &["Alkoholfrei", "Alkoholfrei", "Alkoholfrei", "Alkoholfrei", "Alkoholfrei", "Alkoholfrei", "Alkoholfrei"],
        "Artikelnummer" => &["", "", "", "", "", "", ""],
        "Währung" => &["CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF"],
        "Preis vor Rabatt" => &[3.5, 3.5, 3.5, 3.5, 3.5, 3.5, 3.5],
        "Rabatt" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Preis (brutto)" => &[3.5, 3.5, 3.5, 3.5, 3.5, 3.5, 3.5],
        "Preis (netto)" => &[3.5, 3.5, 3.5, 3.5, 3.5, 3.5, 3.5],
        "Steuer" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Steuersatz" => &["", "", "", "", "", "", ""],
        "Konto" => &[Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch"), Some("a&b.ch")],
    )
    .expect("valid dataframe sales report data frame 13")
}

#[fixture]
pub fn transaction_report_df_13() -> DataFrame {
    empty_transaction_report()
}

#[fixture]
pub fn intermediate_df_13(
    sample_date_monday: NaiveDate,
    sample_time_after_fallback_schichtwechsel: NaiveTime,
) -> DataFrame {
    let fmt = |n: u64| -> NaiveDate {
        sample_date_monday
            .checked_add_days(Days::new(n))
            .expect("Unable to create day")
    };
    let mon = fmt(0);
    let tue = fmt(1);
    let wed = fmt(2);
    let thu = fmt(3);
    let fri = fmt(4);
    let sat = fmt(5);
    let sun = fmt(6);
    let t = sample_time_after_fallback_schichtwechsel;
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a&b.ch"],
        "Date" => &[mon, tue, wed, thu, fri, sat, sun],
        "Time" => &[t, t, t, t, t, t, t],
        "Type" => &["Sales", "Sales", "Sales", "Sales", "Sales", "Sales", "Sales"],
        "Transaction ID" => &["TAAAZFC7HSHa", "TAAAZFC7HSHb", "TAAAZFC7HSHc", "TAAAZFC7HSHd", "TAAAZFC7HSHe", "TAAAZFC7HSHf", "TAAAZFC7HSHg"],
        "Payment Method" => &["Cash", "Cash", "Cash", "Cash", "Cash", "Cash", "Cash"],
        "Quantity" => &[1_i32, 1_i32, 1_i32, 1_i32, 1_i32, 1_i32, 1_i32],
        "Description" => &["Kaffee", "Kaffee", "Kaffee", "Kaffee", "Kaffee", "Kaffee", "Kaffee"],
        "Currency" => &["CHF", "CHF", "CHF", "CHF", "CHF", "CHF", "CHF"],
        "Price (Gross)" => &[3.5, 3.5, 3.5, 3.5, 3.5, 3.5, 3.5],
        "Price (Net)" => &[3.5, 3.5, 3.5, 3.5, 3.5, 3.5, 3.5],
        "Commission" => &[None::<i64>, None, None, None, None, None, None],
        "Topic" => &["MiTi", "Cafe","Cafe","Cafe","Cafe","Culture","Culture"],
        "Owner" => &[Some("LoLa"), None, None,None, None, Some("LoLa"), Some("LoLa")],
        "Purpose" => &["Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 13")
}
//end region

//begin region
// #377: A menu typed after the change of shift takes the items sold with it along to MiTi
#[fixture]
pub fn sales_report_df_14(
    sample_date: NaiveDate,
    sample_time_after_fallback_schichtwechsel: NaiveTime,
) -> DataFrame {
    let date = sample_date.format("%d.%m.%Y").to_string();
    let time = sample_time_after_fallback_schichtwechsel
        .format("%H:%M")
        .to_string();
    let d = format!("{date}, {time}");
    let (menu, cafe) = ("TAAAZFC7HSH", "TAAAZFCAHD7");
    df!(
        "Datum" => &[d.clone(), d.clone(), d.clone(), d.clone(), d],
        "Typ" => &["Verkauf", "Verkauf", "Verkauf", "Verkauf", "Verkauf"],
        "Transaktionsnummer" => &[menu, menu, menu, menu, cafe],
        "Zahlungsmethode" => &["Bar", "Bar", "Bar", "Bar", "Bar"],
        "Menge" => &[1_i64, 1_i64, 1_i64, 1_i64, 1_i64],
        "Beschreibung" => &["Cappuccino/ Schale", "Hauptgang Vegi Reduziert", "Vorspeise/Dessert Standard", "Recircle Tupper Depot", "Cappuccino/ Schale"],
        "Kategorie" => &["Heissgetränke", "Mittagstisch", "Mittagstisch", "Diverses", "Heissgetränke"],
        "Artikelnummer" => &["", "", "", "", ""],
        "Währung" => &["CHF", "CHF", "CHF", "CHF", "CHF"],
        "Preis vor Rabatt" => &[4.0, 11.0, 3.0, 10.0, 4.0],
        "Rabatt" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Preis (brutto)" => &[4.0, 11.0, 3.0, 10.0, 4.0],
        "Preis (netto)" => &[Some(4.0), Some(11.0), Some(3.0), Some(10.0), Some(4.0)],
        "Steuer" => &[Some(0.0), Some(0.0), Some(0.0), Some(0.0), Some(0.0)],
        "Steuersatz" => &["", "", "", "", ""],
        "Konto" => &[Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch"), Some("a@b.ch")],
    )
    .expect("valid dataframe sales report data frame 14")
}

#[fixture]
pub fn transaction_report_df_14() -> DataFrame {
    empty_transaction_report()
}

#[fixture]
pub fn intermediate_df_14(
    sample_date: NaiveDate,
    sample_time_after_fallback_schichtwechsel: NaiveTime,
) -> DataFrame {
    let t = sample_time_after_fallback_schichtwechsel;
    let (menu, cafe) = ("TAAAZFC7HSH", "TAAAZFCAHD7");
    df!(
        "Account" => &["a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch", "a@b.ch"],
        "Date" => &[sample_date, sample_date, sample_date, sample_date, sample_date],
        "Time" => &[t, t, t, t, t],
        "Type" => &["Sales", "Sales", "Sales", "Sales", "Sales"],
        "Transaction ID" => &[menu, menu, menu, menu, cafe],
        "Payment Method" => &["Cash", "Cash", "Cash", "Cash", "Cash"],
        "Quantity" => &[1_i32, 1_i32, 1_i32, 1_i32, 1_i32],
        "Description" => &["Cappuccino/ Schale", "Hauptgang Vegi Reduziert", "Vorspeise/Dessert Standard", "Recircle Tupper Depot", "Cappuccino/ Schale"],
        "Currency" => &["CHF", "CHF", "CHF", "CHF", "CHF"],
        "Price (Gross)" => &[4.0, 11.0, 3.0, 10.0, 4.0],
        "Price (Net)" => &[4.0, 11.0, 3.0, 10.0, 4.0],
        "Commission" => &[None::<i64>, None, None, None, None],
        "Topic" => &["MiTi", "MiTi", "MiTi", "Packaging", "Cafe"],
        "Owner" => &[Some("LoLa"), Some("MiTi"), Some("MiTi"), None, None],
        "Purpose" => &["Consumption", "Consumption", "Consumption", "Consumption", "Consumption"],
        "Comment" => &[AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null, AnyValue::Null],
    )
    .expect("valid intermediate dataframe 14")
}
//end region

//region raw transaction report
/// Raw transaction report as delivered by sumup as of November 2026, with one row per
/// (`Referenz`, `Zeitstempel`, `Transaktionsart`, `Zahlungsmethode`, `Betrag`).
pub fn raw_transaction_report(rows: &[(&str, &str, &str, Option<&str>, f64)]) -> DataFrame {
    let n = rows.len();
    df!(
        "Konto" => vec!["a@b.ch"; n],
        "Zeitstempel" => rows.iter().map(|r| r.1).collect::<Vec<_>>(),
        "Richtung" => rows.iter().map(|r| if r.2 == "Zahlung" { "CREDIT" } else { "DEBIT" }).collect::<Vec<_>>(),
        "Referenz" => rows.iter().map(|r| r.0).collect::<Vec<_>>(),
        "Transaktionsart" => rows.iter().map(|r| r.2).collect::<Vec<_>>(),
        "Status" => vec!["Erfolgreich"; n],
        "Kartensystem" => vec![None::<&str>; n],
        "Letzte 4 Ziffern der Karte" => vec![None::<i64>; n],
        "Kartentyp" => vec![None::<&str>; n],
        "Zahlungsmethode" => rows.iter().map(|r| r.3).collect::<Vec<_>>(),
        "Eingabemodus" => vec![None::<&str>; n],
        "Autorisierungscode" => vec![None::<&str>; n],
        "Beschreibung" => vec!["foo"; n],
        "Währung" => vec!["CHF"; n],
        "Betrag" => rows.iter().map(|r| r.4).collect::<Vec<_>>(),
        "Gebührenbetrag" => vec![0.24; n],
        "Auszahlungs-ID" => vec![None::<&str>; n],
    )
    .expect("valid raw transaction report")
}
//endregion

const SALES_CSV: &str = "Datum,Typ,Transaktionsnummer,Zahlungsmethode,Menge,Beschreibung,Kategorie,Artikelnummer,Währung,Preis vor Rabatt,Rabatt,Preis (brutto),Preis (netto),Steuer,Steuersatz,Konto,Refund Reason
\"03.11.2026, 12:31\",Verkauf,T1,Bar,1,Kaffee,Heissgetränke,,CHF,3.50,0.00,3.50,3.50,0.00,,a@b.ch,
\"03.11.2026, 14:30\",Verkauf,T2,Visa - Debitkarte,1,Kaffee,Heissgetränke,,CHF,4.00,0.00,4.00,4.00,0.00,,a@b.ch,
\"03.11.2026, 14:40\",Verkauf,T4,Bar,1,Gratis,Heissgetränke,,CHF,0.00,0.00,0.00,0.00,0.00,,a@b.ch,
";
const TRX_CSV: &str = "Konto;Zeitstempel;Richtung;Referenz;Transaktionsart;Status;Kartensystem;Letzte 4 Ziffern der Karte;Kartentyp;Zahlungsmethode;Eingabemodus;Autorisierungscode;Beschreibung;Währung;Betrag;Gebührenbetrag;Auszahlungs-ID
a@b.ch;2026-11-03 13:30:20;CREDIT;T2;Zahlung;Erfolgreich;VISA;1234;DEBIT;POS;CHIP;ABC123;1 x Kaffee;CHF;4.00;0.10;xxx
";

/// Writes a matching pair of `SumUp` reports into `dir`, returning the paths of sales and transaction report.
pub fn write_sample_reports(dir: &Path) -> (PathBuf, PathBuf) {
    let sales = dir.join("sales.csv");
    let trx = dir.join("trx.csv");
    std::fs::write(&sales, SALES_CSV).expect("should write the sales report");
    std::fs::write(&trx, TRX_CSV).expect("should write the transaction report");
    (sales, trx)
}
