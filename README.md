# lola-sumup

[![](https://github.com/jococo-ch/lola-sumup/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/jococo-ch/lola-sumup/actions/workflows/verify.yml)
[![Quality gate status](https://sonarcloud.io/api/project_badges/measure?project=jococo-ch_lola-sumup&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=jococo-ch_lola-sumup)

CLI to evaluate the monthly SumUp CSV extracts and extract LoLa specific reports.

## Summary

The cli application `lola-sumup` is used in the monthly-closing process of the Quartiertreffpunkt LoLa in Basel.

It involves two steps, available as subcommands and through a window, used in the preparation of the monthly closing process: `prepare` and `export`.

The `prepare` subcommand parses two SumUp extracts with monthly data and creates an intermediate file,
an Excel file combining data from both reports, enriched with three columns `Topic`, `Owner`, and `Purpose`.
The user may redact the content of those three columns, as the simple heuristics may not get it right
out of the box.

The (potentially redacted) intermediate file is consumed by the second `export` step.
It generates five different exports from it, dedicated to different purposes in the context of LoLa's
monthly closing process.

Note: The program also included a third subcommand `close`. It was moved to a dedicated repository though:
https://github.com/jococo-ch/lola.git

## Versions - mostly related to changes in the sumup exports

In some months, the format of the sumup sales reports has changed.
lola-sumup has been adapted in a non-backwards-compatible way.

| Version | Sumup-exports    |
|---------|------------------|
| 0.1.0   | Up to April 2024 |
| 0.2.0   | As of May 2024 - working with CSV files for intermediate and exports  |
| 0.3.0   | As of September 2025 - working with XLSX files for intermediate and exports  |
| 0.4.0   | As of December 2025 - Switching from Topic Culture/PaidOut to Topic Culture with Owners LoLa/PaidOut |
| 0.4.1   | As of March 2026 - working with new sales report columns Category and SKU |
| 0.4.10  | As of April 2026 - with renamed columns Kategorie and Artikelnummer |
| 0.5.2   | As of September 2026 - with new format of sumup transaction report |
| 0.5.4   | As of November 2026 - with new format of sumup transaction report (semicolon separated, timestamps in UTC, including cash) |

## CLI

Without any arguments, `lola-sumup` opens [a window](#the-window) offering both steps. Use `lola-sumup --help` to show the help.

For use on the command line, it has two subcommands:

```
A cli program to create LoLa specific exports from monthly SumUp reports

Usage: lola-sumup [COMMAND]

Commands:
  prepare  Prepares an enriched intermediate file from the original `SumUp` sales report CSV and transaction report CSV
  export   Consumes the (potentially redacted) intermediate file and exports to different special purpose Excel files
  help     Print this message or the help of the given subcommand(s)

Options:
  -h, --help     Print help
  -V, --version  Print version

Without a command, a window is opened to run both steps.
```

### The prepare step

The `lola-sumup prepare` command works as follows:

```
Prepares an enriched intermediate file from the original sumup sales report CSV and transaction report CSV

Usage: lola-sumup prepare [OPTIONS] --sales-report <SALES_REPORT> --transaction-report <TRANSACTION_REPORT> <MONTH>

Arguments:
  <MONTH>  the month for which transactions are to be processed (<yyyymm>, e.g. 202404)

Options:
  -s, --sales-report <SALES_REPORT>              the sales-report to process
  -t, --transaction-report <TRANSACTION_REPORT>  the transaction-report to process
  -o, --output-dir <OUTPUT_DIR>                  the directory to write to, defaults to the current directory
  -h, --help                                     Print help
  -V, --version                                  Print version
```

It produces a file named e.g. `intermediate_202604_20260503142215.xlsx`,
where `202604` is the processed month with the timestamp indicating when the process was executed
(03. May 2026 14:22:15).

#### Expected input files

- The sales report is separated by comma, the transaction report by semicolon.
- The two reports are matched by `Transaktionsnummer` (sales report) and `Referenz` (transaction report).
- `Zeitstempel` of the transaction report is in UTC and is converted to local time (`Europe/Zurich`). The sales report is in local time.
- Only non-cash rows with `Transaktionsart` `Zahlung` are used from the transaction report. Cash transactions are derived from the sales report, refunds are recognized by `Typ` in the sales report.
- The step fails if a successful non-cash transaction is present in only one of the two reports.

#### Manual redaction of existing transactions

The last four columns of the file are pre-filled using sensible heuristics.
The derived values may or may not be correct though and can be redacted.
If modified, ensure certain constraints are met, otherwise the export step fails (see [Constraints for manual redactions](#constraints-for-manual-redactions)).

The four columns that may be modified are:

- `Topic`: The main topic of the transaction, one of
  - `MiTi`: Items sold by Mittagstisch. Automatically assigned if the transaction occurred before 14:15 (except on week-ends) - or before change of shift if typed as "SCHICHTWECHSEL". Also applies on Mondays up to 18:00.
    Items of category "Mittagstisch" are `MiTi` at any time. The other items of a transaction containing such an item are `MiTi` as well where they would otherwise be `Cafe`, so that a menu typed after the change of shift takes the items sold with it along.
  - `Cafe`: Items sold by LoLa Café. Automatically assigned if the transaction occurred between 14:15 (or after SCHICHTWECHSEL) and 18:00 - except on Mondays -  or before 18:00 on week-ends).
  - `Verm`: Items sold by Renters of the rooms.
  - `SoFe`: Items sold in context of the summer party ("Sommer-Fest").
  - `Deposit`: Key deposit.
  - `Rental`: Rental fee.
  - `Culture`: Items sold in context of cultural events (cooperations).
               Automatically assigned if the transaction occurred after 18:00 (or before 06:00)
  - `Packaging`: Sold re-usable packaging for dishes.
- `Owner`: Only relevant for two topics - must be empty for all other topics:
  - `MiTi`: `LoLa` (LoLa beverages and food from LoLa, sold by Mittagstisch) or `MiTi` (for menus produced and sold by Mittagstisch) 
  - `Culture`: `LoLa` (LoLa beverages and food from LoLa, sold by cooperation partners) or `PaidOut` (for menus produced and sold by the partners) 
- `Purpose`: `Consumption` or `Tip` (the former is also used for Topics `Deposit`, `Rental`, `Culture`, or `SoFe`)
- `Comment`: Empty, can be manually filled to keep some context

#### Adding artificial transactions for Cash payments that were not entered into SumUp

It is also possible to add lines to capture transactions that were not entered into the SumUp System.

If you do so, ensure some fields are filled correctly, and some fields are left blank. I.e.

- `Account`: Provide an email address that clearly identifies who created the "artificial" transaction
- `Date`
- `Time`: Best guess
- `Type`: "Sales"
- `Transaction ID`: Leave blank
- `Payment Method`: `Cash` (as `Card` would never be missing in the SumUp Transactions)
- `Quantity`: Best guess
- `Description`: Best effort - ideally copy one of the existing descriptions to be precise
- `Currency`: "CHF"
- `Price (Gross)`: The paid amount
- `Price (Net)`: Copy of the previous value in `Price (Gross)`
- `Commission`: 0 (it's a cash payment)
- `Topic`: See list of Topics above
- `Owner`: `MiTi` or `LoLa` if the topic is `MiTi`, `LoLa` or `PaidOut` if the topic is `Culture`. Blank for all other topics
- `Purpose`: Likely `Consumption` unless it's a tip
- `Comment`: Provide some reference for later audit as to why the transaction is artificially created (e.g. reference to email)

#### Constraints for manual redactions

For all items (existing SumUp transactions and artificially added transactions), it must be true that:

- `Payment Method`, `Topic` and `Purpose` contain valid values
- `Owner` contains either valid values or is empty
- for `Topic` `MiTi`: `Owner` must be either `MiTi` or `LoLa`
- for `Topic` `Culture`: `Owner` must be either `LoLa` or `PaidOut`
- for any other `Topic`: `Owner` must be blank

### The export step

The `lola-sumup export` command:

```
Consumes the (potentially redacted) intermediate file and exports to different special purpose Excel files

Usage: lola-sumup export [OPTIONS] <INTERMEDIATE_FILE>

Arguments:
  <INTERMEDIATE_FILE>  the intermediate file to process

Options:
  -o, --output-dir <OUTPUT_DIR>  the directory to write to, defaults to the current directory
  -h, --help                     Print help
  -V, --version                  Print version
```

It produces five exports in Excel format (with month and execution timestamp in the file name accordingly):
- `accounting_202604_20260503142503.xlsx`
- `banana_202604_20260503142503.xlsx`
- `belegskontrolle_202604_20260503142503.xlsx`
- `mittagstisch_202604_20260503142503.xlsx`
- `details_202604_20260503142503.xlsx`

Each of the exports contains a main worksheet with the export and in addition a second sheet "transaktionen"
listing the underlying transactions from the intermediate file.

### The window

`lola-sumup` without arguments opens a window (in German) offering both steps. It runs on Linux and macOS.

- `Arbeitsordner`: The directory the reports are expected in and all files are written to. The last one selected is restored at the next start if it still exists.
- `1. Vorbereiten`: The prepare step. The month is preset to the previous month. The months from January 2023 up to the current one can be selected. Both reports are preset from the `Arbeitsordner`, see below.
- `2. Exportieren`: The export step. The intermediate file is preset once it has been created, or from the `Arbeitsordner`, see below. The month is derived from its file name.
- `Öffnen`: Opens the intermediate file or a report with the default program of the operating system. Only available if the file exists.

Messages, warnings and errors are shown in the lower part of the window. Closing the window while a step is running
lets that step complete first.

Both reports and the intermediate file are looked up when the window starts and whenever the month or the `Arbeitsordner` changes. Subdirectories are not searched.
Of the files covering days of the selected month only, the most recently modified one is taken, whatever follows the part shown here
(upper and lower case do not matter). If there is none, the field is left empty.

- Sales report: `Verkaufsbericht-2026-11-01_2026-11-30*.csv`
- Transaction report: `20261101-20261130-*transactions-report*.csv`
- Intermediate file: `intermediate_202611*.xlsx` (upper and lower case matter)

Once a report has been selected or typed in, both reports are kept and stored in the settings together with the month.
They are restored at the next start, unless the preset month is a different one. Changing the month or the `Arbeitsordner`
drops them and looks up the reports again. A stored report that does not exist anymore is looked up as well.

The reports written by the last export are stored in the settings together with the month and offered again at the next start,
as far as they still exist and unless the preset month is a different one. Starting another export or changing the month
or the `Arbeitsordner` drops them. A report without any rows is not written.

If no export of the month is stored, the reports of the newest one in the `Arbeitsordner` are offered. The exports are told apart by the
timestamp in the file names (`<report>_202611_20261201_215628.xlsx`), so reports of different exports are never mixed.

Reports are not offered once the intermediate file has been modified after they were exported, as they no longer reflect it.
The modification time of the intermediate file is compared with the timestamp in the report's file name, or the report's own modification time
if its name has none. The window checks this at the start and every second while it is open, so editing the intermediate file in
LibreOffice or Excel, or creating a new one, empties the reports, and the settings forget them.

If the intermediate file belongs to another month than the one selected, the window points it out, and exporting warns about it.
The export uses the month of the intermediate file.

Exporting warns if the intermediate file seems to be open in LibreOffice or Excel, as changes not saved are missing in the export.
The warning is based on their lock files, which may be left over after a crash.

On macOS, the intermediate file should not be edited in Numbers: it does not save xlsx files directly, but needs an export as Excel file.

The size of the window is stored in the settings whenever it has been resized, unless it is maximized or in full screen mode.

The settings are stored in `lola-sumup/settings.toml` within the configuration directory of the user:
`$XDG_CONFIG_HOME` or `~/.config` on Linux, `~/Library/Application Support` on macOS.

On Linux, the file dialogs need an XDG desktop portal or `zenity`. Without either, the paths can be typed in.

## Description of the exports

### Mittagstisch Report

The purpose of the Mittagstisch export is to provide the relevant financial information to the Mittagstisch team.

The columns of the resulting file are defined as follows:

- Generic columns
  - `Datum`: [`Date`]
- Count of Menus
  - `Hauptgang`: Number of regular meals per day [`MealCount_Regular`]
  - `Reduziert`: Number of regular meals per day [`MealCount_Reduced` + `MealCount_Praktikum`]
  - `Kind`: Number of children meals per day [`MealCount_Children`]
- Income by ownership (MiTi or LoLa):
  - `Küche`: Gross income from menus [`Gross MiTi (MiTi)`]
  - `Total Bar`: Gross income from selling LoLa items (Bar) [`Gross MiTi (LoLa)`]
  - `Anteil LoLa`: Gross income LoLa from MiTi selling LoLa items
  - `Anteil MiTi`: Gross income MiTi from selling LoLa items
- Gross totals by payment method, differentiating income and tips:
  - `Einnahmen barz.`: Income and Tips paid in Cash [`MiTi_Cash` + `MiTi_Tips_Cash`]
  - `davon TG barz.`: Total Tips paid in cash [`MiTi_Tips_Cash`]
  - `Einnahmen Karte`: Income and Tips paid by Card [`MiTi_Card` + `MiTi_Tips_Card`]
  - `davon TG Karte`: Total Tips paid by card [`MiTi_Tips_Card`]
  - `Total Einnahmen (oT)`: Total payments (Cash + Card - w/o Tips) [`MiTi Total`]
- Net totals:
  - `Kommission Bar`: Commission for LoLa payments [`LoLa_Commission_MiTi`]
  - `Netto Bar`: Net Income for selling LoLa items [`Total Bar` - `Kommission Bar`]
  - `Karte MiTi`: Gross income from menus paid by card (not including tips) [`Gross MiTi (MiTi) Card`]
  - `Kommission MiTi`: Commission on `Gross Card MiTi` (including commission on tips) [`MiTi_Commission`]
  - `Netto Karte MiTi`: Net income from menus paid by card [`Net MiTi (MiTi) Card`]
- Netting with LoLa
  - `Net Total Karte`: Net card payments concerning Mittagstisch (Sales from meals, tips, sales of LoLa goods paid via card) [`Net Payment SumUp MiTi`]
  - `Verkauf LoLa (80%)` 80% of net sales lola goods [-`Net MiTi (LoLA) - Share LoLa`]
  - `Gesponsort` LoLa sponsored reductions (2.00 per Meal) [`Sponsored Reductions`]
  - `Überweisung`: Net Payment LoLa to Mittagstisch [`Debt to MiTi`]

### Reconciliation (Belegskontrolle) Report

The purpose of the reconciliation export is to quickly reconcile
the current state of the data from the intermediate file against
the collected daily slips ("Tagesbelege"). Thus days are easily
identified where special attention is required (e.g. applying
corrections to the intermediate file).

The columns of the resulting file are defined as follows:

- Generic columns
  - `Datum`: [`Date`]
  - `Cafe Cash`: Cash income Cafe [`Cafe_Cash`]
  - `Cafe Card`: Card income Cafe [`Cafe_Card`]
  - `Cafe Tips`: Tips Cafe [`Cafe_Tips`]
  - `Culture Cash`: Cash income Culture [`Culture_Cash`]
  - `Culture Card`: Card income Culture [`Culture_Card`]
  - `Culture Tips`: Tips Culture [`Culture_Tips`]
  - `PaidOut`: Total PaidOut for Culture (to Kooperationspartner) [`Culture (PaidOut) Total`]

### Accounting Report

The purpose of the accounting export is to provide the relevant information on a monthly level to the bookkeeper.

The columns of the resulting accounting.xlsx file are defined as follows:

- `Date`: [`Date`]
- `Payment SumUp`: Total Net Income plus tips paid via Card. Daily payment by SumUp (next business day) [`Net Card Total` + `Tips_Card`]. Will be posted `10110/10920`, but based on Account Statement, not this report.
- `Total Cash Debit`: Total daily cash debit [`Gross Cash` - `MiTi_Cash` - `Culture (PaidOut) Total`]
- `Total Card Debit`: Total daily card debit [`Gross_Card_LoLa` + `Tips_Card` - `MiTi_Tips_Card`]
- `10000/23050`: Total Cash Income Key Deposit [`Deposit_Cash`]
- `10000/30200`: Total Cash Income Cafe [`Cafe_Cash`]
- `10000/30700`: Total Cash Income Food Rentals [`Verm_Cash`] (LoLa Food sold by renters)
- `10000/30810`: Total Cash Income summer party [`SoFe_Cash`] (LoLa Food sold during summer party)
- `10000/31000`: Total Cash Income Rental Fee [`Rental_Cash`] (fees for renting the rooms)
- `10000/32000`: Total Cash Income Cultural Payments [`Culture (LoLa) Cash`]
- `10000/46000`: Total Cash Cost Reduction on Material Cost [`Packaging_Cash`]
- `10000/20121`: Total Gross Payments Cash to external parties [`Culture (PaidOut) Cash`]
- `10920/20121`: Total Gross Payments Card to external parties [`Culture (PaidOut) Card`]
- `20121/10000`: Total Gross Payments Cash and Card paid out in cash to external parties [`Culture (PaidOut) Total`]
- `10920/23050`: Total Gross Payments Card Key Deposit [`Deposit_Card`]
- `10920/30200`: Total Gross Payments Card Cafe [`Cafe_Card`]
- `10920/30700`: Total Gross Payments Card Rentals [`Verm_Card`] (LoLa Food sold by renters)
- `10920/30810`: Total Gross Payments Card summer party [`SoFe_Card`] (LoLa Food sold during summer party)
- `10920/31000`: Total Gross Payments Card Rental Fee [`Rental_Card`] (fees for renting the rooms)
- `10920/32000`: Total Gross Payments Card Cultural Payments [`Culture (PaidOut) Card`]
- `10920/46000`: Total Gross Payments Card Reduction on Material Cost [`Packaging_Card`]
- `10920/20051`: Net Card income + tips (card) Mittagstisch [`Net Card MiTi` + `MiTi_Tips_Card`]
- `10920/10910`: Tips LoLa paid via Card [`Tips_Card` - `MiTi_Tips_Card`]
- `68450/10920`: Commission for Café, Vermietung, summer party, Deposit, Rental, Cultural Payments, i.e. w/o Mittagstisch [`Commission LoLa`]
- `59991/20051`: LoLa sponsored reductions (`Sponsored Reductions`)
- `59991/20120`: LoLa sponsored meals for stagiaire (`Total Praktikum`)
- `20051/10930`: Amount LoLa owes to Mittagstisch (`Debt to MiTi`)
- `20051/30500`: Income LoLa from MiTi selling LoLa [`Gross MiTi (LoLa)` - `Contribution MiTi` = `Income LoLa MiTi`]
- `10930/10100`: Payment to Mittagstisch (`Debt to MiTi` or `20051/10930`) - posting date according to the actual payment


The first three columns after the date do not require postings.
They serve consolidation purposes:
- `Payment SumUp` has to match the bank statement showing the daily SumUp payments
  (which are posted on our account with a delay of one or more days).
- `Total Cash Debit` and `Total Card Debit` helps to reconcile the cash account ledger ("Kassendokument").
  Please note that those two columns potentially aggregate multiple entries in the cash account ledger for each day.

Where the absolute net sum for the transitory accounts must not be > 0.05, i.e.:
- for `10920`: abs(`10920/30200` + `10920/30700` + `10920/30810` + `10920/23050` + `10920/46000` + `10920/31000` + `10920/32000` +`10920/20051` + `10920/20121` + `10920/10910` - `Payment SumUp` - `68450/10920`) < 0.05
- for `20051`: abs(`10920/20051` - `20051/10930` - `20051/30200` + `59991/20051`) < 0.05
- for `20121`: abs(`10000/20121` + `10920/20121` - `20121/10000`) < 0.05

### Banana Export

The purpose of the banana export is to provide a copy/paste template with the monthly sumup postings.
It is basically a different view on the monthly summary line of the accounting report (a pivot view).
One can copy the cells and simply paste them into the ledger of the banana accounting software.

The columns in the banana.xlsx spreadsheet are:

- `Datum`: The last day of the month
- `Beleg`: Empty placeholder column
- `Beschreibung`: The posting description, always starting with "SU " (for SumUp)
- `KtSoll`: The Debit account number
- `KtHaben`: The Credit account number
- `Anzahl`: Empty placeholder column
- `Einheit`: Empty placeholder column
- `Preis/Einheit`: Empty placeholder column
- `Betrag CHF`: The posting amount

### Details Report

The details export file collects all original and derived columns that are required to build the other reports or for deeper insights.
It can be used to validate the SumUp data against the several daily shift reports (first columns).
Furthermore, it can also be used for debugging purposes, as it lists some more auxiliary columns that are used in calculations.

The columns of the resulting details export file are defined as follows:

- Generic Columns:
  - `Date`: Calendar Date
- Summary columns
  - `SU Cash`: Total Income Cash [`Sumup Cash`] or `Gross Cash` + `Tips_Cash`]
  - `SU Card`: Total Gross Income Card [`Sumup Card`] or [`Gross Card` + `Tips_Card`]
  - `SU Total`: [`Sumup Total`] or [`Gross Total` + `Tips Total`] or [`SumUp Cash` + `SumUp Card`]
  - `SU Tips`: [`Tips Total`] or [`Tips_Cash` + `Tips_Card`]
- Gross Values of consumptions of topics `MiTi`, `Cafe`, `Verm` (commissions not subtracted) split by payment method
  - `MiTi_Cash`: Gross Cash Income Mittagstisch (including LoLa beverages)
  - `MiTi_Card`: Gross Card Income Mittagstisch (including LoLa beverages)
  - `MiTi Total`: Total Gross Income Mittagstisch (including LoLa beverages) [`MiTi_Cash` + `MiTi_Card`], also [`Gross MiTi (MiTi)` + `Gross MiTi (LoLa)`]
  - `Cafe_Cash`: Gross Cash Income Café
  - `Cafe_Card`: Gross Card Income Café
  - `Cafe Total`: Total Gross Income Café [`Cafe_Cash` + `Cafe_Card`]
  - `Culture_Cash`: Gross Cash Culture items (LoLa and PaidOut)
  - `Culture_Card`: Gross Card Culture items (LoLa and PaidOut)
  - `Culture Total`: Total Gross Culture items [`Culture_Cash` + `Culture_Card`]
  - `Culture (LoLa) Cash`: Gross Cash Culture LoLa items
  - `Culture (LoLa) Card`: Gross Card Culture LoLa items
  - `Culture (LoLa) Total`: Gross Culture LoLa items [`Culture (LoLa) Cash` + `Culture (LoLa) Card`]
  - `Culture (PaidOut) Cash`: Gross Cash Culture PaidOut (to cooperation partners) items
  - `Culture (PaidOut) Card`: Gross Card Culture PaidOut (to cooperation partners) items
  - `Culture (PaidOut) Total`: Gross Culture PaidOut (to cooperation partners) items [`Culture (PaidOut) Cash` + `Culture (PaidOut) Card`]
  - `Verm_Cash`: Gross Cash Income Rentals
  - `Verm_Card`: Gross Card Income Rentals
  - `Verm Total`: Total Gross Income Rentals [`Verm_Cash` + `Verm_Card`]
  - `Packaging_Cash`: Gross Cash Key Deposit
  - `Packaging_Card`: Gross Card Key Deposit
  - `Packaging Total`: Total Gross Key Deposit [`Packaging_Cash` + `Packaging_Card`]
  - `Deposit_Cash`: Gross Cash Key Deposit
  - `Deposit_Card`: Gross Card Key Deposit
  - `Deposit Total`: Total Gross Key Deposit [`Deposit_Cash` + `Deposit_Card`]
  - `Rental_Cash`: Gross Cash Rental Payment
  - `Rental_Card`: Gross Card Rental Payment
  - `Rental Total`: Total Gross Rental Payment [`Rental_Cash` + `Rental_Card`]
  - `SoFe_Cash`: Gross Cash summer party
  - `SoFe_Card`: Gross Card summer party
  - `SoFe Total`: Total Gross summer party [`SoFe_Cash` + `SoFe_Card`]
- Gross values consumption, Tips and total reported values by payment method:
  - `Gross Cash`: Total Gross Income Cash [`MiTi_Cash` + `Cafe_Cash` + `Verm_Cash` + `SoFe_Cash` + `Deposit_Cash` + `Packaging_Cash` + `Rental_Cash` + `Culture_Cash`]
  - `Tips_Cash`: Tips Cash
  - `SumUp Cash`: Total Income Cash [`Gross Cash` + `Tips_Cash`]
  - `Gross Card`: Gross Gross Income Card [`MiTi_Card` + `Cafe_Card` + `Verm_Card` + `SoFe_Card` + `Deposit_Card` + `Packaging_Card` + `Rental_Card` + `Culture_Card`]
  - `Tips_Card`: Tips Card
  - `SumUp Card`: Total Gross Income Card [`Gross Card` + `Tips_Card`]
  - `Gross Total`: Gross Total Income [`Gross Cash` + `Gross Card`]
  - `Tips Total`: [`Tips_Cash` + `Tips_Card`]
  - `SumUp Total`: [`Gross Total` + `Tips Total`] or [`SumUp Cash` + `SumUp Card`]
- Card related payments: Gross values, commission and net values by topic:
  - `Gross Card MiTi`: Gross Card Income Mittagstisch [`MiTi_Card`] (including beverages LoLa)
  - `MiTi_Commission`: Card Commission for Mittagstisch (Menus and Tips, but not from LoLa beverages)
  - `Net Card MiTi`: Net Card Income Mittagstisch [`Gross Card MiTi` - `MiTi_Commission`] - commission on meals and tips are deducted, sales of beverages still included
  - `Gross Card LoLa`: Gross Card Income LoLa (Café, Vermietungen, summer party, Deposit, Rental, Culture) [`Cafe_Card` + `Verm_Card` + `SoFe_Card` + `Deposit_Card` + `Rental_Card` + `Culture_Card`]
  - `LoLa_Commission`: Card Commission for LoLa (non-Mittagstisch related, but including commission for items sold by MiTi)
  - `LoLa_Commission_MiTi`: Card Commission for LoLa items sold by MiTi only, so not from Café or Rentals
  - `Net Card LoLa`: Net Card Income LoLa (Café and Vermietungen) [`Gross Card LoLa` - `LoLa_Commission`]
  - `Gross Card Total`: Gross Card Income (MiTi, Café, Vermietungen) [`Gross Card MiTi` + `Gross Card LoLa`]
  - `Total Commission`: Card Commission Total (MiTi, Café, Vermietungen) [`MiTi_Commission` + `LoLa_Commission`]
  - `Net Card Total`: Total Net Card Income [`Gross Card Total` - `Total Commission`]
  - `Net Payment SumUp MiTi`: Total Net Payment SumUp Mittagstisch related (Net card payments concerning Mittagstisch (Sales from meals, tips, sales of LoLa goods paid via card)) [`MiTi_Card` + `MiTi_Tips_Card` - `MiTi_Total_Commission`]
- Tips by Topic:
  - `MiTi_Tips_Cash`: Tips for Mittagstisch paid in Cash
  - `MiTi_Tips_Card`: Tips for Mittagstisch paid by Card
  - `MiTi_Tips`: Tips for Mittagstisch (Total) [`MiTi_Tips_Cash` + `MiTi_Tips_Card`]
  - `Cafe_Tips`: Tips for Café
  - `Culture_Tips`: Tips for Cultural events
  - `Verm_Tips`: Tips for Vermietungen
- Split of Topic Mittagstisch by Owner:
  - `Gross MiTi (MiTi)`: Gross Income Mittagstisch from their own Menus (paid via Card or Cash)
  - `Gross MiTi (LoLa)`: Gross Income Mittagstisch with LoLa-items (Beverages...) (paid via Card or Cash)
  - `Gross MiTi (MiTi) Card`: Gross Income Mittagstisch from their own Menus (paid via Card only) (not including tips)
  - `Net MiTi (MiTi) Card`: Net Income Mittagstisch Menus w/o commission paid by card [`Gross MiTi (MiTi) Card` - `MiTi_Commission`]
  - `Net MiTi (LoLa)`: Net total income Mittagstisch with LoLa items w/o commission [`Gross MiTi (LoLa)` - `LoLa_Commission_MiTi`]
  - `Contribution MiTi`: Share MiTi from selling LoLa items [20% * `Net MiTi (LoLa)`]
  - `Net MiTi (LoLa) - Share LoLa`: 80% of net total income Mittagstisch with LoLa items w/o commission [`Net MiTi (LoLa)` * 0.8]
  - `Sponsored Reductions`: Reductions sponsored by LoLa [2 * (`MealCount_Reduced` + `MealCount_Praktikum`)]
  - `Debt to MiTi`: Net amount LoLa needs to pay out to Mittagstisch [`Net Payment SumUp MiTi` - `Net MiTi (LoLA) - Share LoLa` + `Sponsored Reductions`]
  - `Income LoLa MiTi`: Income LoLa from MiTi selling LoLa [`Gross MiTi (LoLa)` - `Contribution MiTi`]
  - `PaidOut Sumup`: Total PaidOut by Sumup [`Net Card Total` + `Tips_Card`]
- Statistics relevant for Mittagstisch:
  - `MealCount_Regular`: Number of regular meals per day
  - `MealCount_Reduced`: Number of meals with reductions sponsored by LoLa per day
  - `MealCount_Children`: Number of children meals per day
  - `MealCount_Praktikum`: Number of meals for stagiaire sponsored by LoLa per day
- Sponsored meal reduction for Stagiaire
  - `Total Praktikum`: Total for stagiaire meals sponsored by LoLa per day

## Development

Working rules for coding agents and developers are in [CLAUDE.md](CLAUDE.md).

Dependency updates (open Dependabot pull requests and Dependabot security alerts)
can be assessed with the Claude Code skill
[`/analyse-dependency`](.claude/skills/analyse-dependency/SKILL.md). Run it without
arguments for all open Dependabot PRs, with a PR number for a single one, or with
`alerts` followed by the pasted alerts.

### Releasing

1. Merge a PR whose title has a releasing type (e.g. `feat:` or `fix:`, see
   `release_commits` in `release-plz.toml`).
2. release-plz opens a `chore: release vX.Y.Z` PR. Merging it creates the tag.
3. The tag runs `release.yml`, which builds the binaries, creates the GitHub
   release and updates the Homebrew tap.

### Updating cargo-dist

cargo-dist generates `release.yml` and chooses the runner images when the
workflow runs. Dependabot does not update it. If a release build fails because
a runner image is not supported, cargo-dist is probably outdated. Install the
[latest version](https://github.com/axodotdev/cargo-dist/releases), then:

```bash
dist init --yes   # updates dist-workspace.toml and regenerates release.yml
dist plan         # builds nothing; validates the config
git diff
```

Merge the result with a `fix:` title to release it. Re-running the failed
workflow does not help: it uses the configuration of the old tag. PRs only run
the `plan` job, so the builds are first tested by the next release.
