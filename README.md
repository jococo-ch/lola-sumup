# lola-sumup

[![](https://github.com/jococo-ch/lola-sumup/actions/workflows/verify.yml/badge.svg?branch=main)](https://github.com/jococo-ch/lola-sumup/actions/workflows/verify.yml)
[![Quality gate status](https://sonarcloud.io/api/project_badges/measure?project=jococo-ch_lola-sumup&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=jococo-ch_lola-sumup)

CLI to evaluate the monthly SumUp CSV extracts and extract LoLa specific reports.

`lola-sumup` is used in the monthly closing of the Quartiertreffpunkt LoLa in Basel. It works in two steps:

1. `lola-sumup prepare` merges the SumUp sales report and transaction report of a month into an intermediate Excel file and pre-fills the columns `Topic`, `Owner` and `Purpose`. These can be corrected by hand.
2. `lola-sumup export` turns the (corrected) intermediate file into the exports for the bookkeeping and the Mittagstisch.

Without arguments, `lola-sumup` opens a window offering both steps.

## Documentation

The full documentation is in [docs/](docs/index.adoc).

## Development

Working rules for coding agents and developers are in [CLAUDE.md](CLAUDE.md), releasing and maintenance in [docs/development.adoc](docs/development.adoc).
