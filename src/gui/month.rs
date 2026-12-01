/// The first month supported, see `month_in_range`.
pub const EARLIEST: &str = "202301";

const NAMES: [&str; 12] = [
    "Januar",
    "Februar",
    "März",
    "April",
    "Mai",
    "Juni",
    "Juli",
    "August",
    "September",
    "Oktober",
    "November",
    "Dezember",
];

/// Splits a month (`<yyyymm>`) into year and month (1 to 12).
fn parse(month: &str) -> Option<(i32, usize)> {
    let valid = month.len() == 6 && month.bytes().all(|b| b.is_ascii_digit());
    let (year, month) = valid.then(|| month.split_at(4))?;
    let month = month.parse().ok().filter(|m| (1..=12).contains(m))?;
    Some((year.parse().ok()?, month))
}

/// Returns the supported months up to `latest`, the latest one first.
pub fn months_until(latest: &str) -> Vec<String> {
    std::iter::successors(Some(latest.to_string()), |month| previous(month))
        .take_while(|month| parse(month).is_some() && month.as_str() >= EARLIEST)
        .collect()
}

pub fn next(month: &str) -> Option<String> {
    let (year, month) = parse(month)?;
    Some(match month {
        12 => format!("{:04}01", year + 1),
        _ => format!("{year:04}{:02}", month + 1),
    })
}

pub fn previous(month: &str) -> Option<String> {
    let (year, month) = parse(month)?;
    Some(match month {
        1 => format!("{:04}12", year - 1),
        _ => format!("{year:04}{:02}", month - 1),
    })
}

/// Returns the month as shown to the user, e.g. `November 2026`.
pub fn label(month: &str) -> String {
    parse(month).map_or_else(
        || month.to_string(),
        |(year, month)| format!("{} {year}", NAMES[month - 1]),
    )
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case("202611", Some("202612"), Some("202610"))]
    #[case("202612", Some("202701"), Some("202611"))]
    #[case("202701", Some("202702"), Some("202612"))]
    #[case("20261", None, None)]
    #[case("202613", None, None)]
    #[case("2026ä", None, None)]
    fn neighbours_of_a_month(
        #[case] month: &str,
        #[case] after: Option<&str>,
        #[case] before: Option<&str>,
    ) {
        assert_eq!(
            (next(month).as_deref(), previous(month).as_deref()),
            (after, before)
        );
    }

    #[rstest]
    #[case("202303", &["202303", "202302", "202301"])]
    #[case("202301", &["202301"])]
    #[case("202212", &[])]
    #[case("", &[])]
    fn months_are_listed_latest_first(#[case] latest: &str, #[case] expected: &[&str]) {
        assert_eq!(months_until(latest), expected);
    }

    #[rstest]
    #[case("202601", "Januar 2026")]
    #[case("202603", "März 2026")]
    #[case("202612", "Dezember 2026")]
    #[case("20261", "20261")]
    fn months_are_labelled_in_german(#[case] month: &str, #[case] expected: &str) {
        assert_eq!(label(month), expected);
    }
}
