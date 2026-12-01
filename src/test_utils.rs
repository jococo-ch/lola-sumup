use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use polars::frame::DataFrame;

/// Asserts two dataframes by first checking the shape, then by comparing row by row
/// and last but not least applying a `equals_missing`.
pub fn assert_dataframe(actual: &DataFrame, expected: &DataFrame) {
    assert_eq!(
        actual.shape(),
        expected.shape(),
        "shape of the dataframes is not matching!"
    );
    for n in 0..actual.shape().0 {
        assert_eq!(
            actual.get_row(n).unwrap(),
            expected.get_row(n).unwrap(),
            "row {n} is not matching the expectation!",
        );
    }
    assert!(actual.equals_missing(expected));
}

/// A temporary directory that is removed when it goes out of scope.
pub struct TempDir(pub PathBuf);

impl TempDir {
    /// A directory not shared with any other test, not even with another case of the same one.
    pub fn unique(name: &str) -> Self {
        static COUNTER: AtomicUsize = AtomicUsize::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        Self::new(&format!("{name}_{n}"))
    }

    pub fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("lola-sumup-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("should create the temporary directory");
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
