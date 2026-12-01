use serde::{Deserialize, Serialize};

/// The size of the content of the window, independent of the zoom factor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WindowSize {
    pub width: u32,
    pub height: u32,
}

impl Default for WindowSize {
    fn default() -> Self {
        Self {
            width: 900,
            height: 820,
        }
    }
}

pub const MIN_SIZE: WindowSize = WindowSize {
    width: 560,
    height: 560,
};

const MAX_EXTENT: u32 = 10_000;

/// How long the size has to remain the same until resizing is considered done, in seconds.
pub const SETTLE_TIME: f64 = 0.5;

/// Detects when the user is done resizing the window.
#[derive(Default)]
pub struct ResizeTracker {
    known: Option<WindowSize>,
    pending: Option<(WindowSize, f64)>,
}

impl WindowSize {
    /// Limits the size to what can be shown, as the settings may have been edited by hand.
    pub fn limited(self) -> Self {
        Self {
            width: self.width.clamp(MIN_SIZE.width, MAX_EXTENT),
            height: self.height.clamp(MIN_SIZE.height, MAX_EXTENT),
        }
    }
}

impl ResizeTracker {
    /// Takes note of the current size, returning it once it has settled after a change.
    /// The first size is the initial one of the window, hence not a change.
    pub fn observe(&mut self, size: WindowSize, now: f64) -> Option<WindowSize> {
        let known = *self.known.get_or_insert(size);
        if size == known {
            self.pending = None;
            return None;
        }
        match self.pending {
            Some((pending, since)) if pending == size => {
                (now - since >= SETTLE_TIME).then(|| self.flush()).flatten()
            }
            _ => {
                self.pending = Some((size, now));
                None
            }
        }
    }

    pub fn is_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Forgets a change that was not made by resizing, e.g. by maximizing the window.
    pub fn discard(&mut self) {
        self.pending = None;
    }

    /// Returns the changed size even if it has not settled yet.
    pub fn flush(&mut self) -> Option<WindowSize> {
        let (size, _) = self.pending.take()?;
        self.known = Some(size);
        Some(size)
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use rstest::rstest;

    use super::*;

    fn size(width: u32, height: u32) -> WindowSize {
        WindowSize { width, height }
    }

    #[rstest]
    #[case(size(900, 820), size(900, 820))]
    #[case(size(0, 10), size(560, 560))]
    #[case(size(u32::MAX, 700), size(10_000, 700))]
    fn the_size_is_limited(#[case] given: WindowSize, #[case] expected: WindowSize) {
        assert_eq!(given.limited(), expected);
    }

    #[test]
    fn the_initial_size_is_not_a_change() {
        let mut tracker = ResizeTracker::default();
        let observed = [0.0, 1.0, 2.0].map(|now| tracker.observe(size(900, 820), now));
        assert_eq!(observed, [None; 3]);
        assert_eq!((tracker.is_pending(), tracker.flush()), (false, None));
    }

    #[test]
    fn a_change_is_reported_once_after_it_has_settled() {
        let mut tracker = ResizeTracker::default();
        let observed = [
            (900, 0.0),
            (910, 1.0),
            (920, 1.4),
            (920, 1.8),
            (920, 1.9),
            (920, 5.0),
        ]
        .map(|(width, now)| tracker.observe(size(width, 820), now));
        let expected = [None, None, None, None, Some(size(920, 820)), None];
        assert_eq!(observed, expected);
        assert!(!tracker.is_pending());
    }

    #[test]
    fn a_change_taken_back_is_not_reported() {
        let mut tracker = ResizeTracker::default();
        let observed = [(900, 0.0), (910, 1.0), (900, 1.2), (900, 3.0)]
            .map(|(width, now)| tracker.observe(size(width, 820), now));
        assert_eq!(observed, [None; 4]);
        assert_eq!(tracker.flush(), None);
    }

    #[test]
    fn a_change_not_settled_yet_can_be_flushed() {
        let mut tracker = ResizeTracker::default();
        tracker.observe(size(900, 820), 0.0);
        tracker.observe(size(910, 820), 1.0);
        assert!(tracker.is_pending());
        assert_eq!(tracker.flush(), Some(size(910, 820)));
        assert_eq!(tracker.flush(), None);
    }

    #[test]
    fn a_change_turning_out_to_be_a_maximization_is_discarded() {
        let mut tracker = ResizeTracker::default();
        tracker.observe(size(900, 820), 0.0);
        tracker.observe(size(1920, 1080), 1.0);
        tracker.discard();
        assert_eq!((tracker.is_pending(), tracker.flush()), (false, None));
        assert_eq!(tracker.observe(size(900, 820), 2.0), None);
        assert!(!tracker.is_pending());
    }
}
