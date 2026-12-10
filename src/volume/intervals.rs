//! Normalized, non-overlapping, non-adjacent half-open `[start, end)` intervals.

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct IntervalSet {
    ranges: Vec<(u64, u64)>,
}

impl IntervalSet {
    pub fn new() -> Self {
        Self { ranges: Vec::new() }
    }

    pub fn from_ranges(ranges: impl IntoIterator<Item = (u64, u64)>) -> Self {
        let mut set = Self::new();
        set.extend(ranges);
        set
    }

    pub fn insert(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        self.ranges.push((start, end));
        self.normalize();
    }

    pub fn extend(&mut self, ranges: impl IntoIterator<Item = (u64, u64)>) {
        self.ranges
            .extend(ranges.into_iter().filter(|&(a, b)| a < b));
        self.normalize();
    }

    pub fn remove(&mut self, start: u64, end: u64) {
        if start >= end || self.ranges.is_empty() {
            return;
        }
        let mut next = Vec::with_capacity(self.ranges.len());
        for &(a, b) in &self.ranges {
            if b <= start || a >= end {
                next.push((a, b));
                continue;
            }
            if a < start {
                next.push((a, start));
            }
            if end < b {
                next.push((end, b));
            }
        }
        self.ranges = next;
    }

    pub fn subtract(&mut self, other: &Self) {
        if self.ranges.is_empty() || other.ranges.is_empty() {
            return;
        }
        let mut remaining = Vec::with_capacity(self.ranges.len());
        for &(a, b) in &self.ranges {
            let mut cursor = a;
            let first = other.ranges.partition_point(|&(_, end)| end <= a);
            for &(x, y) in &other.ranges[first..] {
                if x >= b {
                    break;
                }
                if cursor < x {
                    remaining.push((cursor, x));
                }
                cursor = cursor.max(y).min(b);
            }
            if cursor < b {
                remaining.push((cursor, b));
            }
        }
        self.ranges = remaining;
    }

    pub fn truncate(&mut self, limit: u64) {
        let mut next = Vec::with_capacity(self.ranges.len());
        for &(a, b) in &self.ranges {
            if a < limit {
                next.push((a, b.min(limit)));
            }
        }
        self.ranges = next;
    }

    pub fn gaps_within(&self, limit: u64) -> Vec<(u64, u64)> {
        let mut cursor = 0;
        let mut gaps = Vec::new();
        for &(a, b) in &self.ranges {
            if a >= limit {
                break;
            }
            if cursor < a {
                gaps.push((cursor, a));
            }
            cursor = cursor.max(b.min(limit));
        }
        if cursor < limit {
            gaps.push((cursor, limit));
        }
        gaps
    }

    pub fn total_len(&self) -> u64 {
        self.ranges.iter().map(|&(a, b)| b - a).sum()
    }

    pub fn len(&self) -> usize {
        self.ranges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn clear(&mut self) {
        self.ranges.clear();
    }

    pub fn as_slice(&self) -> &[(u64, u64)] {
        &self.ranges
    }

    pub fn overlapping(&self, start: u64, end: u64) -> &[(u64, u64)] {
        let first = self.ranges.partition_point(|&(_, stop)| stop <= start);
        let suffix = &self.ranges[first..];
        &suffix[..suffix.partition_point(|&(begin, _)| begin < end)]
    }

    pub fn into_vec(self) -> Vec<(u64, u64)> {
        self.ranges
    }

    pub fn iter(&self) -> std::slice::Iter<'_, (u64, u64)> {
        self.ranges.iter()
    }

    fn normalize(&mut self) {
        self.ranges.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(self.ranges.len());
        for (a, b) in self.ranges.drain(..) {
            if a >= b {
                continue;
            }
            if let Some(last) = merged.last_mut()
                && a <= last.1
            {
                last.1 = last.1.max(b);
            } else {
                merged.push((a, b));
            }
        }
        self.ranges = merged;
    }
}

#[cfg(test)]
mod tests {
    use super::IntervalSet;

    #[test]
    fn merges_overlapping_and_adjacent_ranges() {
        let set = IntervalSet::from_ranges([(10, 20), (5, 10), (25, 30), (18, 22), (7, 7)]);
        assert_eq!(set.as_slice(), &[(5, 22), (25, 30)]);
        assert_eq!(set.total_len(), 22);
    }

    #[test]
    fn remove_splits_and_trims_ranges() {
        let mut set = IntervalSet::from_ranges([(0, 100)]);
        set.remove(20, 40);
        set.remove(0, 10);
        set.remove(90, 120);
        assert_eq!(set.as_slice(), &[(10, 20), (40, 90)]);
    }

    #[test]
    fn subtract_removes_multiple_ranges() {
        let mut a = IntervalSet::from_ranges([(0, 50), (60, 100)]);
        let b = IntervalSet::from_ranges([(10, 20), (30, 70), (95, 110)]);
        a.subtract(&b);
        assert_eq!(a.as_slice(), &[(0, 10), (20, 30), (70, 95)]);
    }

    #[test]
    fn truncate_and_gaps_within() {
        let mut set = IntervalSet::from_ranges([(10, 20), (30, 50)]);
        assert_eq!(set.gaps_within(60), vec![(0, 10), (20, 30), (50, 60)]);
        set.truncate(35);
        assert_eq!(set.as_slice(), &[(10, 20), (30, 35)]);
    }
}
