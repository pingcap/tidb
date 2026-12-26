// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Collecting fallible items into a list made at its final size.

/// `iter.collect::<Result<Vec<_>, _>>()` that allocates once. The standard
/// adapter hides the iterator's length (it may stop early), so its list
/// starts at four entries and grows; Go writes `make([]T, 0, len(src))`.
pub trait CollectResults<T, E>: Iterator<Item = Result<T, E>> + Sized {
    /// Every item, or the first error.
    ///
    /// # Errors
    ///
    /// The first error the iterator yields; nothing after it is evaluated.
    #[inline]
    fn collect_results(self) -> Result<Vec<T>, E> {
        let mut items = Vec::with_capacity(self.size_hint().0);
        for item in self {
            items.push(item?);
        }
        Ok(items)
    }
}

impl<T, E, I: Iterator<Item = Result<T, E>>> CollectResults<T, E> for I {}

#[cfg(test)]
mod tests {
    use super::CollectResults;

    #[test]
    fn collects_at_the_final_size_and_stops_at_the_first_error() {
        let items = (0..11).map(Ok::<_, ()>).collect_results().unwrap();
        assert_eq!((items.len(), items.capacity()), (11, 11));
        let mut seen = 0;
        let failed = (0..5).inspect(|_| seen += 1).map(|i| if i == 2 { Err(i) } else { Ok(i) }).collect_results();
        assert_eq!((failed, seen), (Err(2), 3));
    }
}
