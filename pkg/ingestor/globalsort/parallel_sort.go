// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package globalsort

import (
	"math/bits"
	"slices"
	"sort"
	"sync"
)

const minParallelSortSize = 4096

// parallelSort sorts data in place using at most max(concurrency, 1) goroutines,
// including the caller. compare must support concurrent calls and must not modify
// or retain its arguments. Passing pointers avoids copying large records per comparison.
func parallelSort[T any](data []T, compare func(*T, *T) int, concurrency int) {
	concurrency = min(concurrency, len(data)/minParallelSortSize)
	if len(data) <= minParallelSortSize {
		sort.Sort(sortSlice[T]{data, compare})
		return
	}
	// Slots belong to this call and can be reused as workers finish, so an
	// uneven partition does not strand its sibling's concurrency budget. With
	// one worker, nil tokens keep the same partitioning path without spawning.
	var tokens chan struct{}
	if concurrency > 1 {
		tokens = make(chan struct{}, concurrency-1)
	}
	var workers sync.WaitGroup
	var sortRange func([]T, int)
	sortRange = func(data []T, depth int) {
		if len(data) <= minParallelSortSize || depth == 0 {
			sort.Sort(sortSlice[T]{data, compare})
			return
		}
		// Sample across the range to balance concatenated sorted file runs.
		var samples [31]*T
		step := len(data) / len(samples)
		for i := range samples {
			samples[i] = &data[step/2+i*step]
		}
		// Preserve the standard sorter's fast path for ordered and nearly
		// ordered sequential ranges without scanning every range first.
		if tokens == nil && (slices.IsSortedFunc(samples[:], compare) ||
			slices.IsSortedFunc(samples[:], func(a, b *T) int { return compare(b, a) })) {
			sort.Sort(sortSlice[T]{data, compare})
			return
		}
		slices.SortFunc(samples[:], compare)
		// Copy the pivot before partitioning moves the sampled elements.
		pivot := *samples[len(samples)/2]
		var lower, upper int
		if compare(samples[len(samples)/2-1], &pivot) == 0 || compare(&pivot, samples[len(samples)/2+1]) == 0 {
			// Duplicate pivot samples suggest a large equal range. Exclude it
			// from recursion instead of repeatedly scanning and swapping it.
			lower, upper = partitionEqualForSort(data, &pivot, compare)
		} else {
			// Keep the two-way partition for mostly distinct keys to avoid
			// moving every non-equal element through the three-way partition.
			var boundary int
			select {
			case tokens <- struct{}{}:
				// Partition disjoint halves while a worker slot is available.
				middle := len(data) / 2
				done := make(chan int, 1)
				go func() {
					done <- partitionForSort(data[:middle], &pivot, compare)
				}()
				right := partitionForSort(data[middle:], &pivot, compare)
				left := <-done
				// Return the partition slot before scheduling either child.
				<-tokens
				// Each half has low keys followed by high keys. Exchange the
				// misplaced high tail of the left half and low head of the right
				// half; their combined low range then has left+right elements.
				for i, j := left, middle+right-1; i < middle && j >= middle; i, j = i+1, j-1 {
					data[i], data[j] = data[j], data[i]
				}
				boundary = left + right
			default:
				boundary = partitionForSort(data, &pivot, compare)
			}
			lower, upper = boundary, boundary
		}
		smaller, larger := data[:lower], data[upper:]
		if len(smaller) > len(larger) {
			smaller, larger = larger, smaller
		}
		if len(larger) == 0 {
			return
		}
		select {
		case tokens <- struct{}{}:
			workers.Add(1)
			go func() {
				defer func() {
					<-tokens
					workers.Done()
				}()
				sortRange(larger, depth-1)
			}()
		default:
			sortRange(larger, depth-1)
		}
		sortRange(smaller, depth-1)
	}
	// Fall back to the standard sorter after O(log n) partition levels,
	// bounding work to O(n log n) even when the sampled pivots are poor.
	sortRange(data, 2*bits.Len(uint(len(data))))
	workers.Wait()
}

// partitionForSort returns a split where data[:split] <= pivot <= data[split:].
// The pivot need not occur in data, since each half is partitioned independently.
// pivot must not point into data, which is rearranged during partitioning.
func partitionForSort[T any](data []T, pivot *T, compare func(*T, *T) int) int {
	left, right := 0, len(data)-1
	for left <= right {
		for left <= right && compare(&data[left], pivot) < 0 {
			left++
		}
		for left <= right && compare(&data[right], pivot) > 0 {
			right--
		}
		if left > right {
			break
		}
		data[left], data[right] = data[right], data[left]
		// Advance both cursors on equal elements, including all-equal inputs.
		left++
		right--
	}
	return left
}

// partitionEqualForSort groups data into keys less than, equal to, and greater
// than pivot. The returned bounds enclose the equal range, which may be empty.
// pivot must not point into data, which is rearranged during partitioning.
func partitionEqualForSort[T any](data []T, pivot *T, compare func(*T, *T) int) (lower, upper int) {
	upper = len(data)
	for next := 0; next < upper; {
		switch order := compare(&data[next], pivot); {
		case order < 0:
			data[lower], data[next] = data[next], data[lower]
			lower++
			next++
		case order > 0:
			upper--
			data[next], data[upper] = data[upper], data[next]
		default:
			next++
		}
	}
	return lower, upper
}

// sortSlice keeps sequential sorting on the same pointer-based comparison path.
type sortSlice[T any] struct {
	data    []T
	compare func(*T, *T) int
}

func (s sortSlice[T]) Len() int           { return len(s.data) }
func (s sortSlice[T]) Less(i, j int) bool { return s.compare(&s.data[i], &s.data[j]) < 0 }
func (s sortSlice[T]) Swap(i, j int)      { s.data[i], s.data[j] = s.data[j], s.data[i] }
