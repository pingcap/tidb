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
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jfcg/sorty/v2"
	"github.com/stretchr/testify/require"
)

func TestParallelSort(t *testing.T) {
	t.Run("partition", func(t *testing.T) {
		compare := func(a, b *int) int { return cmp.Compare(*a, *b) }
		for _, input := range [][]int{nil, {1}, {1, 1, 1}, {0, 1, 2, 3}, {3, 1, 2, 0, 1}} {
			want := slices.Clone(input)
			slices.Sort(want)
			for _, pivot := range []int{-1, 0, 1, 2, 3, 4} {
				data := slices.Clone(input)
				boundary := partitionForSort(data, &pivot, compare)
				require.GreaterOrEqual(t, boundary, 0)
				require.LessOrEqual(t, boundary, len(data))
				for _, value := range data[:boundary] {
					require.LessOrEqual(t, value, pivot)
				}
				for _, value := range data[boundary:] {
					require.GreaterOrEqual(t, value, pivot)
				}
				slices.Sort(data)
				require.Equal(t, want, data)

				data = slices.Clone(input)
				lower, upper := partitionEqualForSort(data, &pivot, compare)
				require.GreaterOrEqual(t, lower, 0)
				require.LessOrEqual(t, lower, upper)
				require.LessOrEqual(t, upper, len(data))
				for _, value := range data[:lower] {
					require.Less(t, value, pivot)
				}
				for _, value := range data[lower:upper] {
					require.Equal(t, pivot, value)
				}
				for _, value := range data[upper:] {
					require.Greater(t, value, pivot)
				}
				slices.Sort(data)
				require.Equal(t, want, data)
			}
		}
	})

	type pair struct {
		key   int
		value int
	}
	compare := func(a, b pair) int { return cmp.Compare(a.key, b.key) }
	comparePointers := func(a, b *pair) int { return cmp.Compare(a.key, b.key) }
	comparePair := func(a, b pair) int {
		if order := compare(a, b); order != 0 {
			return order
		}
		return cmp.Compare(a.value, b.value)
	}
	t.Run("sequential-work", func(t *testing.T) {
		const size = 1 << 18
		for _, pattern := range []string{"sorted-runs", "sorted", "nearly-sorted", "reverse"} {
			t.Run(pattern, func(t *testing.T) {
				data := make([]pair, size)
				random := rand.New(rand.NewPCG(1, 2))
				for i := range data {
					data[i] = pair{key: random.Int(), value: i}
				}
				limit := 2 * size
				if pattern == "sorted-runs" {
					for start := 0; start < size; start += size / 32 {
						slices.SortFunc(data[start:start+size/32], compare)
					}
					// Sampled partitions should avoid the extra comparison work
					// of sending all concatenated runs to the sequential fallback.
					limit = 20 * size
				} else {
					slices.SortFunc(data, compare)
					if pattern == "nearly-sorted" {
						data[100], data[101] = data[101], data[100]
					}
					if pattern == "reverse" {
						slices.Reverse(data)
					}
				}
				comparisons := 0
				parallelSort(data, func(a, b *pair) int {
					comparisons++
					return comparePointers(a, b)
				}, 1)
				require.True(t, slices.IsSortedFunc(data, compare))
				require.LessOrEqual(t, comparisons, limit)
			})
		}
	})
	t.Run("duplicate-work", func(t *testing.T) {
		const size = 1 << 18
		for _, cardinality := range []int{1, 8} {
			for _, concurrency := range []int{1, 2, 8} {
				t.Run(fmt.Sprintf("keys=%d/concurrency=%d", cardinality, concurrency), func(t *testing.T) {
					data := make([]pair, size)
					random := rand.New(rand.NewPCG(1, 2))
					for i := range data {
						data[i] = pair{key: random.IntN(cardinality), value: i}
					}
					want := slices.Clone(data)
					slices.SortFunc(want, comparePair)
					var comparisons atomic.Int64
					parallelSort(data, func(a, b *pair) int {
						comparisons.Add(1)
						return comparePointers(a, b)
					}, concurrency)
					require.True(t, slices.IsSortedFunc(data, compare))
					// Equal keys should leave the recursion together. Allow pivot
					// sampling overhead without permitting repeated full partitions.
					limit := int64(6 * size)
					if cardinality == 1 {
						limit = 2 * size
					}
					require.LessOrEqual(t, comparisons.Load(), limit)
					slices.SortFunc(data, comparePair)
					require.Equal(t, want, data)
				})
			}
		}
	})
	patterns := []string{"random", "sorted", "reverse", "equal", "repeated", "sorted-runs", "organ-pipe"}
	for _, size := range []int{
		0, 1, 2, minParallelSortSize - 1, minParallelSortSize, minParallelSortSize + 1,
		2*minParallelSortSize - 1, 2 * minParallelSortSize, 2*minParallelSortSize + 1,
		8*minParallelSortSize + 7,
	} {
		for _, pattern := range patterns {
			t.Run(fmt.Sprintf("%s/%d", pattern, size), func(t *testing.T) {
				random := rand.New(rand.NewPCG(1, 2))
				original := make([]pair, size)
				for i := range original {
					key := i
					switch pattern {
					case "random", "sorted-runs":
						key = random.Int()
					case "reverse":
						key = size - i
					case "equal":
						key = 1
					case "repeated":
						key = random.IntN(8)
					case "organ-pipe":
						key = min(i, size-i)
					}
					original[i] = pair{key: key, value: i}
				}
				if pattern == "sorted-runs" {
					for start := 0; start < size; start += 257 {
						slices.SortFunc(original[start:min(start+257, size)], compare)
					}
				}
				want := slices.Clone(original)
				slices.SortFunc(want, comparePair)
				for _, concurrency := range []int{-1, 0, 1, 2, 3, 8, math.MaxInt} {
					t.Run(fmt.Sprintf("concurrency=%d", concurrency), func(t *testing.T) {
						data := slices.Clone(original)
						parallelSort(data, comparePointers, concurrency)
						require.True(t, slices.IsSortedFunc(data, compare))
						// Equal keys need not retain their order, but their values must stay attached.
						slices.SortFunc(data, comparePair)
						require.Equal(t, want, data)
					})
				}
			})
		}
	}
}

func TestParallelSortConcurrency(t *testing.T) {
	const size = 8 * minParallelSortSize
	type sortCall struct {
		budget    int
		data      []int
		active    atomic.Int64
		maxActive atomic.Int64
		entered   chan struct{}
	}
	budgets := []int{-1, 0, 1, 2, 3, 8, math.MaxInt}
	calls := make([]*sortCall, 0, len(budgets))
	var workers sync.WaitGroup
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer func() {
		unblock()
		workers.Wait()
	}()
	for _, budget := range budgets {
		call := &sortCall{budget: budget, data: make([]int, size), entered: make(chan struct{}, 2)}
		for i := range call.data {
			call.data[i] = i
		}
		calls = append(calls, call)
		workers.Add(1)
		go func() {
			defer workers.Done()
			var lowerEntered, upperEntered atomic.Bool
			parallelSort(call.data, func(aPtr, bPtr *int) int {
				a, b := *aPtr, *bPtr
				active := call.active.Add(1)
				for previous := call.maxActive.Load(); active > previous; previous = call.maxActive.Load() {
					if call.maxActive.CompareAndSwap(previous, active) {
						break
					}
				}
				// Hold work from separated value ranges so concurrent calls and
				// multiple workers within each parallel call overlap deterministically.
				// Let sparse pivot samples proceed until workers compare nearby values.
				nearby := a-b == 1 || b-a == 1
				lower := nearby && a < size/4 && b < size/4
				upper := nearby && a >= 3*size/4 && b >= 3*size/4
				if (lower && lowerEntered.CompareAndSwap(false, true)) ||
					(upper && upperEntered.CompareAndSwap(false, true)) {
					call.entered <- struct{}{}
					<-release
				}
				if a%64 == 0 {
					runtime.Gosched()
				}
				call.active.Add(-1)
				return cmp.Compare(a, b)
			}, budget)
		}()
	}

	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for _, call := range calls {
		for range min(max(call.budget, 1), 2) {
			select {
			case <-call.entered:
			case <-timeout.C:
				t.Fatalf("sort with concurrency %d did not reach its comparator barriers", call.budget)
			}
		}
	}
	unblock()
	workers.Wait()
	for _, call := range calls {
		require.LessOrEqual(t, call.maxActive.Load(), int64(max(call.budget, 1)), "concurrency %d", call.budget)
		if call.budget > 1 {
			require.Greater(t, call.maxActive.Load(), int64(1), "concurrency %d must allow parallel work", call.budget)
		}
		require.Zero(t, call.active.Load())
		for i, value := range call.data {
			require.Equal(t, i, value, "concurrency %d", call.budget)
		}
	}
}

func BenchmarkParallelSort(b *testing.B) {
	sizes := []int{1 << 18, 1 << 20}
	// Large fixtures need substantial memory; opt in and filter key/value sizes.
	if os.Getenv("TIDB_GLOBALSORT_BENCH_LARGE") == "1" {
		sizes = append(sizes, 10<<20, 100<<20)
	}
	for _, size := range sizes {
		b.Run(fmt.Sprintf("n=%d", size), func(b *testing.B) {
			benchmarkParallelSort(b, size)
		})
	}
}

func benchmarkParallelSort(b *testing.B, size int) {
	for _, kvSize := range []struct{ key, value int }{
		{8, 8}, {16, 8}, {32, 8}, {64, 8}, {128, 8}, {256, 8}, {1024, 8},
		{64, 64}, {64, 256}, {64, 1024},
	} {
		for _, pattern := range []string{"random", "sorted", "nearly-sorted", "reverse", "sorted-runs", "equal", "low-cardinality"} {
			prefixes := []string{"shared"}
			if pattern == "random" || pattern == "sorted-runs" {
				prefixes = append(prefixes, "none")
			}
			for _, prefix := range prefixes {
				name := fmt.Sprintf("%s/key=%d/value=%d/prefix=%s", pattern, kvSize.key, kvSize.value, prefix)
				b.Run(name, func(b *testing.B) {
					// Allocate only selected fixtures, especially for large keys and values.
					benchmarkParallelSortCase(b, size, kvSize.key, kvSize.value, pattern, prefix)
				})
			}
		}
	}
}

func benchmarkParallelSortCase(b *testing.B, size, keySize, valueSize int, pattern, prefix string) {
	type kv struct {
		key   []byte
		value []byte
	}
	compare := func(a, b kv) int { return bytes.Compare(a.key, b.key) }
	keys := make([]byte, size*keySize)
	values := make([]byte, size*valueSize)
	input := make([]kv, size)
	random := rand.New(rand.NewPCG(1, 2))
	for i := range input {
		key := keys[i*keySize : (i+1)*keySize]
		start := 0
		if prefix == "shared" {
			// Compare the full shared prefix before reaching the random suffix.
			start = keySize - 8
		}
		for offset := start; offset < keySize; offset += 8 {
			binary.BigEndian.PutUint64(key[offset:], random.Uint64())
		}
		value := values[i*valueSize : (i+1)*valueSize]
		binary.BigEndian.PutUint64(value, uint64(i))
		input[i] = kv{key: key, value: value}
	}
	switch pattern {
	case "sorted", "nearly-sorted", "reverse":
		slices.SortFunc(input, compare)
		if pattern == "nearly-sorted" {
			input[100], input[101] = input[101], input[100]
		}
		if pattern == "reverse" {
			slices.Reverse(input)
		}
	case "sorted-runs":
		for start := 0; start < size; start += size / 32 {
			slices.SortFunc(input[start:start+size/32], compare)
		}
	case "equal", "low-cardinality":
		// Use distinct buffers so equal-key comparisons still read the bytes.
		sampleKeys := slices.Clone(keys[:8*keySize])
		for i := range input {
			keyIndex := 0
			if pattern == "low-cardinality" {
				keyIndex = random.IntN(8)
			}
			copy(input[i].key, sampleKeys[keyIndex*keySize:(keyIndex+1)*keySize])
		}
	}
	for _, concurrency := range []int{1, 2, 4, 8} {
		name := fmt.Sprintf("concurrency=%d", concurrency)
		b.Run(name+"/parallelSort", func(b *testing.B) {
			data := make([]kv, size)
			b.ReportAllocs()
			b.SetBytes(int64(size * (keySize + valueSize)))
			b.ResetTimer()
			for range b.N {
				b.StopTimer()
				copy(data, input)
				b.StartTimer()
				parallelSort(data, func(a, b *kv) int { return bytes.Compare(a.key, b.key) }, concurrency)
			}
			b.StopTimer()
			require.True(b, slices.IsSortedFunc(data, compare))
		})
		b.Run(name+"/sorty", func(b *testing.B) {
			originalMaxGor := sorty.MaxGor
			sorty.MaxGor = uint64(concurrency)
			b.Cleanup(func() { sorty.MaxGor = originalMaxGor })
			data := make([]kv, size)
			lessSwap := func(i, k, r, s int) bool {
				if bytes.Compare(data[i].key, data[k].key) < 0 {
					if r != s {
						data[r], data[s] = data[s], data[r]
					}
					return true
				}
				return false
			}
			b.ReportAllocs()
			b.SetBytes(int64(size * (keySize + valueSize)))
			b.ResetTimer()
			for range b.N {
				b.StopTimer()
				copy(data, input)
				b.StartTimer()
				sorty.Sort(len(data), lessSwap)
			}
			b.StopTimer()
			require.True(b, slices.IsSortedFunc(data, compare))
		})
	}
}
