package goruntimebench

import (
	"runtime"
	"sync"
	"testing"
)

// Same-P unbuffered ping-pong round (two goroutines, GOMAXPROCS=1).
func BenchmarkSamePPingPong(b *testing.B) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	a, c := make(chan int), make(chan int)
	go func() {
		for v := range a {
			c <- v
		}
	}()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a <- i
		<-c
	}
	close(a)
}

// Two goroutines on one P alternating Gosched.
func BenchmarkSamePYield(b *testing.B) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	done := make(chan struct{})
	n := b.N
	go func() {
		for i := 0; i < n; i++ {
			runtime.Gosched()
		}
		close(done)
	}()
	b.ResetTimer()
	for i := 0; i < n; i++ {
		runtime.Gosched()
	}
	<-done
}

// Uncontended buffered send+recv on one goroutine.
func BenchmarkUncontendedSendRecv(b *testing.B) {
	ch := make(chan int, 1024)
	for i := 0; i < b.N; i++ {
		ch <- i
		<-ch
	}
}

// go + join (WaitGroup) of an empty goroutine.
func BenchmarkSpawnJoin(b *testing.B) {
	var wg sync.WaitGroup
	for i := 0; i < b.N; i++ {
		wg.Add(1)
		go func() { wg.Done() }()
		wg.Wait()
	}
}

// Contended Mutex across goroutines on all Ps.
func BenchmarkMutexContended(b *testing.B) {
	var mu sync.Mutex
	x := 0
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mu.Lock()
			x++
			mu.Unlock()
		}
	})
}

// Unbuffered ping-pong round between goroutines free to run on any P
// (GOMAXPROCS = cores), the counterpart of a cross-worker hand-off.
func BenchmarkCrossPPingPong(b *testing.B) {
	a, c := make(chan int), make(chan int)
	go func() {
		for v := range a {
			c <- v
		}
	}()
	done := make(chan struct{})
	n := b.N
	b.ResetTimer()
	go func() {
		for i := 0; i < n; i++ {
			a <- i
			<-c
		}
		close(done)
	}()
	<-done
	close(a)
}
