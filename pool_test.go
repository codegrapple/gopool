package gopool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPanicsOnInvalidPoolSize(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on invalid pool size")
		}
	}()

	_ = New(0, 0)
}

func TestPanicsOnInvalidQueueSize(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on invalid queue size")
		}
	}()

	_ = New(4, -1)
}

func TestSequentialPerHandle(t *testing.T) {
	p := New(4, 16)
	h := p.NewHandle()

	var running int32
	var max int32

	const n = 100

	for i := 0; i < n; i++ {
		err := h.Schedule(context.Background(), func() {
			curr := atomic.AddInt32(&running, 1)
			defer atomic.AddInt32(&running, -1)

			for {
				old := atomic.LoadInt32(&max)
				if curr <= old || atomic.CompareAndSwapInt32(&max, old, curr) {
					break
				}
			}

			time.Sleep(1 * time.Millisecond)
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	p.Shutdown(context.Background())

	if max != 1 {
		t.Fatalf("tasks overlapped for same handle, max concurrency = %d", max)
	}
}

func TestParallelAcrossHandles(t *testing.T) {
	p := New(4, 16)

	h1 := p.NewHandle()
	h2 := p.NewHandle()

	start := make(chan struct{})
	var running int32
	var max int32

	task := func() {
		<-start
		cur := atomic.AddInt32(&running, 1)
		defer atomic.AddInt32(&running, -1)

		for {
			old := atomic.LoadInt32(&max)
			if cur <= old || atomic.CompareAndSwapInt32(&max, old, cur) {
				break
			}
		}

		time.Sleep(10 * time.Millisecond)
	}

	_ = h1.Schedule(context.Background(), task)
	_ = h2.Schedule(context.Background(), task)

	close(start)
	p.Shutdown(context.Background())

	if max < 2 {
		t.Fatalf("expected parallel execution, max concurrency = %d", max)
	}
}

func TestOrderPreservedPerHandle(t *testing.T) {
	p := New(4, 16)
	defer p.Shutdown(context.Background())

	h := p.NewHandle()

	var seq int32

	for i := int32(0); i < 50; i++ {
		expected := i
		_ = h.Schedule(context.Background(), func() {
			got := atomic.LoadInt32(&seq)
			if got != expected {
				t.Fatalf("out of order: expected %d, got %d", expected, got)
			}
			atomic.AddInt32(&seq, 1)
		})
	}

	p.Shutdown(context.Background())
}

func TestRecoversPanic(t *testing.T) {
	p := New(2, 8)
	defer p.Shutdown(context.Background())

	h := p.NewHandle()
	var completed int32

	_ = h.Schedule(context.Background(), func() {
		panic("test panic")
	})

	_ = h.Schedule(context.Background(), func() {
		atomic.AddInt32(&completed, 1)
	})

	p.Shutdown(context.Background())

	if completed != 1 {
		t.Fatal("subsequent task did not complete after panic")
	}
}

func TestCallsPanicHandler(t *testing.T) {
	var panicCalled int32

	p := New(2, 8, WithPanicHandler(func(strand int, r any, stack []byte) {
		t.Logf("panic in strand %d: %v\n%s", strand, r, stack)
		atomic.StoreInt32(&panicCalled, 1)
	}))
	defer p.Shutdown(context.Background())

	h := p.NewHandle()

	_ = h.Schedule(context.Background(), func() {
		panic("test panic")
	})

	p.Shutdown(context.Background())

	if atomic.LoadInt32(&panicCalled) != 1 {
		t.Fatal("panic handler was not called")
	}
}

func TestScheduleContextCancel(t *testing.T) {
	p := New(1, 0) // unbuffered, easy to block
	defer p.Shutdown(context.Background())

	h := p.NewHandle()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := h.Schedule(ctx, func() {})
	if !errors.Is(err, context.Canceled) {
		t.Fatal("expected context cancellation error")
	}
}

func TestShutdownDrains(t *testing.T) {
	p := New(2, 8)

	h := p.NewHandle()
	var count int32

	for i := 0; i < 100; i++ {
		_ = h.Schedule(context.Background(), func() {
			atomic.AddInt32(&count, 1)
		})
	}

	p.Shutdown(context.Background())

	if count != 100 {
		t.Fatalf("expected 100 tasks, got %d", count)
	}
}

func TestShutdownContextCancel(t *testing.T) {
	p := New(1, 0)
	defer p.Shutdown(context.Background())

	h := p.NewHandle()

	_ = h.Schedule(context.Background(), func() {
		time.Sleep(100 * time.Millisecond)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	err := p.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("expected shutdown to be canceled")
	}
}

func TestScheduleShutdownRace(t *testing.T) {
	p := New(4, 8)
	h := p.NewHandle()

	done := make(chan struct{})

	go func() {
		defer close(done)
		for i := 0; i < 10_000; i++ {
			_ = h.Schedule(context.Background(), func() {})
		}
	}()

	time.Sleep(time.Millisecond)
	err := p.Shutdown(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	<-done
}

func TestConcurrentShutdown(t *testing.T) {
	p := New(2, 4)

	var success int32
	var wg sync.WaitGroup

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if p.Shutdown(context.Background()) == nil {
				atomic.AddInt32(&success, 1)
			}
		}()
	}

	wg.Wait()

	if success != 1 {
		t.Fatalf("expected exactly one successful shutdown, got %d", success)
	}
}

func TestScheduleAfterShutdownBegins(t *testing.T) {
	p := New(1, 0)
	h := p.NewHandle()

	err := p.Shutdown(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	err = h.Schedule(context.Background(), func() {})
	if !errors.Is(err, ErrPoolClosed) {
		t.Fatalf("expected ErrPoolClosed, got %v", err)
	}
}

func TestShutdownWhileSendBlocked(t *testing.T) {
	p := New(1, 0)
	h := p.NewHandle()

	start := make(chan struct{})

	go func() {
		<-start
		_ = h.Schedule(context.Background(), func() {
			time.Sleep(10 * time.Millisecond)
		})
	}()

	close(start)

	time.Sleep(time.Millisecond)

	err := p.Shutdown(context.Background())
	if err != nil {
		t.Fatal(err)
	}
}
