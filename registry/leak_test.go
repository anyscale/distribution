package registry

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/distribution/distribution/v3/configuration"
	"github.com/distribution/distribution/v3/internal/dcontext"
	_ "github.com/distribution/distribution/v3/registry/storage/driver/inmemory"
)

// TestRebuildDoesNotLeakGoroutines simulates a process that repeatedly tears
// down and recreates a registry (e.g. on credential rotation) and asserts the
// old registries' background goroutines (upload purger, event broadcaster) do
// not accumulate.
func TestRebuildDoesNotLeakGoroutines(t *testing.T) {
	config := &configuration.Configuration{
		Storage: configuration.Storage{"inmemory": configuration.Parameters{}},
	}
	config.HTTP.Addr = "127.0.0.1:15999"
	config.Log.Level = "error"

	rebuild := func() {
		reg, err := NewRegistry(dcontext.Background(), config)
		if err != nil {
			t.Fatalf("NewRegistry: %v", err)
		}
		done := make(chan struct{})
		go func() { _ = reg.ListenAndServe(); close(done) }()
		time.Sleep(100 * time.Millisecond) // let it bind
		if err := reg.Shutdown(context.Background()); err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		<-done
	}

	rebuild() // warm up process-global state (otel, health)
	runtime.GC()
	before := runtime.NumGoroutine()

	const iterations = 10
	for i := 0; i < iterations; i++ {
		rebuild()
	}

	var after int
	for i := 0; i < 50; i++ { // allow stragglers to exit
		runtime.GC()
		after = runtime.NumGoroutine()
		if after <= before+2 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("goroutines grew from %d to %d over %d rebuilds", before, after, iterations)
}
