#!/bin/sh
# Compare published Go libraries in a temporary module. Pass go test flags here.
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
work=$(mktemp -d "${TMPDIR:-/tmp}/luminyra-conc-bench.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
cd "$work"
export GOWORK=off
cp "$root/benchmark_test.go" "benchmark_test.go"
cat > "go.mod" <<'MOD'
module compare

go 1.27

require (
	github.com/luminyra/conc v0.0.0
	github.com/sourcegraph/conc v0.3.0
	golang.org/x/sync v0.25.0
)
MOD
go mod edit "-replace=github.com/luminyra/conc=$root"
cat > "references_test.go" <<'GO'
package conc_test

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/sourcegraph/conc/iter"
	"github.com/sourcegraph/conc/pool"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"golang.org/x/sync/singleflight"
)

func BenchmarkGroupReference(b *testing.B) {
	ctx := b.Context()
	task := func() error { return nil }
	for b.Loop() {
		g, _ := errgroup.WithContext(ctx)
		g.SetLimit(benchWorkers)
		for range benchJobs {
			g.Go(task)
		}
		checkBenchmark(b, g.Wait())
	}
}

func BenchmarkPoolReference(b *testing.B) {
	p := pool.New().WithMaxGoroutines(benchWorkers)
	benchPool(b, func(job func()) error { p.Go(job); return nil }, func() error { p.Wait(); return nil })
}

func BenchmarkParallelMapReference(b *testing.B) {
	inputs := benchInputs()
	m := iter.Mapper[[]byte, [sha256.Size]byte]{MaxGoroutines: benchWorkers}
	for b.Loop() {
		var err error
		digestSink, err = m.MapErr(inputs, func(item *[]byte) ([sha256.Size]byte, error) {
			return sha256.Sum256(*item), nil
		})
		checkBenchmark(b, err)
	}
}

func BenchmarkSingleflightReference(b *testing.B) {
	benchSingleflight(b, referenceFlight())
}

func BenchmarkSingleflightOverlapReference(b *testing.B) {
	benchSingleflightOverlap(b, referenceFlight())
}

func referenceFlight() func(context.Context, func() int) (int, error) {
	var s singleflight.Group
	return func(ctx context.Context, load func() int) (int, error) {
		select {
		case r := <-s.DoChan("shared", func() (any, error) { return load(), nil }):
			return r.Val.(int), r.Err
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

func BenchmarkSemaphoreReference(b *testing.B) {
	s := semaphore.NewWeighted(benchWorkers)
	ctx := b.Context()
	for b.Loop() {
		checkBenchmark(b, s.Acquire(ctx, 1))
		s.Release(1)
	}
}
GO
go mod tidy
go test -run='^$' -bench=. -benchmem "$@"
