package main

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"

	"github.com/luminyra/conc"
)

func main() {
	// region: pool
	pool := conc.NewPool(2, 8)
	var processed atomic.Int64
	for range 12 {
		if err := pool.Submit(context.Background(), func() { processed.Add(1) }); err != nil {
			log.Fatal(err)
		}
	}
	if err := pool.Close(); err != nil {
		log.Fatal(err)
	}
	fmt.Println(processed.Load())
	// endregion
}
