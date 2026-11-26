package main

import (
	"context"
	"fmt"
	"log"

	"github.com/luminyra/conc"
)

func main() {
	// region: semaphore
	quota := conc.NewSemaphore(4)
	if err := quota.Acquire(context.Background(), 3); err != nil {
		log.Fatal(err)
	}
	defer quota.Release(3)
	fmt.Println(quota.TryAcquire(2)) // two units do not fit
	// endregion
}
