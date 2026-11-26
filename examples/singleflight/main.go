package main

import (
	"context"
	"fmt"
	"log"

	"github.com/luminyra/conc"
)

func main() {
	// region: singleflight
	owner, stop := context.WithCancel(context.Background())
	defer stop()
	flights := conc.NewSingleflight[string, string](owner)
	load := func(ctx context.Context) (string, error) {
		// Other in-flight calls for "profile:alice" share this result.
		return "Alice", ctx.Err()
	}
	name, err := flights.Do(context.Background(), "profile:alice", load)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(name)
	// endregion
}
