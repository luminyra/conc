package main

import (
	"context"
	"fmt"
	"log"

	"github.com/luminyra/conc"
)

func main() {
	// region: group
	ctx := context.Background()
	g := conc.NewGroup(ctx, conc.GroupConfig{Limit: 2})
	values := []int{2, 3, 4}
	squares := make([]int, len(values))
	for i, n := range values {
		if err := g.Go(func(context.Context) error {
			squares[i] = n * n
			return nil
		}); err != nil {
			break // Wait reports the outcome of the group.
		}
	}
	if err := g.Wait(); err != nil {
		log.Fatal(err)
	}
	fmt.Println(squares)
	// endregion
}
