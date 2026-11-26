package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/luminyra/conc"
)

func main() {
	// region: parallel
	p := conc.Parallel{Limit: 3}
	labels, err := p.Map(context.Background(), []string{"blue", "green", "red"},
		func(_ context.Context, label string) (string, error) {
			return strings.ToUpper(label), nil
		})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(labels)
	// endregion
}
