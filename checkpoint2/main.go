// Qazaq Text Lab: an interactive text analyzer with a concurrent worker pool.
package main

import (
	"flag"
	"fmt"
	"os"

	"sis/internal/cli"
)

func main() {
	workers := flag.Int("workers", 3, "number of worker goroutines (at least 2)")
	queue := flag.Int("queue", 5, "capacity of the task queue")
	flag.Parse()

	if err := cli.Run(os.Stdin, os.Stdout, *workers, *queue); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
