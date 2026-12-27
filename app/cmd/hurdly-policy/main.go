// hurdly-policy exports a sanitized portable configuration snapshot.
package main

import (
	"fmt"
	"github.com/d1ys3nk0/hurdly-core/app/internal/config"
	"github.com/d1ys3nk0/hurdly-core/app/internal/policyexport"
	"os"
)

func export(path string) ([]byte, error) {
	c, err := config.Load(path)
	if err != nil {
		return nil, err
	}
	return policyexport.Export(c)
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: hurdly-policy CONFIG")
		os.Exit(2)
	}
	data, err := export(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "invalid portable configuration")
		os.Exit(1)
	}
	fmt.Println(string(data))
}
