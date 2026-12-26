package main

import (
	"fmt"
	"os"
)

// version is set by release builds.
var version = "dev"

func main() {
	if len(os.Args) == 2 && os.Args[1] == "version" {
		fmt.Println(version)
		return
	}
	fmt.Fprintln(os.Stderr, "usage: hurdly version")
	os.Exit(2)
}
