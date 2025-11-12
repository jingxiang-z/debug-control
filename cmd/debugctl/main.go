package main

import (
	"os"

	"github.com/jingxiang-z/debug-control/cmd/debugctl/cmd"
)

func main() {
	if err := cmd.Execute(); err != nil {
		cmd.PrintError(err)
		os.Exit(1)
	}
}
