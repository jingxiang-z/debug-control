package main

import (
	"os"

	"github.com/jingxiang-z/sreplane/cmd/srectl/cmd"
)

func main() {
	if err := cmd.Execute(); err != nil {
		cmd.PrintError(err)
		os.Exit(1)
	}
}
