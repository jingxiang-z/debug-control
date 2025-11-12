package cmd

import (
	"encoding/json"
	"fmt"
	"strings"
	"text/tabwriter"
)

func printJSON(v interface{}) error {
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func renderTable(headers []string, rows [][]string) {
	tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, joinRow(headers))
	for _, row := range rows {
		fmt.Fprintln(tw, joinRow(row))
	}
	tw.Flush()
}

func joinRow(cols []string) string {
	return strings.Join(cols, "\t")
}
