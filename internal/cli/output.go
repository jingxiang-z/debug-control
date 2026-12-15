package cli

import (
	"encoding/json"
	"fmt"
	"strings"
	"text/tabwriter"

	"sigs.k8s.io/yaml"
)

func (a *app) printJSON(v interface{}) error {
	enc := json.NewEncoder(a.stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func (a *app) renderTable(headers []string, rows [][]string) error {
	tw := tabwriter.NewWriter(a.stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, joinRow(headers))
	for _, row := range rows {
		fmt.Fprintln(tw, joinRow(row))
	}
	return tw.Flush()
}

func joinRow(cols []string) string {
	return strings.Join(cols, "\t")
}

func (a *app) structured() bool { return a.useJSON() || a.OutputFormat == "yaml" }

func (a *app) printStructured(value any) error {
	if a.useJSON() {
		return a.printJSON(value)
	}
	data, err := yaml.Marshal(value)
	if err != nil {
		return err
	}
	_, err = a.stdout.Write(data)
	return err
}
