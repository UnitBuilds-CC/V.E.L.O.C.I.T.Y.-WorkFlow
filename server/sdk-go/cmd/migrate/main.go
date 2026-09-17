// Command migrate runs the Velocity migration tool to convert Temporal/Restate/DBOS
// workflows to Velocity Go SDK workflows.
//
// Usage:
//
//	go run ./cmd/migrate -source <dir> -target <dir> [-framework temporal] [-dry-run]
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/UnitBuilds-CC/V.E.L.O.C.I.T.Y.-WorkFlow/server/sdk-go/migrate"
)

func main() {
	sourceDir := flag.String("source", "", "Source directory containing Temporal/Restate/DBOS workflows")
	targetDir := flag.String("target", "", "Output directory for migrated Velocity workflows")
	framework := flag.String("framework", "temporal", "Source framework (temporal, restate, dbos)")
	dryRun := flag.Bool("dry-run", false, "Preview migration without writing files")
	flag.Parse()

	if *sourceDir == "" || *targetDir == "" {
		fmt.Fprintln(os.Stderr, "Usage: migrate -source <dir> -target <dir> [-framework temporal] [-dry-run]")
		os.Exit(1)
	}

	fmt.Printf("Migrating %s → %s (framework: %s)\n", *sourceDir, *targetDir, *framework)

	result, err := migrate.BulkMigrate(*sourceDir, *targetDir, *framework, *dryRun)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Migration failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("\n=== Migration Results ===\n")
	fmt.Printf("Total files:  %d\n", result.TotalFiles)
	fmt.Printf("Migrated:     %d\n", result.Migrated)
	fmt.Printf("Failed:       %d\n", result.Failed)
	fmt.Printf("Skipped:      %d\n", result.Skipped)

	// Print any failures
	for _, r := range result.Results {
		if !r.Success && r.Error != "" {
			fmt.Printf("  FAIL: %s — %s\n", r.SourcePath, r.Error)
		}
	}

	// Generate and print intervention report
	if !*dryRun && result.Failed == 0 {
		fmt.Printf("\n=== Post-Migration Analysis ===\n")
		report, err := migrate.GenerateInterventionReport(*targetDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Warning: could not generate intervention report: %v\n", err)
		} else {
			fmt.Println(migrate.FormatInterventionReport(report))
		}
	}
}
