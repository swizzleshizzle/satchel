// Package cli defines satchel's commands.
package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
)

// NewRootCmd builds the command tree. Each subcommand has its own constructor
// in its own file; add it here.
func NewRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "satchel",
		Short: "Move a Linux training session between machines",
		// Execute reports errors once; usage text would bury them.
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(newInitCmd(), newListCmd(), newCheckCmd(), newDebugCmd(), newAgentCmd(),
		newNewCmd(), newRunCmd(), newStopCmd(), newSnapshotCmd(), newUpCmd(),
		newMoveCmd(), newDestroyCmd())
	return root
}

// Execute runs satchel with the process arguments and exits non-zero on error.
func Execute() {
	if err := NewRootCmd().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "satchel:", err)
		os.Exit(1)
	}
}
