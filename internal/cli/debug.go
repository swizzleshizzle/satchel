package cli

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"satchel/internal/crypt"
	"satchel/internal/session"
	"satchel/internal/snapshot"
)

func newDebugCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "debug",
		Short: "Look inside stored data",
	}
	cmd.AddCommand(&cobra.Command{
		Use:   "index <name>",
		Short: "Print every path in a session's last confirmed snapshot",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			e, err := loadEnv(cmd.ErrOrStderr())
			var d crypt.Domain
			if err == nil {
				d, err = e.domain(args[0])
			}
			if err == nil {
				err = runDebugIndex(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), e.book, d, args[0])
			}
			if err != nil {
				return fmt.Errorf("debug index: %w", err)
			}
			return nil
		},
	})
	return cmd
}

func runDebugIndex(ctx context.Context, out, errOut io.Writer, b session.Book, d crypt.Domain, name string) error {
	if err := session.ValidName(name); err != nil {
		return err
	}
	look, err := b.Look(ctx, name)
	if err != nil {
		return err
	}
	for _, line := range look.Warnings(name) {
		fmt.Fprintln(errOut, line)
	}
	if look.Missing() {
		return fmt.Errorf("the confirmed snapshot %s of %q is not in the storage any more", look.Snapshot.ID, name)
	}
	_, idx, err := snapshot.Read(ctx, b.Store, d, name, look.Snapshot)
	if err != nil {
		return err
	}
	for _, e := range idx.Entries {
		if _, err := fmt.Fprintln(out, printablePath(e.Path)); err != nil {
			return fmt.Errorf("print the index: %w", err)
		}
	}
	return nil
}

// printablePath quotes a path that would not be one plain line on a terminal,
// or that would look like a quoted one. File names are whatever the session's programs made them.
func printablePath(p string) string {
	if strings.HasPrefix(p, `"`) || !utf8.ValidString(p) || strings.ContainsFunc(p, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return strconv.Quote(p)
	}
	return p
}
