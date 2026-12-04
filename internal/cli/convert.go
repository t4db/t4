package cli

import (
	"fmt"

	"github.com/sirupsen/logrus"
	"github.com/spf13/cobra"

	t4 "github.com/t4db/t4"
)

func convertToRaftCmd() *cobra.Command {
	var (
		s3     *objectStoreFlags
		enc    *objectStoreEncryptionFlags
		tmpDir string
	)
	cmd := &cobra.Command{
		Use:   "convert-to-raft",
		Short: "Convert a stopped lock mode cluster's object store to Raft mode",
		Long: `Convert a lock mode cluster to Raft mode, offline.

Stop every node first, the leader last and cleanly (SIGTERM), so that it
uploads its whole WAL and releases the leader lock. The command then
rebuilds the cluster's state from the latest checkpoint and the WAL after
it, writes it as a Raft mode checkpoint, and deletes the lock mode WAL and
the lock. Start the nodes again with --consensus raft; each one starts from
that checkpoint. Lock mode nodes refuse the store from then on.

The command refuses a lock that is still held, and a WAL that ends before
what the last leader committed. Run again after a failure, it finishes what
the last run left.`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			store, err := newObjectStoreForCommand(cmd.Context(), s3, enc)
			if err != nil {
				return err
			}
			rev, seq, err := t4.ConvertToRaft(cmd.Context(), store, tmpDir, logrus.StandardLogger())
			if err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Converted to Raft mode at revision %d (sequence %d). Start the nodes with --consensus raft.\n", rev, seq)
			return nil
		},
	}
	s3 = addObjectStoreFlags(cmd, true)
	enc = addObjectStoreEncryptionFlags(cmd)
	cmd.Flags().StringVar(&tmpDir, "tmp-dir", "", "directory for rebuilding the database, which needs room for a copy of it; empty means the system temporary directory")
	return cmd
}
