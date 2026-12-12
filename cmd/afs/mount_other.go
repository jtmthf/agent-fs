//go:build !linux

package main

import (
	"errors"

	"github.com/spf13/cobra"
)

func mountCmd() *cobra.Command {
	return &cobra.Command{Use: "mount FS[@REF] MOUNTPOINT", Short: "Mount a filesystem with FUSE (Linux only)", RunE: func(cmd *cobra.Command, a []string) error {
		return errors.New("FUSE mounts are supported on Linux only; run inside the agentfs dev container (see README)")
	}}
}
