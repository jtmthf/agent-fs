package main

import (
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/spf13/cobra"

	pb "agentfs/pkg/protocol/agentfs/v1"
)

func modeString(f *pb.FileInfo) string {
	t := map[string]byte{"dir": 'd', "symlink": 'l', "fifo": 'p', "socket": 's', "char": 'c', "block": 'b'}[f.Type]
	if t == 0 {
		t = '-'
	}
	b := []byte{t}
	for i := 8; i >= 0; i-- {
		if f.Mode&(1<<uint(i)) != 0 {
			b = append(b, "rwxrwxrwx"[8-i])
		} else {
			b = append(b, '-')
		}
	}
	return string(b)
}

func fileCommands() []*cobra.Command {
	var long bool
	ls := &cobra.Command{Use: "ls FS[@REF][:/PATH]", Short: "List a directory through the API", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ref, p := splitTarget(a[0])
		r, err := cl().Files.ListDir(ctx(), connect.NewRequest(&pb.PathRequest{Filesystem: fs, Ref: ref, Path: p}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			for _, e := range r.Msg.Entries {
				if long {
					name := e.Name
					if e.Type == "symlink" {
						name += " -> " + e.Target
					}
					fmt.Printf("%s %3d %5d %5d %10d %s %s\n", modeString(e), e.Nlink, e.Uid, e.Gid, e.Size, time.Unix(0, e.MtimeNs).Format("Jan _2 15:04"), name)
				} else {
					fmt.Println(e.Name)
				}
			}
		})
		return nil
	}}
	ls.Flags().BoolVarP(&long, "long", "l", false, "long listing")

	stat := &cobra.Command{Use: "stat FS[@REF]:/PATH", Short: "Show file metadata", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ref, p := splitTarget(a[0])
		r, err := cl().Files.Stat(ctx(), connect.NewRequest(&pb.PathRequest{Filesystem: fs, Ref: ref, Path: p}))
		if err != nil {
			return err
		}
		out(r.Msg, nil)
		return nil
	}}

	var off, length int64
	cat := &cobra.Command{Use: "cat FS[@REF]:/PATH", Aliases: []string{"read"}, Short: "Read a file through the API", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ref, p := splitTarget(a[0])
		st, err := cl().Files.ReadFile(ctx(), connect.NewRequest(&pb.ReadFileRequest{Filesystem: fs, Ref: ref, Path: p, Offset: off, Length: length}))
		if err != nil {
			return err
		}
		defer st.Close()
		for st.Receive() {
			os.Stdout.Write(st.Msg().Data)
		}
		return st.Err()
	}}
	cat.Flags().Int64Var(&off, "offset", 0, "start offset")
	cat.Flags().Int64Var(&length, "length", 0, "bytes to read (0: to end)")

	var appendMode, excl, parents bool
	var mode uint32
	var expGen int64 = -1
	var expVer, msg string
	write := &cobra.Command{Use: "write FS[@BRANCH]:/PATH [LOCAL_FILE|-]", Short: "Write a file through the API (committed on return)", Args: cobra.RangeArgs(1, 2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, br, p := splitTarget(a[0])
		var data []byte
		var err error
		if len(a) == 1 || a[1] == "-" {
			data, err = io.ReadAll(os.Stdin)
		} else {
			data, err = os.ReadFile(a[1])
		}
		if err != nil {
			return err
		}
		req := &pb.WriteFileRequest{Filesystem: fs, Branch: br, Path: p, Data: data, Mode: mode, MkdirAll: parents, Append: appendMode, Exclusive: excl, Message: msg}
		if expGen >= 0 {
			req.ExpectedGeneration = &expGen
		}
		if cmd.Flags().Changed("expected-version") {
			req.ExpectedVersion = &expVer
		}
		r, err := cl().WriteFile(ctx(), req)
		if err != nil {
			return err
		}
		out(r, func() {
			fmt.Printf("wrote %d bytes to %s (generation %d, version %s)\n", len(data), p, r.Generation, r.File.GetVersion())
		})
		return nil
	}}
	write.Flags().BoolVar(&appendMode, "append", false, "append")
	write.Flags().BoolVar(&excl, "exclusive", false, "fail if the file exists")
	write.Flags().BoolVarP(&parents, "parents", "p", true, "create parent directories")
	write.Flags().Uint32Var(&mode, "mode", 0o644, "file mode")
	write.Flags().Int64Var(&expGen, "expected-generation", -1, "fail unless the branch is at this generation")
	write.Flags().StringVar(&expVer, "expected-version", "", `fail unless the file has this version ("" = must not exist)`)
	write.Flags().StringVarP(&msg, "message", "m", "", "commit message")

	var mkParents bool
	mkdir := &cobra.Command{Use: "mkdir FS[@BRANCH]:/PATH", Short: "Create a directory", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		fs, br, p := splitTarget(a[0])
		r, err := cl().Files.Mkdir(ctx(), connect.NewRequest(&pb.MkdirRequest{Filesystem: fs, Branch: br, Path: p, Parents: mkParents}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {})
		return nil
	}}
	mkdir.Flags().BoolVarP(&mkParents, "parents", "p", false, "create parents")

	var recursive bool
	rm := &cobra.Command{Use: "rm FS[@BRANCH]:/PATH", Short: "Remove a file or directory", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		fs, br, p := splitTarget(a[0])
		r, err := cl().Files.Remove(ctx(), connect.NewRequest(&pb.RemoveRequest{Filesystem: fs, Branch: br, Path: p, Recursive: recursive}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {})
		return nil
	}}
	rm.Flags().BoolVarP(&recursive, "recursive", "r", false, "remove directories recursively")

	var noReplace bool
	mv := &cobra.Command{Use: "mv FS[@BRANCH]:/FROM /TO", Short: "Rename (atomic)", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, br, p := splitTarget(a[0])
		r, err := cl().Files.Rename(ctx(), connect.NewRequest(&pb.RenameRequest{Filesystem: fs, Branch: br, From: p, To: a[1], NoReplace: noReplace}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {})
		return nil
	}}
	mv.Flags().BoolVar(&noReplace, "no-replace", false, "fail if the target exists")

	ln := &cobra.Command{Use: "symlink FS[@BRANCH]:/PATH TARGET", Short: "Create a symbolic link", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, br, p := splitTarget(a[0])
		r, err := cl().Files.Symlink(ctx(), connect.NewRequest(&pb.SymlinkRequest{Filesystem: fs, Branch: br, Path: p, Target: a[1]}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {})
		return nil
	}}

	var limit int32
	glob := &cobra.Command{Use: "glob FS[@REF] PATTERN", Short: "Find paths matching a glob (supports **)", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ref, _ := splitTarget(a[0])
		r, err := cl().Files.Glob(ctx(), connect.NewRequest(&pb.GlobRequest{Filesystem: fs, Ref: ref, Pattern: a[1], Limit: limit}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			for _, e := range r.Msg.Entries {
				fmt.Println(e.Path)
			}
		})
		return nil
	}}
	glob.Flags().Int32Var(&limit, "limit", 10000, "maximum results")

	var include string
	grep := &cobra.Command{Use: "grep FS[@REF][:/ROOT] REGEX", Short: "Search file contents server-side", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ref, root := splitTarget(a[0])
		r, err := cl().Files.Grep(ctx(), connect.NewRequest(&pb.GrepRequest{Filesystem: fs, Ref: ref, Root: root, Regex: a[1], Glob: include, Limit: limit}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			for _, m := range r.Msg.Matches {
				fmt.Printf("%s:%d:%s\n", m.Path, m.Line, m.Text)
			}
		})
		return nil
	}}
	grep.Flags().StringVar(&include, "glob", "", "only files whose name matches this glob")
	grep.Flags().Int32Var(&limit, "limit", 1000, "maximum matches")

	find := &cobra.Command{Use: "find FS[@REF][:/ROOT] REGEX", Short: "Search paths by regular expression", Args: cobra.ExactArgs(2), RunE: func(cmd *cobra.Command, a []string) error {
		fs, ref, root := splitTarget(a[0])
		r, err := cl().Files.SearchPaths(ctx(), connect.NewRequest(&pb.SearchPathsRequest{Filesystem: fs, Ref: ref, Root: root, Regex: a[1], Limit: limit}))
		if err != nil {
			return err
		}
		out(r.Msg, func() {
			for _, e := range r.Msg.Entries {
				fmt.Println(e.Path)
			}
		})
		return nil
	}}
	find.Flags().Int32Var(&limit, "limit", 10000, "maximum results")

	watch := &cobra.Command{Use: "watch FS[@BRANCH][:/PREFIX]", Short: "Stream change events", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, a []string) error {
		fs, br, p := splitTarget(a[0])
		st, err := cl().Files.Watch(ctx(), connect.NewRequest(&pb.WatchRequest{Filesystem: fs, Branch: br, Prefix: p}))
		if err != nil {
			return err
		}
		defer st.Close()
		for st.Receive() {
			if flagJSON {
				fmt.Printf(`{"op":%q,"path":%q}`+"\n", st.Msg().Op, st.Msg().Path)
			} else {
				fmt.Printf("%s %-7s %s\n", time.Now().Format("15:04:05.000"), st.Msg().Op, st.Msg().Path)
			}
		}
		if err := st.Err(); err != nil && !strings.Contains(err.Error(), "canceled") {
			return err
		}
		return nil
	}}
	return []*cobra.Command{ls, stat, cat, write, mkdir, rm, mv, ln, glob, grep, find, watch}
}
