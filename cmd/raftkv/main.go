// Command raftkv is the raftkv client and local cluster launcher.
//
//	raftkv cluster start [-n 3] [-data ./raftkv-data] [-raft-port 7001] [-http-port 8001]
//	raftkv put <key> <value>      (value "-" reads stdin)
//	raftkv get <key>
//	raftkv delete <key>
//	raftkv status
//
// Client commands talk to the nodes in -addrs or $RAFTKV_ADDRS (default
// 127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"raftkv/kv"
)

const defaultAddrs = "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003"

func usage() {
	fmt.Fprint(os.Stderr, `usage:
  raftkv cluster start [-n 3|5] [-data DIR] [-raft-port P] [-http-port P] [-raftkvd PATH]
  raftkv [-addrs host:port,...] [-timeout 10s] put <key> <value|->
  raftkv [-addrs host:port,...] [-timeout 10s] get <key>
  raftkv [-addrs host:port,...] [-timeout 10s] delete <key>
  raftkv [-addrs host:port,...] status
`)
	os.Exit(2)
}

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "cluster" {
		if len(os.Args) < 3 || os.Args[2] != "start" {
			usage()
		}
		if err := clusterStart(os.Args[3:]); err != nil {
			fmt.Fprintln(os.Stderr, "raftkv:", err)
			os.Exit(1)
		}
		return
	}

	fs := flag.NewFlagSet("raftkv", flag.ExitOnError)
	fs.Usage = usage
	addrsFlag := fs.String("addrs", envOr("RAFTKV_ADDRS", defaultAddrs), "comma-separated HTTP addresses of the nodes")
	timeout := fs.Duration("timeout", 10*time.Second, "give up after this long")
	fs.Parse(os.Args[1:])
	args := fs.Args()
	if len(args) == 0 {
		usage()
	}
	addrs := splitAddrs(*addrsFlag)
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	var err error
	switch args[0] {
	case "put":
		if len(args) != 3 {
			usage()
		}
		val := []byte(args[2])
		if args[2] == "-" {
			if val, err = io.ReadAll(io.LimitReader(os.Stdin, kv.MaxValueBytes+1)); err != nil {
				break
			}
		}
		err = kv.NewClient(addrs).Put(ctx, args[1], val)
	case "get":
		if len(args) != 2 {
			usage()
		}
		var v []byte
		var found bool
		v, found, err = kv.NewClient(addrs).Get(ctx, args[1])
		if err == nil && !found {
			fmt.Fprintf(os.Stderr, "raftkv: %q not found\n", args[1])
			os.Exit(1)
		}
		if err == nil {
			os.Stdout.Write(v)
			if len(v) > 0 && v[len(v)-1] != '\n' {
				fmt.Println()
			}
		}
	case "delete", "del":
		if len(args) != 2 {
			usage()
		}
		err = kv.NewClient(addrs).Delete(ctx, args[1])
	case "status":
		err = status(ctx, addrs)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "raftkv:", err)
		os.Exit(1)
	}
}

func status(ctx context.Context, addrs []string) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintln(w, "ADDR\tID\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tLAST\tKEYS")
	for _, a := range addrs {
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+a+"/status", nil)
		c := &http.Client{Timeout: 2 * time.Second}
		resp, err := c.Do(req)
		if err != nil {
			fmt.Fprintf(w, "%s\t-\tunreachable\t\t\t\t\t\t\n", a)
			continue
		}
		var s kv.Status
		err = json.NewDecoder(resp.Body).Decode(&s)
		resp.Body.Close()
		if err != nil {
			fmt.Fprintf(w, "%s\t-\tbad response\t\t\t\t\t\t\n", a)
			continue
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%d\t%d\t%d\t%d\n", a, s.ID, s.Role, s.Term, s.Leader,
			s.Commit, s.Applied, s.LastIndex, s.Keys)
	}
	return w.Flush()
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func splitAddrs(s string) []string {
	var out []string
	for _, a := range strings.Split(s, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}
