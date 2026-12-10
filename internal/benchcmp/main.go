// Command benchcmp compares two outputs of `go test -bench`, base then head, and fails when head costs
// too much more (spec section 27): a timing at twice the base, any other measure at the base plus 10%.
package main

import (
	"bufio"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

// read gives the lowest value seen for each "Benchmark unit": the run least disturbed by its neighbours.
func read(path string) map[string]float64 {
	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	defer f.Close()
	out := map[string]float64{}
	for lines := bufio.NewScanner(f); lines.Scan(); {
		fields := strings.Fields(lines.Text())
		if len(fields) < 4 || !strings.HasPrefix(fields[0], "Benchmark") {
			continue
		}
		name := fields[0]
		if i := strings.LastIndex(name, "-"); i > 0 {
			if _, err := strconv.Atoi(name[i+1:]); err == nil {
				name = name[:i] // the GOMAXPROCS suffix, which differs between runners
			}
		}
		for i := 2; i+1 < len(fields); i += 2 {
			v, err := strconv.ParseFloat(fields[i], 64)
			if err != nil {
				continue
			}
			key := name + " " + fields[i+1]
			if old, ok := out[key]; !ok || v < old {
				out[key] = v
			}
		}
	}
	return out
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: benchcmp base.txt head.txt")
		os.Exit(2)
	}
	base, head := read(os.Args[1]), read(os.Args[2])
	keys := make([]string, 0, len(head))
	for k := range head {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	failed := false
	for _, k := range keys {
		was, ok := base[k]
		if !ok {
			fmt.Printf("new   %-58s %12.4g\n", k, head[k])
			continue
		}
		limit := was * 1.10
		if strings.HasSuffix(k, " ns/op") {
			limit = was * 2
		}
		verdict := "ok   "
		if head[k] > limit && head[k]-was > 1 {
			verdict, failed = "FAIL ", true
		}
		fmt.Printf("%s %-58s %12.4g -> %12.4g (limit %.4g)\n", verdict, k, was, head[k], limit)
	}
	if failed {
		os.Exit(1)
	}
}
