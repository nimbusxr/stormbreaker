// SPDX-License-Identifier: Apache-2.0

package sbcore

import (
	"flag"
	"runtime"
	"strconv"
	"testing"
)

// atOnce is how many parallel tests run together. The slow ones mostly wait for leases and patience
// to run out: one for each processor, go test's own number, only makes the rest wait too. Many more
// than that, and a small CI machine is too slow to keep their leases.
const atOnce = 8

func TestMain(m *testing.M) {
	flag.Parse()
	asked := false
	flag.Visit(func(f *flag.Flag) { asked = asked || f.Name == "test.parallel" })
	if !asked {
		if err := flag.Set("test.parallel", strconv.Itoa(max(atOnce, runtime.GOMAXPROCS(0)))); err != nil {
			panic(err)
		}
	}
	m.Run()
}
