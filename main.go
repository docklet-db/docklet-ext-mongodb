// docklet-driver-mongodb: Docklet's MongoDB driver, a pure-Go process Docklet
// starts and talks to over stdin/stdout NDJSON (protocol.go).
package main

import (
	"fmt"
	"os"
)

// DriverVersion must match manifest.json's version (verified by tests).
const DriverVersion = "0.1.0"

func main() {
	if err := Serve(NewMongoDriver(), DriverVersion, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
