// Package main is the entry point of the amrelay binary.
//
// amrelay relays alerts between several Prometheus Alertmanager instances
// and a centralized Keep. The real wiring (configuration, polling, delivery)
// is added in later milestones; for now the command only reports its version.
package main

import "fmt"

// version is overridden at build time with
// -ldflags "-X main.version=<version>".
var version = "dev"

func main() {
	fmt.Printf("amrelay version %s\n", version)
}
