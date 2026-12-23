// Package faultpoint lets us crash a service on purpose at a named line of code.
//
// Every "dangerous gap" in the system (after we talked to Kafka but before we
// wrote to the database, after the database commit but before we answered the
// HTTP request, ...) gets a one-line call:
//
//	faultpoint.Hit("relay.after_publish_before_mark")
//
// In normal runs FAULT_POINT is unset, so Hit is a cheap string compare that
// does nothing. When the chaos harness starts a service with
// FAULT_POINT=relay.after_publish_before_mark, the process dies on the spot
// with exit code 137 (the same code a `kill -9` gives). No deferred functions
// run, no graceful shutdown, open database transactions are abandoned. That
// is exactly what a real crash, OOM kill or power cut looks like.
//
// The harness then restarts the service without the variable and checks that
// the system still ends up correct. See tools/chaos.
package faultpoint

import (
	"fmt"
	"os"
	"sync"
)

// EnvVar is the environment variable that arms one fault point.
const EnvVar = "FAULT_POINT"

// ExitCode is what a crashed process exits with (128 + SIGKILL's 9).
const ExitCode = 137

var (
	mu   sync.RWMutex
	exit = os.Exit
	// armedOverride lets tests arm a point without touching the environment.
	armedOverride *string
)

// Hit crashes the process if name is the armed fault point.
func Hit(name string) {
	if armed() != name {
		return
	}
	// One line on stderr so the harness log shows where we died.
	fmt.Fprintf(os.Stderr, "FAULTPOINT HIT: %s (exiting %d)\n", name, ExitCode)
	mu.RLock()
	fn := exit
	mu.RUnlock()
	fn(ExitCode)
}

func armed() string {
	mu.RLock()
	defer mu.RUnlock()
	if armedOverride != nil {
		return *armedOverride
	}
	return os.Getenv(EnvVar)
}

// SetForTest arms name and replaces os.Exit with onHit for the duration of a
// test. It returns a function that restores the defaults.
func SetForTest(name string, onHit func(code int)) (restore func()) {
	mu.Lock()
	prevExit, prevArmed := exit, armedOverride
	exit = onHit
	armedOverride = &name
	mu.Unlock()
	return func() {
		mu.Lock()
		exit, armedOverride = prevExit, prevArmed
		mu.Unlock()
	}
}
