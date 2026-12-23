// Command chaos is the fault-injection harness: it crashes a GOPay service at
// a named line (see pkg/faultpoint), restarts it, and checks that the money
// and the orders still end up exactly right.
//
// For every scenario in scenarios.go it:
//
//  1. restarts the target service with FAULT_POINT=<point>,
//  2. drives one payment through the system (create order, wait for the
//     payment, have the fake customer pay or fail),
//  3. waits for the target to die with exit code 137, and restarts it
//     without FAULT_POINT (like Kubernetes would),
//  4. polls until every convergence check passes or the timeout hits.
//
// It needs the infrastructure running (make up && make topics). It builds
// and runs the four Go binaries itself. Usage:
//
//	go run ./tools/chaos                       # every scenario
//	go run ./tools/chaos -only webhook-respond # one scenario
//	go run ./tools/chaos -out docs/CONVERGENCE.md
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	orderURL   = "http://127.0.0.1:8081"
	paymentURL = "http://127.0.0.1:8082"
	auditURL   = "http://127.0.0.1:8083"
	fakeURL    = "http://127.0.0.1:9000"
)

var (
	orderDSN   = env("POSTGRES_ORDER_DSN", "postgres://gopay:gopay@127.0.0.1:55432/gopay_order?sslmode=disable")
	paymentDSN = env("POSTGRES_PAYMENT_DSN", "postgres://gopay:gopay@127.0.0.1:5433/gopay_payment?sslmode=disable")
	auditDSN   = env("POSTGRES_AUDIT_DSN", "postgres://gopay:gopay@127.0.0.1:5434/gopay_audit?sslmode=disable")
)

// childEnv is the environment every service gets. Fake keys only: the
// payment service talks to tools/fakerazorpay, never to Razorpay.
var childEnv = []string{
	"RAZORPAY_WEBHOOK_SECRET=chaos_webhook_secret",
	"RAZORPAY_KEY_ID=rzp_test_fake",
	"RAZORPAY_KEY_SECRET=fake_key_secret",
	"RAZORPAY_BASE_URL=" + fakeURL,
	"WEBHOOK_RETRY_MS=500",
}

func main() {
	only := flag.String("only", "", "run only the scenario with this name")
	out := flag.String("out", "", "write the convergence matrix (markdown) to this file")
	timeout := flag.Duration("timeout", 90*time.Second, "how long a scenario may take to converge")
	logDir := flag.String("logs", filepath.Join(os.TempDir(), "gopay-chaos"), "where service logs go")
	flag.Parse()

	if err := run(*only, *out, *timeout, *logDir); err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		os.Exit(1)
	}
}

func run(only, out string, timeout time.Duration, logDir string) error {
	binDir, err := os.MkdirTemp("", "gopay-chaos-bin")
	if err != nil {
		return err
	}
	defer os.RemoveAll(binDir)
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		return err
	}

	fmt.Println("building binaries ...")
	builds := map[string]string{
		svcOrder:       "./order-service/cmd",
		svcPayment:     "./payment-service/cmd",
		svcAudit:       "./audit-service/cmd",
		"fakerazorpay": "./tools/fakerazorpay",
	}
	for name, pkg := range builds {
		cmd := exec.Command("go", "build", "-o", filepath.Join(binDir, name), pkg)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		if err := cmd.Run(); err != nil {
			return fmt.Errorf("build %s: %w", name, err)
		}
	}

	dbs := map[string]*gorm.DB{}
	for name, dsn := range map[string]string{svcOrder: orderDSN, svcPayment: paymentDSN, svcAudit: auditDSN} {
		db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Discard})
		if err != nil {
			return fmt.Errorf("connect %s database (is `make up` running?): %w", name, err)
		}
		dbs[name] = db
	}

	sup := newSupervisor(binDir, logDir)
	defer sup.stopAll()
	for _, name := range []string{"fakerazorpay", svcAudit, svcPayment, svcOrder} {
		if err := sup.start(name, ""); err != nil {
			return err
		}
	}
	if err := waitHealthy(60 * time.Second); err != nil {
		return err
	}
	// Give the Kafka consumer groups a moment to settle on first start.
	time.Sleep(5 * time.Second)

	var results []result
	for _, sc := range scenarios {
		if only != "" && sc.Name != only {
			continue
		}
		fmt.Printf("\n=== %s  (%s, %s)\n", sc.Name, sc.Service, orDash(sc.Point))
		r := runScenario(sup, dbs, sc, timeout)
		results = append(results, r)
		fmt.Printf("    crashed=%v converged=%v in %s\n", r.Crashed, r.Converged, r.Elapsed.Round(100*time.Millisecond))
		for _, c := range r.Checks {
			fmt.Println("     ", c)
		}
		if r.Err != "" {
			fmt.Println("    ERROR:", r.Err)
		}
	}

	table := renderMatrix(results)
	fmt.Println()
	fmt.Println(table)
	if out != "" {
		if err := os.WriteFile(out, []byte(table), 0o644); err != nil {
			return err
		}
		fmt.Println("wrote", out)
	}
	for _, r := range results {
		if !r.ok() {
			return errors.New("at least one scenario did not converge")
		}
	}
	return nil
}

type result struct {
	Scenario  scenario
	Crashed   bool
	Converged bool
	Elapsed   time.Duration
	Checks    []string
	Err       string
}

func (r result) ok() bool {
	return r.Converged && (r.Crashed || r.Scenario.Point == "")
}

func runScenario(sup *supervisor, dbs map[string]*gorm.DB, sc scenario, timeout time.Duration) result {
	res := result{Scenario: sc}

	// Arm the fault point by restarting the target with FAULT_POINT set.
	if sc.Point != "" {
		if err := sup.restart(sc.Service, sc.Point); err != nil {
			res.Err = err.Error()
			return res
		}
		if err := waitHealthy(30 * time.Second); err != nil {
			// The order-service crash point fires inside a request, not at
			// start-up, so the service must be healthy here.
			res.Err = err.Error()
			return res
		}
		time.Sleep(3 * time.Second) // let a restarted consumer rejoin its group
	}

	start := time.Now()
	customerID := uuid.New() // unique per scenario, so counts are easy
	deadline := start.Add(timeout)

	// --- drive one payment ----------------------------------------------
	var orderID string
	err := retryUntil(deadline, func() error {
		id, err := createOrder(customerID)
		orderID = id
		return err
	})
	if err != nil {
		res.Err = "create order: " + err.Error()
		return finish(sup, sc, res, start)
	}

	var rzpOrderID string
	err = retryUntil(deadline, func() error {
		var p struct {
			RazorpayOrderID string `json:"razorpay_order_id"`
		}
		if err := getJSON(paymentURL+"/payments/"+orderID, &p); err != nil {
			return err
		}
		if p.RazorpayOrderID == "" {
			return errors.New("no razorpay order yet")
		}
		rzpOrderID = p.RazorpayOrderID
		return nil
	})
	if err != nil {
		res.Err = "wait for payment: " + err.Error()
		return finish(sup, sc, res, start)
	}

	err = retryUntil(deadline, func() error {
		return postJSON(fakeURL+"/dev/orders/"+rzpOrderID+"/pay", map[string]any{"outcome": sc.Outcome}, nil)
	})
	if err != nil {
		res.Err = "pay: " + err.Error()
		return finish(sup, sc, res, start)
	}

	// --- wait for convergence ------------------------------------------
	for {
		checks, allOK := convergence(dbs, sc, customerID, orderID)
		res.Checks = checks
		crashed := sup.crashed(sc.Service)
		if allOK && (crashed || sc.Point == "") {
			res.Converged = true
			break
		}
		if time.Now().After(deadline) {
			if sc.Point != "" && !crashed {
				res.Err = "the fault point was never reached"
			}
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	return finish(sup, sc, res, start)
}

func finish(sup *supervisor, sc scenario, res result, start time.Time) result {
	res.Crashed = sup.crashed(sc.Service)
	res.Elapsed = time.Since(start)
	sup.clearCrash(sc.Service)
	return res
}

// convergence runs every check against the databases and services.
func convergence(dbs map[string]*gorm.DB, sc scenario, customerID uuid.UUID, orderID string) ([]string, bool) {
	ok := true
	var lines []string
	check := func(pass bool, format string, args ...any) {
		mark := "✓"
		if !pass {
			mark = "✗"
			ok = false
		}
		lines = append(lines, mark+" "+fmt.Sprintf(format, args...))
	}
	count := func(db *gorm.DB, q string, args ...any) int64 {
		var n int64
		db.Raw(q, args...).Scan(&n)
		return n
	}

	wantOrder, wantPayment, wantEvent, wantLedger := "confirmed", "completed", "payment.settled.v1", int64(1)
	if sc.Outcome == "failed" {
		wantOrder, wantPayment, wantEvent, wantLedger = "cancelled", "failed", "payment.failed.v1", 0
	}

	var orderStatus, paymentStatus, paymentID string
	dbs[svcOrder].Raw(`SELECT status FROM orders WHERE id = ?`, orderID).Scan(&orderStatus)
	dbs[svcPayment].Raw(`SELECT status, id::text AS id FROM payments WHERE order_id = ?`, orderID).Row().Scan(&paymentStatus, &paymentID)

	check(count(dbs[svcOrder], `SELECT COUNT(*) FROM orders WHERE customer_id = ?`, customerID) == 1,
		"exactly one order for the customer")
	check(orderStatus == wantOrder, "order is %s (got %q)", wantOrder, orderStatus)
	check(count(dbs[svcOrder], `SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ?`, orderID) == 1,
		"one order.created in the order outbox")
	check(count(dbs[svcPayment], `SELECT COUNT(*) FROM payments WHERE order_id = ?`, orderID) == 1,
		"one payment row")
	check(paymentStatus == wantPayment, "payment is %s (got %q)", wantPayment, paymentStatus)
	check(count(dbs[svcPayment], `SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = ?`, orderID, wantEvent) == 1,
		"one %s in the payment outbox", wantEvent)
	if paymentID != "" {
		check(count(dbs[svcPayment], `SELECT COUNT(*) FROM ledger_transactions WHERE idempotency_key = ?`, "settle:"+paymentID) == wantLedger,
			"%d settlement(s) in the ledger", wantLedger)
	} else {
		check(false, "ledger checked (no payment yet)")
	}
	var verify struct {
		OK bool `json:"ok"`
	}
	vErr := getJSON(paymentURL+"/ledger/verify", &verify)
	check(vErr == nil && verify.OK, "GET /ledger/verify reports no violations")
	check(count(dbs[svcAudit], `SELECT COUNT(*) FROM audit_events WHERE aggregate_id = ? AND event_type = 'order.created.v1'`, orderID) == 1 &&
		count(dbs[svcAudit], `SELECT COUNT(*) FROM audit_events WHERE aggregate_id = ? AND event_type = ?`, orderID, wantEvent) == 1,
		"audit has each event exactly once")

	var fake struct {
		Orders []json.RawMessage `json:"orders"`
	}
	if err := getJSON(fakeURL+"/dev/orders?receipt="+orderID, &fake); err == nil {
		check(len(fake.Orders) == 1+sc.ExpectOrphans, "%d Razorpay order(s) created (%d orphan expected)", len(fake.Orders), sc.ExpectOrphans)
	}
	return lines, ok
}

// --- HTTP helpers ------------------------------------------------------

var httpClient = &http.Client{Timeout: 5 * time.Second}

func createOrder(customerID uuid.UUID) (string, error) {
	var resp struct {
		ID string `json:"id"`
	}
	err := postJSON(orderURL+"/orders", map[string]any{
		"customer_id": customerID.String(),
		"product_id":  uuid.New().String(),
		"amount":      "500.00",
		"currency":    "INR",
	}, &resp)
	return resp.ID, err
}

func postJSON(url string, body any, out any) error {
	b, _ := json.Marshal(body)
	resp, err := httpClient.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s: %d %s", url, resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}

func getJSON(url string, out any) error {
	resp, err := httpClient.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("GET %s: %d", url, resp.StatusCode)
	}
	return json.Unmarshal(data, out)
}

func waitHealthy(d time.Duration) error {
	deadline := time.Now().Add(d)
	for _, u := range []string{orderURL + "/healthz/live", paymentURL + "/healthz/live", auditURL + "/healthz/live", fakeURL + "/healthz"} {
		for {
			resp, err := httpClient.Get(u)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 {
					break
				}
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("%s did not become healthy", u)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	return nil
}

func retryUntil(deadline time.Time, fn func() error) error {
	var err error
	for time.Now().Before(deadline) {
		if err = fn(); err == nil {
			return nil
		}
		time.Sleep(300 * time.Millisecond)
	}
	return err
}

// --- process supervisor ------------------------------------------------

type proc struct {
	cmd     *exec.Cmd
	done    chan struct{}
	crashed bool
}

// supervisor starts the services and, like Kubernetes, restarts one the
// moment it crashes, this time without FAULT_POINT.
type supervisor struct {
	binDir, logDir string
	mu             sync.Mutex
	procs          map[string]*proc
	crashes        map[string]bool
}

func newSupervisor(binDir, logDir string) *supervisor {
	return &supervisor{binDir: binDir, logDir: logDir, procs: map[string]*proc{}, crashes: map[string]bool{}}
}

func (s *supervisor) start(name, faultPoint string) error {
	logFile, err := os.OpenFile(filepath.Join(s.logDir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	cmd := exec.Command(filepath.Join(s.binDir, name))
	cmd.Env = append(os.Environ(), childEnv...)
	if faultPoint != "" {
		cmd.Env = append(cmd.Env, "FAULT_POINT="+faultPoint)
		fmt.Fprintf(logFile, "\n----- chaos: starting with FAULT_POINT=%s -----\n", faultPoint)
	} else {
		fmt.Fprintf(logFile, "\n----- chaos: starting -----\n")
	}
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s: %w", name, err)
	}
	p := &proc{cmd: cmd, done: make(chan struct{})}
	s.mu.Lock()
	s.procs[name] = p
	s.mu.Unlock()
	go func() {
		err := cmd.Wait()
		logFile.Close()
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 137 {
			p.crashed = true
		}
		close(p.done)
		if p.crashed {
			fmt.Printf("    %s crashed (exit 137) -> restarting without FAULT_POINT\n", name)
			s.mu.Lock()
			s.crashes[name] = true
			s.mu.Unlock()
			_ = s.start(name, "")
		}
	}()
	return nil
}

func (s *supervisor) stop(name string) {
	s.mu.Lock()
	p, ok := s.procs[name]
	s.mu.Unlock()
	if !ok {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func (s *supervisor) restart(name, faultPoint string) error {
	s.stop(name)
	return s.start(name, faultPoint)
}

func (s *supervisor) crashed(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.crashes[name]
}

func (s *supervisor) clearCrash(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.crashes, name)
}

func (s *supervisor) stopAll() {
	s.mu.Lock()
	names := make([]string, 0, len(s.procs))
	for name := range s.procs {
		names = append(names, name)
	}
	s.mu.Unlock()
	for _, name := range names {
		s.stop(name)
	}
}

// --- output ------------------------------------------------------------

func renderMatrix(results []result) string {
	var b strings.Builder
	b.WriteString("# Convergence matrix\n\n")
	b.WriteString("Produced by `make chaos` (tools/chaos). Each row crashes one service at one line with `os.Exit(137)`,\n")
	b.WriteString("restarts it, and waits until every check passes: one order, the right final status, one payment,\n")
	b.WriteString("exactly one outbox event, exactly one ledger settlement (none for a failed payment), a clean\n")
	b.WriteString("`/ledger/verify`, and each event in the audit trail exactly once.\n\n")
	fmt.Fprintf(&b, "Run on %s, %s/%s, %s. Time is from the first request to the last check passing.\n\n",
		time.Now().UTC().Format("2006-01-02 15:04 MST"), runtime.GOOS, runtime.GOARCH, runtime.Version())
	b.WriteString("| # | Scenario | Crash point | Service | Payment | Crashed | Converged | Time |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|\n")
	for i, r := range results {
		fmt.Fprintf(&b, "| %d | %s | `%s` | %s | %s | %s | %s | %s |\n",
			i, r.Scenario.Name, orDash(r.Scenario.Point), r.Scenario.Service, r.Scenario.Outcome,
			yesNo(r.Crashed || r.Scenario.Point == "", r.Scenario.Point == ""), yesNo(r.Converged, false),
			r.Elapsed.Round(100*time.Millisecond))
	}
	b.WriteString("\nRows near 10s are the Kafka consumer-group session timeout: when a consumer dies without\n")
	b.WriteString("saying goodbye, the broker waits 10s (pkg/kafkax.NewReader) before giving its partitions to the\n")
	b.WriteString("restarted process. Nothing is lost while it waits; the messages are simply delivered a bit later.\n")
	b.WriteString("\n## What each crash leaves behind, and what repairs it\n\n")
	for i, r := range results {
		fmt.Fprintf(&b, "%d. **%s**: %s\n", i, r.Scenario.Name, r.Scenario.LeftBehind)
		if r.Err != "" {
			fmt.Fprintf(&b, "   - ERROR: %s\n", r.Err)
		}
	}
	return b.String()
}

func yesNo(v bool, na bool) string {
	switch {
	case na:
		return "n/a"
	case v:
		return "✓"
	default:
		return "✗"
	}
}

func orDash(s string) string {
	if s == "" {
		return "—"
	}
	return s
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
