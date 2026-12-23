package faultpoint

import "testing"

func TestHitDoesNothingWhenNotArmed(t *testing.T) {
	called := false
	restore := SetForTest("some.other.point", func(int) { called = true })
	defer restore()

	Hit("relay.after_publish_before_mark")

	if called {
		t.Fatal("Hit crashed for a point that was not armed")
	}
}

func TestHitExitsWith137WhenArmed(t *testing.T) {
	got := -1
	restore := SetForTest(RelayAfterPublishBeforeMark, func(code int) { got = code })
	defer restore()

	Hit(RelayAfterPublishBeforeMark)

	if got != ExitCode {
		t.Fatalf("exit code = %d, want %d", got, ExitCode)
	}
}

func TestConsumerPointName(t *testing.T) {
	want := "consumer.payment.order_created.after_handle_before_commit"
	if got := ConsumerAfterHandleBeforeCommit("payment.order_created"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
