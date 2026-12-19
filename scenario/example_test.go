package scenario_test

import (
	"context"
	"fmt"
	"net/http"

	"github.com/leo/midbox/scenario"
)

// Adapt a trusted application handler to the synthetic delivery contract.
// Replace this handler with the project's actual notification code.
func ExampleRun() {
	handler := func(d scenario.Dependencies) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get("X-Event-ID")
			created, err := d.Complete(r.Context(), id)
			if err == nil && created {
				err = d.Notify(r.Context(), id)
			}
			if err != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		})
	}
	report, err := scenario.Run(context.Background(), scenario.Default(), scenario.Options{Handler: handler})
	if err != nil {
		panic(err)
	}
	for _, check := range report.Checks {
		fmt.Println(check.Name, check.Actual.CapturedEmails, check.Passed)
	}
	// Output:
	// retry 1 true
	// control 2 true
}
