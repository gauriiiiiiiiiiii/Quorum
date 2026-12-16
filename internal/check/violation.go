// Package check holds the correctness checks. They see what a node sends,
// saves and applies, and what clients observe, never a node's internals.
package check

import (
	"errors"
	"fmt"
)

// Violation is an error that says which check failed.
type Violation struct {
	Check  string
	Detail string
}

func (v *Violation) Error() string { return v.Check + ": " + v.Detail }

func violation(check, format string, args ...any) error {
	return &Violation{Check: check, Detail: fmt.Sprintf(format, args...)}
}

// Name returns the check that err reports as failed, or "" if err is nil or
// not a violation.
func Name(err error) string {
	var v *Violation
	if errors.As(err, &v) {
		return v.Check
	}
	return ""
}
