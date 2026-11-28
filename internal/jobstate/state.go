// Package jobstate maps job states onto the uniqueness bitmask stored with a job.
package jobstate

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	Available = "available"
	Scheduled = "scheduled"
	Running   = "running"
	Retryable = "retryable"
	Completed = "completed"
	Cancelled = "cancelled"
	Discarded = "discarded"
	Pending   = "pending"
)

const (
	bitAvailable uint8 = 1 << iota
	bitScheduled
	bitRunning
	bitRetryable
	bitCompleted
	bitCancelled
	bitDiscarded
	bitPending
)

// RequiredMask is the set of states every custom uniqueness list must include.
const RequiredMask = bitAvailable | bitScheduled | bitRunning | bitPending

// DefaultMask conflicts with active jobs and completed jobs, not cancelled or discarded ones.
const DefaultMask = RequiredMask | bitRetryable | bitCompleted

// ParseUnique builds a bitmask. An empty name list selects DefaultMask.
func ParseUnique(names []string) (uint8, error) {
	if len(names) == 0 {
		return DefaultMask, nil
	}
	var mask uint8
	for _, name := range names {
		bit, ok := bitFor(name)
		if !ok {
			return 0, fmt.Errorf("cleat: unknown uniqueness state %q", name)
		}
		mask |= bit
	}
	if mask&RequiredMask != RequiredMask {
		return 0, fmt.Errorf("cleat: uniqueness states must include pending, scheduled, available, and running")
	}
	return mask, nil
}

// Format encodes a mask as an 8-bit string for the database.
func Format(mask uint8) string {
	return fmt.Sprintf("%08b", mask)
}

// Parse reads a mask produced by Format.
func Parse(text string) (uint8, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0, nil
	}
	v, err := strconv.ParseUint(text, 2, 8)
	if err != nil {
		return 0, err
	}
	return uint8(v), nil
}

// Holds reports whether a job in state should keep its uniqueness key.
func Holds(mask uint8, state string) bool {
	bit, ok := bitFor(state)
	if !ok {
		return false
	}
	return mask&bit != 0
}

func bitFor(state string) (uint8, bool) {
	switch state {
	case Available:
		return bitAvailable, true
	case Scheduled:
		return bitScheduled, true
	case Running:
		return bitRunning, true
	case Retryable:
		return bitRetryable, true
	case Completed:
		return bitCompleted, true
	case Cancelled:
		return bitCancelled, true
	case Discarded:
		return bitDiscarded, true
	case Pending:
		return bitPending, true
	default:
		return 0, false
	}
}
