package actor

import (
	"errors"
	"fmt"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/eviction"
)

const maxGroupWindow = 20 * time.Millisecond

var errNilPublisher = errors.New("actor: the publisher is nil")

// Validate checks the options after applying defaults. Its error names each
// invalid field, except one whose default depends on another invalid field.
func (o Options) Validate() error {
	o.defaults()
	var c optionChecks
	c.require(o.GroupWindow <= maxGroupWindow, "GroupWindow is %s; must be at most %s", o.GroupWindow, maxGroupWindow)

	if c.atLeast("Cache.MaxActors", int64(o.Cache.MaxActors), 1) {
		c.atLeast("Cache.MaxOpenDBs", int64(o.Cache.MaxOpenDBs), 1)
	}
	if c.positive("Cache.IdleDBClose", o.Cache.IdleDBClose) {
		c.require(o.Cache.IdleEvict > o.Cache.IdleDBClose,
			"Cache.IdleEvict (%s) must be greater than Cache.IdleDBClose (%s)", o.Cache.IdleEvict, o.Cache.IdleDBClose)
	}
	if c.atLeast("Cache.DiskHigh", o.Cache.DiskHigh, maxWorkingSet) {
		c.atLeast("Cache.DiskLow", o.Cache.DiskLow, 1)
		c.require(o.Cache.DiskLow < o.Cache.DiskHigh,
			"Cache.DiskLow (%d) must be less than Cache.DiskHigh (%d)", o.Cache.DiskLow, o.Cache.DiskHigh)
	}

	c.atLeast("Admission.MaxRequests", int64(o.Admission.MaxRequests), 1)
	c.atLeast("Admission.MaxStreams", int64(o.Admission.MaxStreams), 1)
	c.atLeast("Admission.MaxBytes", int64(o.Admission.MaxBytes), 1)
	c.atLeast("Admission.MaxTotalBytes", int64(o.Admission.MaxTotalBytes), 1)
	c.positive("Admission.MaxWait", o.Admission.MaxWait)
	window := max(0, o.GroupWindow)
	c.require(o.Admission.MaxPendingAge > window,
		"Admission.MaxPendingAge (%s) must be greater than GroupWindow (%s)", o.Admission.MaxPendingAge, window)
	c.positive("Admission.ActivationTimeout", o.Admission.ActivationTimeout)

	c.require(eviction.ValidPolicy(o.Eviction.Policy), "Eviction.Policy is %q; must be one of %s", o.Eviction.Policy, eviction.PolicyList())
	c.atLeast("Eviction.MaxConcurrentRestores", int64(o.Eviction.MaxConcurrentRestores), 0)
	c.atLeast("Eviction.SampleK", int64(o.Eviction.SampleK), 1)
	c.band("Eviction.Mem", o.Eviction.MemLowPct, o.Eviction.MemHighPct)
	c.band("Eviction.FD", o.Eviction.FDLowPct, o.Eviction.FDHighPct)
	c.band("Eviction.Disk", o.Eviction.DiskLowPct, o.Eviction.DiskHighPct)
	return errors.Join(c...)
}

type optionChecks []error

func (c *optionChecks) require(ok bool, format string, args ...any) bool {
	if !ok {
		*c = append(*c, fmt.Errorf("actor: "+format, args...))
	}
	return ok
}

func (c *optionChecks) atLeast(field string, got, want int64) bool {
	return c.require(got >= want, "%s is %d; must be at least %d", field, got, want)
}

func (c *optionChecks) positive(field string, got time.Duration) bool {
	return c.require(got > 0, "%s is %s; must be positive", field, got)
}

func (c *optionChecks) band(field string, low, high int) {
	c.require(low >= 1 && low < high && high <= 99,
		"%sLowPct (%d) and %sHighPct (%d) must satisfy 1 <= low < high <= 99; set both or neither", field, low, field, high)
}
