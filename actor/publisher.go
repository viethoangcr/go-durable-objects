package actor

import "context"

// Publisher acquires exclusive ownership and restores the committed database
// to a fresh path. The session binds all operations to that owner/generation.
//
// A Publisher may also implement [LeaseWatcher], [AlarmPublisher] and
// [ImageCacher]. The [Manager] looks for them once, in [NewManager]. A wrapper
// that embeds Publisher hides them unless it forwards their methods.
type Publisher interface {
	Acquire(ctx context.Context, key Key, path string, maxSchema uint32) (Session, Head, error)
}

// Session is one acquired ownership epoch. Publish must atomically advance
// the expected head after staging an immutable LTX. Validate fences strong
// reads. Errors, including ambiguous results, invalidate the session. Return
// ErrOverloaded only for a definite rejection before commit. Methods must
// honor cancellation.
//
// A Session may also implement [OwnedSession], [LocalValidator],
// [FinalPublisher] and [WritePreparer]. The runtime looks for them once per
// activation. A wrapper that embeds Session hides them unless it forwards
// their methods.
type Session interface {
	Publish(ctx context.Context, base, next Head, data []byte) error
	Validate(ctx context.Context, expected Head) error
	Close(ctx context.Context) error
}

// LeaseWatcher is an optional [Publisher] capability for ownership that can be
// lost. The manager rejects work once Live returns false. Closing Done also ends
// open streams and stops a godo.App, so close it when ownership is lost. Without
// it, ownership never expires.
type LeaseWatcher interface {
	Live() bool
	Done() <-chan struct{}
}

// AlarmPublisher is an optional [Publisher] capability for durable alarms.
// Without it, activating an actor to deliver an alarm hint fails with
// ErrUnavailable, and new hints are spread over 16 shards.
type AlarmPublisher interface {
	// AcquireAlarm is Acquire for delivering the alarm identified by hint.
	AcquireAlarm(ctx context.Context, key Key, path string, maxSchema uint32, hint string) (Session, Head, error)
	// AlarmShards is the number of alarm hint shards, in [1, 16].
	AlarmShards() int
}

// ImageCacher is an optional [Publisher] capability: CachesImage reports that
// it keeps a second image of each database on local disk, so the manager
// reserves twice the space. Without it, one copy is reserved.
type ImageCacher interface{ CachesImage() bool }

// OwnedSession is an optional [Session] capability that names the ownership
// epoch and the actor generation. Without it, the actor reports no local epoch
// and, having no generation, cannot schedule alarms.
type OwnedSession interface {
	Epoch() uint64
	AlarmGeneration() [16]byte
}

// LocalValidator is an optional [Session] capability: Validate without a remote
// check. Without it, lease-bounded reads use Validate.
type LocalValidator interface{ ValidateLocal(expected Head) error }

// FinalPublisher is an optional [Session] capability that publishes the last
// batch and releases ownership in one step. The runtime still calls Close
// afterwards. Without it, the runtime calls Publish, and Close releases ownership.
type FinalPublisher interface {
	PublishAndRelease(ctx context.Context, base, next Head, data []byte) error
}

// WritePreparer is an optional [Session] capability for maintenance that must
// happen between writes. While WriteBarrier returns true, the runtime stops
// grouping new work behind the publication in flight. PrepareWrite runs before
// a mutation when nothing is waiting to be published. Without it, neither
// happens.
type WritePreparer interface {
	WriteBarrier() bool
	PrepareWrite(ctx context.Context) error
}

// publisherCaps holds a Publisher's optional capabilities; nil when absent.
type publisherCaps struct {
	lease  LeaseWatcher
	alarms AlarmPublisher
	images ImageCacher
}

func publisherCapsOf(p Publisher) (c publisherCaps) {
	c.lease, _ = p.(LeaseWatcher)
	c.alarms, _ = p.(AlarmPublisher)
	c.images, _ = p.(ImageCacher)
	return c
}

// sessionCaps holds one activation's optional Session capabilities; nil when
// absent.
type sessionCaps struct {
	owned  OwnedSession
	local  LocalValidator
	final  FinalPublisher
	writes WritePreparer
}

func sessionCapsOf(s Session) (c sessionCaps) {
	c.owned, _ = s.(OwnedSession)
	c.local, _ = s.(LocalValidator)
	c.final, _ = s.(FinalPublisher)
	c.writes, _ = s.(WritePreparer)
	return c
}
