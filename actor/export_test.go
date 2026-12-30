package actor

// WithDefaults exposes the effective options to external tests.
func (o Options) WithDefaults() Options {
	o.defaults()
	return o
}
