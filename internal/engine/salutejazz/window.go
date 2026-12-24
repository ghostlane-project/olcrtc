package salutejazz

// awaitRelayWindow holds the caller while the relay window toward key is
// full (lkdata).
//
// ai-generated: awaitRelayWindow as a wrapper.
func (s *Session) awaitRelayWindow(gen *generation, key string, epoch uint64) error {
	return s.AwaitRelayWindow(gen.plane, key, epoch) //nolint:wrapcheck // the session's own errors
}
