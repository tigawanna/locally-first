package eventsourced

// emitHook invokes an optional lifecycle hook. A panic in a hook is logged and
// swallowed, so observation code can never break a write or a sync.
func (e *Engine) emitHook(name string, hook func()) {
	if hook == nil {
		return
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			e.log.Warn("lifecycle hook panicked", "hook", name, "panic", recovered)
		}
	}()
	hook()
}
