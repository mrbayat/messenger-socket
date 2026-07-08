package ratelimit

// Registry maps an event name to its Rule. It is a domain abstraction so
// the composition root can supply rules from config (or a hot-reloadable
// source) without the limiter depending on the config package.
//
// RuleFor returns (rule, true) when the event has an ACTIVE rule, and
// (_, false) for unlisted events — the caller treats "not found" as
// pass-through (no limit). This keeps unknown/new events flowing rather
// than silently throttling them.
type Registry interface {
	RuleFor(event string) (Rule, bool)
}

// MapRegistry is the default immutable Registry backed by a plain map.
// Built once at composition time from config and read concurrently by
// every socket goroutine — the map is never mutated after construction,
// so reads need no lock. A hot-reloadable variant would swap the whole
// map behind an atomic.Pointer; not needed until config hot-reload lands.
type MapRegistry struct {
	rules       map[string]Rule
	defaultRule Rule // applied to unlisted events when defaultActive is true
	defaultOn   bool
}

// NewMapRegistry builds a registry. Only rules that are Valid() are
// retained (an invalid/zero rule for an event means pass-through). If
// defaultRule.Valid(), it is applied to every event NOT explicitly
// listed; otherwise unlisted events pass through unlimited.
func NewMapRegistry(rules map[string]Rule, defaultRule Rule) *MapRegistry {
	kept := make(map[string]Rule, len(rules))
	for ev, r := range rules {
		if r.Valid() {
			kept[ev] = r
		}
	}
	return &MapRegistry{
		rules:       kept,
		defaultRule: defaultRule,
		defaultOn:   defaultRule.Valid(),
	}
}

// RuleFor implements Registry.
func (m *MapRegistry) RuleFor(event string) (Rule, bool) {
	if r, ok := m.rules[event]; ok {
		return r, true
	}
	if m.defaultOn {
		return m.defaultRule, true
	}
	return Rule{}, false
}
