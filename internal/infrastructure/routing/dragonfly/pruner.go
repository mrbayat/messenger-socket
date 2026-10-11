package dragonfly

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	appport "socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// pruneTarget is a user-index member whose session record was missing at
// lookup time.
type pruneTarget struct {
	user   routing.UserID
	socket routing.SocketID
}

type pruneConfig struct {
	queueSize int           // pending targets; beyond this, new ones are dropped
	batchMax  int           // targets per pipelined EvalBatch
	timeout   time.Duration // per-batch deadline
}

var defaultPruneConfig = pruneConfig{queueSize: 4096, batchMax: 256, timeout: 2 * time.Second}

// pruner removes dead user-index members off the lookup path. Dropping or
// failing a prune is harmless: the member stays in the SET, lookups keep
// skipping it, and the next lookup that sees it enqueues it again. Running
// late is safe because prune_member.lua re-checks the session record and
// keeps a member whose socket re-registered in the meantime.
type pruner struct {
	cache appport.Cache
	log   port.Logger
	cfg   pruneConfig

	mu      sync.Mutex
	closed  bool
	pending map[pruneTarget]struct{} // queued or in flight
	queue   chan pruneTarget

	dropped   atomic.Int64
	closeOnce sync.Once
	done      chan struct{}
}

func newPruner(cache appport.Cache, log port.Logger, cfg pruneConfig) *pruner {
	p := &pruner{
		cache:   cache,
		log:     log,
		cfg:     cfg,
		pending: make(map[pruneTarget]struct{}),
		queue:   make(chan pruneTarget, cfg.queueSize),
		done:    make(chan struct{}),
	}
	go p.run()
	return p
}

// enqueue never blocks.
func (p *pruner) enqueue(targets []pruneTarget) {
	if len(targets) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	for _, t := range targets {
		if _, ok := p.pending[t]; ok {
			continue
		}
		select {
		case p.queue <- t:
			p.pending[t] = struct{}{}
		default:
			p.dropped.Add(1)
		}
	}
}

func (p *pruner) run() {
	defer close(p.done)
	batch := make([]pruneTarget, 0, p.cfg.batchMax)
	for t := range p.queue {
		batch = append(batch[:0], t)
	fill:
		for len(batch) < p.cfg.batchMax {
			select {
			case t, ok := <-p.queue:
				if !ok {
					break fill
				}
				batch = append(batch, t)
			default:
				break fill
			}
		}
		p.flush(batch)
	}
}

func (p *pruner) flush(batch []pruneTarget) {
	calls := make([]appport.EvalCall, len(batch))
	for i, t := range batch {
		calls[i] = appport.EvalCall{
			Keys: []string{sessKey(t.socket), userKey(t.user)},
			Args: []any{string(t.socket)},
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.cfg.timeout)
	res, err := p.cache.EvalBatch(ctx, pruneMemberScript, calls)
	cancel()
	if err == nil {
		err = firstEvalErr(res)
	}

	p.mu.Lock()
	for _, t := range batch {
		delete(p.pending, t)
	}
	p.mu.Unlock()

	if err != nil {
		p.log.Warn("dragonfly: prune batch failed", "members", len(batch), "err", err)
	}
	if n := p.dropped.Swap(0); n > 0 {
		p.log.Warn("dragonfly: prune queue full, members dropped", "dropped", n)
	}
}

// Close stops accepting targets, flushes what is already queued, and waits
// for the worker. Safe to call more than once.
func (p *pruner) Close() {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		close(p.queue)
		p.mu.Unlock()
	})
	<-p.done
}
