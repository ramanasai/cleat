package core

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const wakeChannel = "cleat_wake"

func (c *Client) addKick(ch chan struct{}) {
	c.mu.Lock()
	c.kicks = append(c.kicks, ch)
	c.mu.Unlock()
}

func (c *Client) kickCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.kicks)
}

func (c *Client) removeKick(ch chan struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, existing := range c.kicks {
		if existing == ch {
			c.kicks = append(c.kicks[:i], c.kicks[i+1:]...)
			return
		}
	}
}

// poke asks every producer to fetch without waiting for the poll.
// A full buffer means a fetch is already pending.
func (c *Client) poke() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ch := range c.kicks {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// notifyWake delivers the poke to other clients when tx commits.
func (c *Client) notifyWake(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, '')`, wakeChannel)
	return err
}

// listen holds one pool connection and turns committed notifications into
// pokes. When the connection fails it reconnects with backoff until the epoch
// ends. Scheduled work still depends on the poll.
func (c *Client) listen(ep *epoch) {
	defer ep.producerWG.Done()
	wait := listenRetryMin
	for ep.runCtx.Err() == nil {
		if c.listenOnce(ep) {
			wait = listenRetryMin
		}
		select {
		case <-ep.runCtx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(wait*2, listenRetryMax)
	}
}

const (
	listenRetryMin = 50 * time.Millisecond
	listenRetryMax = 5 * time.Second
)

// listenOnce subscribes on one pool connection and waits for notices until
// that connection fails or the epoch ends. It reports whether the subscription
// started. On the way out it unsubscribes before giving the connection back,
// and closes it instead when that fails, so the pool never hands out a
// connection that is still subscribed.
func (c *Client) listenOnce(ep *epoch) bool {
	pooled, err := c.pool.Acquire(ep.runCtx)
	if err != nil {
		return false
	}
	defer releaseListener(pooled)
	if _, err := pooled.Exec(ep.runCtx, "LISTEN "+wakeChannel); err != nil {
		return false
	}
	c.listening.Store(true)
	defer c.listening.Store(false)
	// A notice sent while no connection was subscribed is lost, so fetch once now.
	c.poke()
	for {
		if _, err := pooled.Conn().WaitForNotification(ep.runCtx); err != nil {
			return true
		}
		c.poke()
	}
}

func releaseListener(pooled *pgxpool.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if pooled.Conn().IsClosed() {
		pooled.Release()
		return
	}
	if _, err := pooled.Exec(ctx, "UNLISTEN *"); err != nil {
		conn := pooled.Hijack()
		_ = conn.Close(ctx)
		return
	}
	pooled.Release()
}
