package core

import (
	"context"

	"github.com/jackc/pgx/v5"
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

// listen holds one pool connection and turns committed notifications into pokes.
// Scheduled work still depends on the poll.
func (c *Client) listen(ep *epoch) {
	defer ep.producerWG.Done()
	conn, err := c.pool.Acquire(ep.runCtx)
	if err != nil {
		return
	}
	defer conn.Release()
	if _, err := conn.Exec(ep.runCtx, "LISTEN "+wakeChannel); err != nil {
		return
	}
	c.listening.Store(true)
	defer c.listening.Store(false)
	for {
		if _, err := conn.Conn().WaitForNotification(ep.runCtx); err != nil {
			return
		}
		c.poke()
	}
}
