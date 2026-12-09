package telemetry

import (
	"encoding/json"
	"errors"
	"net"
	"time"
)

// isTimeout reports whether err is a socket read-deadline expiry.
func isTimeout(err error) bool {
	var nerr net.Error
	return errors.As(err, &nerr) && nerr.Timeout()
}

// sessionTopic is the reserved wire topic for keepalive probes; the server
// refreshes the sender session but never publishes it to the event bus.
const sessionTopic = "_session"

// heartbeat is the server's reverse heartbeat payload: {"type":"hb","srv_ts":…}.
type heartbeat struct {
	Type  string `json:"type"`
	SrvTS uint64 `json:"srv_ts"`
}

func (c *Client) sendSessionProbe() {
	data, _, encErr := encode(Packet{
		Topic:   sessionTopic,
		ID:      c.cfg.HostID,
		Class:   c.cfg.HostClass,
		TS:      nowMicros(),
		Payload: nil,
	}, c.cfg.UseMsgpack)
	if encErr == nil {
		_, _ = c.conn.Write(data) // best-effort: never exits watch
	}
}

// watch reads datagrams on the client's connected socket (recv is already
// filtered to the server address by DialUDP), tracks live reachability (alive),
// and flips the degraded flag when heartbeats stop arriving. Exits when stop
// closes or the socket errors — watching is best-effort.
func (c *Client) watch() {
	defer close(c.watcherDone)
	timeout := c.cfg.HeartbeatTimeout
	// The read deadline must stay well below the liveness window or a single
	// blocked read would itself exceed timeout and flap degraded right
	// after a fresh heartbeat.
	readTimeout := min(max(timeout/4, 20*time.Millisecond), 200*time.Millisecond)
	var lastHB time.Time
	seenHB := false
	// Send an initial "_session" keepalive probe immediately so an already-
	// running server can answer with heartbeats before the first window.
	c.sendSessionProbe()
	lastProbe := time.Now()
	probed := true
	buf := make([]byte, 2048)
	for {
		select {
		case <-c.stop:
			return
		default:
		}
		_ = c.conn.SetReadDeadline(time.Now().Add(readTimeout))
		n, err := c.conn.Read(buf)
		if err == nil {
			var hb heartbeat
			if json.Unmarshal(buf[:n], &hb) == nil && hb.Type == "hb" {
				lastHB = time.Now()
				seenHB = true
			}
		} else if !isTimeout(err) {
			return // real socket error → give up watching
		}
		// Degrade only after at least one heartbeat has been seen; alive
		// remains false until the first valid heartbeat arrives.
		stale := seenHB && time.Since(lastHB) > timeout
		isAlive := seenHB && !stale
		c.alive.Store(isAlive)
		c.degraded.Store(stale)
		// While unreachable (!isAlive), send one "_session" keepalive probe
		// per timeout window so startup discovery and self-healing recovery
		// happen automatically.
		if !isAlive {
			if !probed || time.Since(lastProbe) >= timeout {
				c.sendSessionProbe()
				lastProbe = time.Now()
				probed = true
			}
		} else {
			probed = false
		}
	}
}
