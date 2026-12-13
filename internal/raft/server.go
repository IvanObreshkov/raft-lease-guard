package raft

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/IvanObreshkov/raft-lease-guard/internal/raft/core"
)

type ServerConfig struct {
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatTimeout   time.Duration
}

// Server runs a Raft node over a Transport.
type Server struct {
	raft               core.Raft
	electionTimeoutMin time.Duration
	electionTimeoutMax time.Duration
	heartbeatTimeout   time.Duration
	transport          Transport
}

func NewServer(r core.Raft, transport Transport, cfg ServerConfig) (*Server, error) {
	if cfg.ElectionTimeoutMin <= 0 {
		return nil, fmt.Errorf("ElectionTimeoutMin must be greater than 0, got %s", cfg.ElectionTimeoutMin)
	}
	if cfg.ElectionTimeoutMax < cfg.ElectionTimeoutMin {
		return nil, fmt.Errorf("ElectionTimeoutMax (%s) must be >= ElectionTimeoutMin (%s)", cfg.ElectionTimeoutMax, cfg.ElectionTimeoutMin)
	}
	if cfg.HeartbeatTimeout <= 0 {
		return nil, fmt.Errorf("HeartbeatTimeout must be greater than 0, got %s", cfg.HeartbeatTimeout)
	}

	return &Server{
		raft:               r,
		electionTimeoutMin: cfg.ElectionTimeoutMin,
		electionTimeoutMax: cfg.ElectionTimeoutMax,
		heartbeatTimeout:   cfg.HeartbeatTimeout,
		transport:          transport,
	}, nil
}

// randomBetween returns a random duration in [min, max] (inclusive).
func randomBetween(min, max time.Duration) time.Duration {
	return min + rand.N(max-min+1)
}

func (s *Server) mainLoop(ctx context.Context) {
	electionTimer := time.NewTimer(randomBetween(s.electionTimeoutMin, s.electionTimeoutMax))
	defer electionTimer.Stop()

	for {
		var event core.Event
		select {
		case <-electionTimer.C:
			event = core.ElectionTimeout{}
		case message := <-s.transport.Inbound():
			event = core.MessageReceived{Message: message}
		case <-ctx.Done():
			return
		}

		ioOps := s.raft.Transition(event)
		for _, op := range ioOps {
			switch op := op.(type) {
			case core.PersistState:
				// TODO: persist op.State to durable storage before sending any RPCs.
			case core.SendRPC:
				_ = s.transport.Dispatch(ctx, op.Message)
			case core.ResetElectionTimer:
				electionTimer.Reset(randomBetween(s.electionTimeoutMin, s.electionTimeoutMax))
			case core.StopElectionTimer:
				electionTimer.Stop()
			case core.ResetHeartbeatTimer:
				// TODO: wire heartbeat timer once Leader is implemented.
			case core.StopHeartbeatTimer:
				// TODO: wire heartbeat timer once Leader is implemented.
			}
		}
	}
}
