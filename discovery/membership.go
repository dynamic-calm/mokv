// Package discovery handles cluster membership with Serf.
package discovery

import (
	"errors"
	"fmt"
	stdlog "log"
	"net"
	"sync"
	"time"

	"github.com/dynamic-calm/mokv/logger"
	"github.com/hashicorp/memberlist"
	"github.com/hashicorp/serf/serf"
	"github.com/rs/zerolog/log"
)

const (
	rpcAddrTag        = "rpc_addr"
	retryJoinInterval = time.Second
)

// Handler is notified when members join or leave the cluster.
type Handler interface {
	Join(name, addr string) error
	Leave(name string) error
}

// Config configures a Membership.
type Config struct {
	// NodeName uniquely identifies the node in the cluster.
	NodeName string
	// BindAddr is the address Serf listens on.
	BindAddr string
	// RPCAddr is the address the node serves RPCs and Raft on. It is passed
	// to the Handler of other members when this node joins.
	RPCAddr string
	// StartJoinAddrs are the Serf addresses of members to join. They may
	// include this member's own address and members that are not up yet.
	StartJoinAddrs []string
}

// Membership tracks the members of the cluster and notifies a Handler when
// they join or leave.
type Membership struct {
	serf    *serf.Serf
	handler Handler
	events  chan serf.Event
	done    chan struct{}
	stop    chan struct{}
	joining sync.WaitGroup
	leave   sync.Once
	err     error
}

// New starts Serf and joins the cluster through cfg.StartJoinAddrs, if any.
// Joining happens in the background and is retried until it succeeds or
// Leave is called, so that members can start in any order. Other members
// joining and leaving are reported to h until Leave is called.
func New(h Handler, cfg Config) (*Membership, error) {
	addr, err := net.ResolveTCPAddr("tcp", cfg.BindAddr)
	if err != nil {
		return nil, err
	}
	stdLogger := stdlog.New(logger.NewZerologWriter(log.With().Str("component", "serf").Logger()), "", 0)

	mlConfig := memberlist.DefaultLocalConfig()
	mlConfig.Logger = stdLogger
	mlConfig.BindAddr = addr.IP.String()
	mlConfig.BindPort = addr.Port
	mlConfig.AdvertisePort = addr.Port

	m := &Membership{
		handler: h,
		events:  make(chan serf.Event),
		done:    make(chan struct{}),
		stop:    make(chan struct{}),
	}
	config := serf.DefaultConfig()
	config.Init()
	config.Logger = stdLogger
	config.MemberlistConfig = mlConfig
	config.EventCh = m.events
	config.Tags = map[string]string{rpcAddrTag: cfg.RPCAddr}
	config.NodeName = cfg.NodeName

	m.serf, err = serf.Create(config)
	if err != nil {
		return nil, err
	}
	go m.handleEvents()

	if len(cfg.StartJoinAddrs) > 0 {
		m.joining.Go(func() { m.retryJoin(cfg.StartJoinAddrs) })
	}
	return m, nil
}

// Reconcile reports every other live member to the Handler as joined and
// every other member that left as left. It lets the Handler catch up on
// events it failed to handle, such as joins it received before it could act
// on them.
func (m *Membership) Reconcile() error {
	var errs []error
	for _, member := range m.serf.Members() {
		if member.Name == m.serf.LocalMember().Name {
			continue
		}
		switch member.Status {
		case serf.StatusAlive:
			errs = append(errs, m.notifyJoin(member))
		case serf.StatusLeft:
			errs = append(errs, m.notifyLeave(member))
		}
	}
	return errors.Join(errs...)
}

// Members returns the current members of the cluster.
func (m *Membership) Members() []serf.Member {
	return m.serf.Members()
}

// Leave gracefully leaves the cluster and shuts down Serf. Calls after the
// first return the first result.
func (m *Membership) Leave() error {
	m.leave.Do(func() {
		defer close(m.done)
		// A join still in flight would broadcast after the leave and make
		// other members see this one as alive again.
		close(m.stop)
		m.joining.Wait()
		if m.err = m.serf.Leave(); m.err != nil {
			return
		}
		m.err = m.serf.Shutdown()
	})
	return m.err
}

// retryJoin joins addrs until this member knows of another one. Serf reports
// success for an address that resolves to this member alone, such as a
// Kubernetes Service with no other pod yet, so success alone is not enough.
func (m *Membership) retryJoin(addrs []string) {
	ticker := time.NewTicker(retryJoinInterval)
	defer ticker.Stop()
	for {
		if _, err := m.serf.Join(addrs, true); err != nil {
			log.Warn().Err(err).Strs("addrs", addrs).Msg("failed to join cluster, will retry")
		} else if m.serf.NumNodes() > 1 {
			log.Info().Int("members", m.serf.NumNodes()).Msg("joined cluster")
			return
		}

		select {
		case <-m.stop:
			return
		case <-ticker.C:
		}
	}
}

func (m *Membership) handleEvents() {
	for {
		var e serf.Event
		select {
		case <-m.done:
			return
		case e = <-m.events:
		}

		var handle func(serf.Member)
		switch e.EventType() {
		case serf.EventMemberJoin:
			handle = m.handleJoin
		case serf.EventMemberLeave:
			handle = m.handleLeave
		default:
			continue
		}
		for _, member := range e.(serf.MemberEvent).Members {
			if member.Name != m.serf.LocalMember().Name {
				handle(member)
			}
		}
	}
}

func (m *Membership) handleJoin(member serf.Member) {
	log.Info().Str("member", member.Name).Str("addr", member.Addr.String()).Msg("member joined")
	if err := m.notifyJoin(member); err != nil {
		log.Error().Err(err).Msg("failed to handle join")
	}
}

func (m *Membership) handleLeave(member serf.Member) {
	log.Info().Str("member", member.Name).Str("addr", member.Addr.String()).Msg("member left")
	if err := m.notifyLeave(member); err != nil {
		log.Error().Err(err).Msg("failed to handle leave")
	}
}

func (m *Membership) notifyJoin(member serf.Member) error {
	if err := m.handler.Join(member.Name, member.Tags[rpcAddrTag]); err != nil {
		return fmt.Errorf("joining member %q: %w", member.Name, err)
	}
	return nil
}

func (m *Membership) notifyLeave(member serf.Member) error {
	if err := m.handler.Leave(member.Name); err != nil {
		return fmt.Errorf("removing member %q: %w", member.Name, err)
	}
	return nil
}
