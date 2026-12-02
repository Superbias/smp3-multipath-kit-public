package outbound

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/tunnel"
)

type SMP3LegOption struct {
	Proxy string `proxy:"proxy"`
}

type SMP3UDPOption struct {
	Enabled                    bool   `proxy:"enabled,omitempty"`
	Mode                       string `proxy:"mode,omitempty"`
	MaxDatagramSize            int    `proxy:"max-datagram-size,omitempty"`
	IdleTimeout                string `proxy:"idle-timeout,omitempty"`
	AdaptiveDuplicateThreshold int    `proxy:"adaptive-duplicate-threshold,omitempty"`
}

// SMP3Option is the Mihomo stream/datagram schema. UDP is advertised only when
// the existing udp.enabled option is set.
type SMP3Option struct {
	BasicOption
	Name                           string          `proxy:"name"`
	Server                         string          `proxy:"server"`
	Port                           int             `proxy:"port"`
	Password                       string          `proxy:"password,omitempty"`
	Legs                           []SMP3LegOption `proxy:"legs"`
	MaxActiveLegs                  int             `proxy:"max-active-legs,omitempty"`
	Leg1Fallback                   string          `proxy:"leg1-fallback,omitempty"`
	SchedulerMode                  string          `proxy:"scheduler-mode,omitempty"`
	CapacityMode                   string          `proxy:"capacity-mode,omitempty"`
	ActivationMode                 string          `proxy:"activation-mode,omitempty"`
	HOLMode                        string          `proxy:"hol-mode,omitempty"`
	PathAwareMode                  string          `proxy:"path-aware-mode,omitempty"`
	BoundedRescueMode              string          `proxy:"bounded-rescue-mode,omitempty"`
	BoundedRescueBudgetBasisPoints uint16          `proxy:"bounded-rescue-budget-basis-points,omitempty"`
	BoundedRescueBurstBytes        uint64          `proxy:"bounded-rescue-burst-bytes,omitempty"`
	StartupPolicy                  string          `proxy:"startup-policy,omitempty"`
	StartupPreferredLeg            uint8           `proxy:"startup-preferred-leg,omitempty"`
	StartupGrace                   string          `proxy:"startup-grace,omitempty"`

	ActivationThresholdMbps     uint64   `proxy:"activation-threshold-mbps,omitempty"`
	ActivationWindow            string   `proxy:"activation-window,omitempty"`
	ChunkSize                   int      `proxy:"chunk-size,omitempty"`
	QueueFrames                 int      `proxy:"queue-frames,omitempty"`
	BandwidthMbps               []uint32 `proxy:"bandwidth-mbps,omitempty"`
	MaxReorderFrames            int      `proxy:"max-reorder-frames,omitempty"`
	MaxInflightFrames           int      `proxy:"max-inflight-frames,omitempty"`
	AckInterval                 string   `proxy:"ack-interval,omitempty"`
	RetransmitTimeout           string   `proxy:"retransmit-timeout,omitempty"`
	RecoveryTimeout             string   `proxy:"recovery-timeout,omitempty"`
	RedialInterval              string   `proxy:"redial-interval,omitempty"`
	ExperimentalArrivalFeedback bool     `proxy:"experimental-arrival-feedback,omitempty"`
	ExperimentalPathAware       bool     `proxy:"experimental-path-aware,omitempty"`
	// AllowPathRTTV4Fallback is the master opt-in for V4 fallback.
	AllowPathRTTV4Fallback bool `proxy:"allow-path-rtt-v4-fallback,omitempty"`
	// Transport errors are ambiguous: they do not authenticate a peer's V6 refusal.
	// Both fallback options must be enabled before retrying V4 after such an error.
	AllowPathRTTV4FallbackOnTransportError bool `proxy:"allow-path-rtt-v4-fallback-on-transport-error,omitempty"`

	UDP SMP3UDPOption `proxy:"udp,omitempty"`
}

// SMP3 is a stream/datagram adapter. Child proxies dial only reliable carrier
// streams to the aggregate endpoint; logical engines live in canonical Core.
type SMP3 struct {
	*Base
	option         SMP3Option
	streamConfig   smp3core.StreamConfig
	redialInterval time.Duration
	lookup         func(string) (C.Proxy, bool)
	sessions       sync.Map
	udpSessions    sync.Map
	capacity       *smp3core.CarrierCapacityRegistry
}

type smp3Session struct {
	owner       *SMP3
	engine      *smp3core.StreamEngine
	ctx         context.Context
	cancel      context.CancelFunc
	sessionID   smp3core.SessionID
	destination string

	mu         sync.Mutex
	joining    []bool
	v6Accepted []*atomic.Bool
}

func NewSMP3(option SMP3Option) (*SMP3, error) {
	if option.Name == "" {
		return nil, fmt.Errorf("smp3: missing name")
	}
	if option.Server == "" || option.Port <= 0 || option.Port > 65535 {
		return nil, fmt.Errorf("smp3: invalid server or port")
	}
	if option.Password == "" {
		return nil, fmt.Errorf("smp3: missing password")
	}
	if len(option.Legs) < 1 || len(option.Legs) > smp3core.MaxStreamLegIDCount {
		return nil, fmt.Errorf("smp3: legs must contain between 1 and %d entries", smp3core.MaxStreamLegIDCount)
	}
	if option.UDP.Enabled && len(option.Legs) > 2 {
		return nil, fmt.Errorf("smp3: UDP currently supports at most two configured legs")
	}
	seenLegs := make(map[string]struct{}, len(option.Legs))
	for _, leg := range option.Legs {
		if strings.TrimSpace(leg.Proxy) == "" {
			return nil, fmt.Errorf("smp3: leg proxy names are required")
		}
		if _, exists := seenLegs[leg.Proxy]; exists {
			return nil, fmt.Errorf("smp3: leg proxy names must be unique")
		}
		seenLegs[leg.Proxy] = struct{}{}
		if leg.Proxy == option.Name {
			return nil, fmt.Errorf("smp3: recursive child reference %q is unsupported", leg.Proxy)
		}
	}
	_, fallbackIsConfiguredLeg := seenLegs[option.Leg1Fallback]
	if option.Leg1Fallback == option.Name || (option.Leg1Fallback != "" && fallbackIsConfiguredLeg) {
		return nil, fmt.Errorf("smp3: leg1 fallback must be a separate child proxy")
	}
	maxActive := option.MaxActiveLegs
	if maxActive == 0 {
		maxActive = smp3core.DefaultMaxActiveStreamLegs
	}
	if maxActive < 1 || maxActive > smp3core.MaxStreamLegIDCount || len(option.Legs) > maxActive {
		return nil, fmt.Errorf("smp3: configured legs must not exceed max-active-legs (1..%d)", smp3core.MaxStreamLegIDCount)
	}
	if int(option.StartupPreferredLeg) >= len(option.Legs) {
		return nil, fmt.Errorf("smp3: startup-preferred-leg must reference a configured leg")
	}

	streamConfig, err := makeStreamConfig(option)
	if err != nil {
		return nil, err
	}
	redialInterval, err := parseSMP3Duration(option.RedialInterval, time.Second)
	if err != nil {
		return nil, fmt.Errorf("smp3: redial-interval: %w", err)
	}
	if redialInterval < 100*time.Millisecond || redialInterval > 30*time.Second {
		return nil, fmt.Errorf("smp3: redial-interval must be between 100ms and 30s")
	}

	return &SMP3{
		Base: NewBase(BaseOption{
			Name:         option.Name,
			Addr:         net.JoinHostPort(option.Server, strconv.Itoa(option.Port)),
			Type:         C.Relay,
			ProviderName: option.ProviderName,
			UDP:          option.UDP.Enabled,
			TFO:          option.TFO,
			MPTCP:        option.MPTCP,
			Interface:    option.Interface,
			RoutingMark:  option.RoutingMark,
			Prefer:       option.IPVersion,
		}),
		option:         option,
		streamConfig:   streamConfig,
		redialInterval: redialInterval,
		capacity:       smp3core.NewCarrierCapacityRegistry(),
	}, nil
}

func (s *SMP3) capacityProvider() smp3core.StreamCapacityProvider {
	if s.capacity == nil || s.streamConfig.CapacityMode != smp3core.StreamCapacityDynamic || s.streamConfig.SchedulerMode != smp3core.StreamSchedulerAggregation {
		return nil
	}
	keys := make([]string, len(s.option.Legs))
	for id, leg := range s.option.Legs {
		keys[id] = "mihomo|outbound|" + s.option.Name + "|" + leg.Proxy
	}
	// This slot may dial a different physical child after fallback. Without a
	// per-attempt identity remap, keep its estimate private to this session.
	if s.option.Leg1Fallback != "" {
		keys[1] = ""
	}
	return s.capacity.ProviderForLegs(keys, s.streamConfig.BandwidthMbps, s.streamConfig.ChunkSize, len(keys))
}

func (s *SMP3) DialContext(ctx context.Context, metadata *C.Metadata) (C.Conn, error) {
	if metadata == nil || !metadata.Valid() || metadata.DstPort == 0 {
		return nil, fmt.Errorf("smp3: invalid application destination")
	}
	destination := metadata.RemoteAddress()
	var sessionID smp3core.SessionID
	if _, err := rand.Read(sessionID[:]); err != nil {
		return nil, fmt.Errorf("smp3: generate session id: %w", err)
	}

	sessionCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	session := &smp3Session{
		owner:       s,
		ctx:         sessionCtx,
		cancel:      cancel,
		sessionID:   sessionID,
		destination: destination,
		joining:     make([]bool, len(s.option.Legs)), v6Accepted: make([]*atomic.Bool, len(s.option.Legs)),
	}
	for i := range session.v6Accepted {
		session.v6Accepted[i] = new(atomic.Bool)
	}
	s.sessions.Store(session, struct{}{})
	defer func() {
		if session.engine == nil {
			s.sessions.Delete(session)
			cancel()
		}
	}()
	if s.streamConfig.StartupPolicy == smp3core.StreamStartupPreferred {
		return session.dialPreferred(ctx)
	}

	leg0, carrierName, pathAuth, err := session.dialCarrier(ctx, 0)
	if err != nil {
		return nil, fmt.Errorf("smp3: leg0 bootstrap: %w", err)
	}

	config := s.streamConfig
	config.CapacityProvider = s.capacityProvider()
	config.OnActivate = func() { session.ensureCompanionLegs() }
	config.OnLegDown = func(id uint8, legErr error) { session.scheduleLeg(id, legErr) }
	engine, appConn := smp3core.NewStreamEngine(config)
	session.engine = engine
	go func() {
		<-engine.Done()
		cancel()
		s.sessions.Delete(session)
	}()
	if err := attachMihomoStreamLeg(engine, 0, leg0, pathAuth); err != nil {
		_ = leg0.Close()
		_ = engine.Close()
		return nil, fmt.Errorf("smp3: attach leg0: %w", err)
	}
	log.Infoln("[SMP3] %s session bootstrapped via leg 0 / %s to %s", s.Name(), carrierName, destination)
	if engine.Active() {
		session.ensureCompanionLegs()
	}
	return NewConn(appConn, s), nil
}

type smp3BootstrapResult struct {
	id          uint8
	conn        C.Conn
	carrierName string
	pathAuth    *smp3core.StreamPathAuth
	err         error
}

func (ss *smp3Session) dialPreferred(ctx context.Context) (C.Conn, error) {
	config := ss.owner.streamConfig
	config.CapacityProvider = ss.owner.capacityProvider()
	config.OnActivate = func() { ss.ensureCompanionLegs() }
	config.OnLegDown = func(id uint8, legErr error) { ss.scheduleLeg(id, legErr) }
	engine, appConn := smp3core.NewStreamEngine(config)
	ss.engine = engine
	go func() {
		<-engine.Done()
		ss.cancel()
		ss.owner.sessions.Delete(ss)
	}()

	legCount := len(ss.owner.option.Legs)
	ss.mu.Lock()
	for id := range ss.joining {
		ss.joining[id] = true
	}
	ss.mu.Unlock()
	results := make(chan smp3BootstrapResult, legCount)
	for id := 0; id < legCount; id++ {
		go func(id uint8) {
			conn, carrierName, pathAuth, err := ss.dialCarrier(ss.ctx, id)
			results <- smp3BootstrapResult{id: id, conn: conn, carrierName: carrierName, pathAuth: pathAuth, err: err}
		}(uint8(id))
	}

	var first *smp3BootstrapResult
	var causes []error
	completed := 0
	for first == nil && completed < legCount {
		select {
		case <-ctx.Done():
			ss.cancel()
			_ = engine.Close()
			for completed < legCount {
				result := <-results
				completed++
				if result.conn != nil {
					_ = result.conn.Close()
				}
			}
			ss.engine = nil
			return nil, ctx.Err()
		case result := <-results:
			completed++
			ss.finishJoining(result.id)
			if result.err != nil {
				causes = append(causes, fmt.Errorf("leg%d bootstrap: %w", result.id, result.err))
				if result.id == uint8(config.StartupPreferredLeg) {
					engine.MarkStartupLegTerminalUnavailable(smp3core.LegID(result.id))
				}
				continue
			}
			if err := attachMihomoStreamLeg(engine, smp3core.LegID(result.id), result.conn, result.pathAuth); err != nil {
				_ = result.conn.Close()
				causes = append(causes, fmt.Errorf("attach leg%d: %w", result.id, err))
				continue
			}
			first = &result
		}
	}
	if first == nil {
		ss.cancel()
		_ = engine.Close()
		ss.engine = nil
		return nil, errors.Join(causes...)
	}

	go ss.finishPreferredCompanions(results, legCount-completed, engine)
	log.Infoln("[SMP3] %s preferred session bootstrapped via leg %d / %s to %s", ss.owner.Name(), first.id, first.carrierName, ss.destination)
	return NewConn(appConn, ss.owner), nil
}

func (ss *smp3Session) finishPreferredCompanions(results <-chan smp3BootstrapResult, remaining int, engine *smp3core.StreamEngine) {
	for i := 0; i < remaining; i++ {
		result := <-results
		ss.finishJoining(result.id)
		if result.err != nil {
			if result.id == uint8(ss.owner.streamConfig.StartupPreferredLeg) {
				engine.MarkStartupLegTerminalUnavailable(smp3core.LegID(result.id))
			}
			continue
		}
		if ss.engine == nil || engine.Finalizing() || engine.HasLeg(smp3core.LegID(result.id)) {
			_ = result.conn.Close()
			continue
		}
		if err := attachMihomoStreamLeg(engine, smp3core.LegID(result.id), result.conn, result.pathAuth); err != nil {
			_ = result.conn.Close()
		}
	}
}

func (ss *smp3Session) finishJoining(id uint8) {
	ss.mu.Lock()
	if int(id) < len(ss.joining) {
		ss.joining[id] = false
	}
	ss.mu.Unlock()
}

func (ss *smp3Session) ensureLegState() {
	count := len(ss.owner.option.Legs)
	ss.mu.Lock()
	if len(ss.joining) < count {
		ss.joining = append(ss.joining, make([]bool, count-len(ss.joining))...)
	}
	if len(ss.v6Accepted) < count {
		old := ss.v6Accepted
		ss.v6Accepted = make([]*atomic.Bool, count)
		copy(ss.v6Accepted, old)
	}
	for i := range ss.v6Accepted {
		if ss.v6Accepted[i] == nil {
			ss.v6Accepted[i] = new(atomic.Bool)
		}
	}
	ss.mu.Unlock()
}

func (ss *smp3Session) markV6Accepted(id uint8) {
	ss.ensureLegState()
	ss.mu.Lock()
	if int(id) < len(ss.v6Accepted) {
		ss.v6Accepted[id].Store(true)
	}
	ss.mu.Unlock()
}

func (ss *smp3Session) v6WasAccepted(id uint8) bool {
	ss.ensureLegState()
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return int(id) < len(ss.v6Accepted) && ss.v6Accepted[id].Load()
}

func (ss *smp3Session) ensureCompanionLegs() {
	for id := 1; id < len(ss.owner.option.Legs); id++ {
		ss.ensureLeg(uint8(id))
	}
}

// ListenPacketContext delegates the production UDP lifecycle to the dual-leg
// DatagramEngine boundary.
func (s *SMP3) ListenPacketContext(ctx context.Context, metadata *C.Metadata) (C.PacketConn, error) {
	return s.listenPacketContext(ctx, metadata)
}

func (s *SMP3) Close() error {
	s.sessions.Range(func(key, _ any) bool {
		session := key.(*smp3Session)
		session.cancel()
		if session.engine != nil {
			_ = session.engine.Close()
		}
		return true
	})
	s.udpSessions.Range(func(key, _ any) bool {
		_ = key.(*smp3UDPDualSession).Close()
		return true
	})
	return s.Base.Close()
}

func (s *SMP3) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"type": "smp3", "name": s.Name(), "addr": s.Addr()})
}

func (s *SMP3) child(name string) (C.Proxy, error) {
	lookup := s.lookup
	if lookup == nil {
		lookup = func(name string) (C.Proxy, bool) { proxy, ok := tunnel.Proxies()[name]; return proxy, ok }
	}
	proxy, ok := lookup(name)
	if !ok || proxy == nil {
		return nil, fmt.Errorf("smp3: child proxy not found: %s", name)
	}
	if proxy.Name() == s.Name() || isSMP3Proxy(proxy) {
		return nil, fmt.Errorf("smp3: recursive child proxy is unsupported: %s", name)
	}
	return proxy, nil
}

func (s *SMP3) endpointMetadata() (*C.Metadata, error) {
	metadata := &C.Metadata{NetWork: C.TCP}
	if err := metadata.SetRemoteAddress(net.JoinHostPort(s.option.Server, strconv.Itoa(s.option.Port))); err != nil {
		return nil, err
	}
	return metadata, nil
}

func (ss *smp3Session) dialCarrier(ctx context.Context, id uint8) (C.Conn, string, *smp3core.StreamPathAuth, error) {
	if int(id) >= len(ss.owner.option.Legs) {
		return nil, "", nil, fmt.Errorf("invalid leg id %d", id)
	}
	names := []string{ss.owner.option.Legs[id].Proxy}
	if id == 1 && ss.owner.option.Leg1Fallback != "" {
		names = append(names, ss.owner.option.Leg1Fallback)
	}
	endpoint, err := ss.owner.endpointMetadata()
	if err != nil {
		return nil, "", nil, err
	}
	var causes []error
	for _, name := range names {
		child, childErr := ss.owner.child(name)
		if childErr != nil {
			causes = append(causes, childErr)
			continue
		}
		conn, dialErr := child.DialContext(ctx, endpoint)
		if dialErr != nil {
			causes = append(causes, fmt.Errorf("%s: %w", name, dialErr))
			continue
		}
		pathAuth, v6Accepted, handshakeErr := ss.negotiateStreamCarrier(conn, id)
		if v6Accepted {
			ss.markV6Accepted(id)
		}
		if handshakeErr != nil && !ss.owner.option.ExperimentalArrivalFeedback && ss.owner.option.ExperimentalPathAware && ss.owner.option.AllowPathRTTV4Fallback && ss.owner.option.AllowPathRTTV4FallbackOnTransportError && !ss.v6WasAccepted(id) && isMihomoStreamV6TransportFailure(handshakeErr) {
			log.Warnln("[SMP3] V6 handshake transport failed for leg %d on %s; retrying V4 on a fresh carrier (peer rejection was not authenticated): %v", id, name, handshakeErr)
			_ = conn.Close()
			conn, dialErr = child.DialContext(ctx, endpoint)
			if dialErr == nil {
				_, handshakeErr = writeSMP3HelloVersion(conn, ss.sessionID, smp3core.LegID(id), ss.destination, ss.owner.option.Password, false)
			} else {
				handshakeErr = dialErr
			}
		}
		if handshakeErr != nil {
			if conn != nil {
				_ = conn.Close()
			}
			causes = append(causes, fmt.Errorf("%s stream HELLO/READY: %w", name, handshakeErr))
			continue
		}
		return conn, name, pathAuth, nil
	}
	return nil, "", nil, errors.Join(causes...)
}

func (ss *smp3Session) negotiateStreamCarrier(conn C.Conn, id uint8) (*smp3core.StreamPathAuth, bool, error) {
	if ss.owner.option.ExperimentalArrivalFeedback {
		return ss.negotiateArrivalCarrier(conn, id)
	}
	pathAware := ss.owner.option.ExperimentalPathAware
	var handshakeStarted time.Time
	if pathAware {
		handshakeStarted = time.Now()
		if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			return nil, false, err
		}
		defer conn.SetDeadline(time.Time{})
	}
	hello, err := writeSMP3HelloVersion(conn, ss.sessionID, smp3core.LegID(id), ss.destination, ss.owner.option.Password, pathAware)
	if err != nil {
		return nil, false, err
	}
	if !pathAware {
		return nil, false, nil
	}
	_, auth, err := smp3core.ReadStreamReadyV2(conn, hello, []byte(ss.owner.option.Password))
	if err != nil {
		var opErr *net.OpError
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &opErr) {
			return nil, false, mihomoStreamV6TransportError{err: err}
		}
		return nil, false, err
	}
	if auth.PathRTTEnabled() {
		if measured, measureErr := auth.WithCarrierHandshakeRTT(time.Since(handshakeStarted)); measureErr == nil {
			auth = measured
		}
		return &auth, true, nil
	}
	return nil, true, nil
}

type mihomoStreamV6TransportError struct{ err error }

func (e mihomoStreamV6TransportError) Error() string { return e.err.Error() }
func (e mihomoStreamV6TransportError) Unwrap() error { return e.err }

func isMihomoStreamV6TransportFailure(err error) bool {
	var transportErr mihomoStreamV6TransportError
	if errors.As(err, &transportErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.ErrClosedPipe) {
		return true
	}
	var timeout net.Error
	return errors.As(err, &timeout) && timeout.Timeout()
}

func attachMihomoStreamLeg(engine *smp3core.StreamEngine, id smp3core.LegID, conn C.Conn, auth *smp3core.StreamPathAuth) error {
	if auth != nil {
		return engine.AttachLegWithPathAuth(id, conn, nil, *auth)
	}
	return engine.AttachLeg(id, conn, nil)
}

func (ss *smp3Session) ensureLeg(id uint8) {
	if int(id) >= len(ss.owner.option.Legs) {
		return
	}
	ss.ensureLegState()
	ss.mu.Lock()
	if ss.engine == nil || ss.engine.HasLeg(smp3core.LegID(id)) || ss.joining[id] {
		ss.mu.Unlock()
		return
	}
	ss.joining[id] = true
	ss.mu.Unlock()
	go func() {
		defer func() {
			ss.mu.Lock()
			ss.joining[id] = false
			ss.mu.Unlock()
		}()
		for {
			select {
			case <-ss.ctx.Done():
				return
			default:
			}
			if ss.engine.HasLeg(smp3core.LegID(id)) {
				return
			}
			conn, carrierName, pathAuth, err := ss.dialCarrier(ss.ctx, id)
			if err == nil {
				if err = attachMihomoStreamLeg(ss.engine, smp3core.LegID(id), conn, pathAuth); err == nil {
					log.Infoln("[SMP3] %s leg %d ready/rejoined via %s to %s", ss.owner.Name(), id, carrierName, ss.destination)
					return
				}
				_ = conn.Close()
			}
			timer := time.NewTimer(ss.owner.redialInterval)
			select {
			case <-ss.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
}

func (ss *smp3Session) scheduleLeg(id uint8, legErr error) {
	if int(id) >= len(ss.owner.option.Legs) {
		return
	}
	log.Warnln("[SMP3] %s leg %d down for %s: %v", ss.owner.Name(), id, ss.destination, legErr)
	time.AfterFunc(ss.owner.redialInterval, func() { ss.ensureLeg(id) })
}

func writeSMP3Hello(conn net.Conn, sessionID smp3core.SessionID, legID smp3core.LegID, destination string, password string) error {
	_, err := writeSMP3HelloVersion(conn, sessionID, legID, destination, password, false)
	return err
}

func writeSMP3HelloVersion(conn net.Conn, sessionID smp3core.SessionID, legID smp3core.LegID, destination string, password string, pathAware bool) (smp3core.Hello, error) {
	version := smp3core.Version4
	var capabilities uint32
	if pathAware {
		version = smp3core.Version6
		capabilities = smp3core.StreamCapabilityPathRTT
	}
	return writeSMP3HelloCapabilities(conn, sessionID, legID, destination, password, version, capabilities, pathAware)
}

func writeSMP3HelloCapabilities(conn net.Conn, sessionID smp3core.SessionID, legID smp3core.LegID, destination, password string, version smp3core.Version, capabilities uint32, classifyTransport bool) (smp3core.Hello, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return smp3core.Hello{}, err
	}
	hello := smp3core.Hello{
		Version:      version,
		Capabilities: capabilities,
		SessionID:    sessionID,
		LegID:        legID,
		Mode:         smp3core.ModeStream,
		Timestamp:    time.Now().Unix(),
		Nonce:        nonce,
		Destination:  destination,
	}
	header, dest, mac, err := smp3core.EncodeHelloParts(hello, []byte(password))
	if err != nil {
		return smp3core.Hello{}, err
	}
	buffers := net.Buffers{header, dest, mac}
	_, err = buffers.WriteTo(conn)
	if err != nil {
		if classifyTransport {
			return smp3core.Hello{}, mihomoStreamV6TransportError{err: err}
		}
		return smp3core.Hello{}, err
	}
	return hello, nil
}

func makeStreamConfig(option SMP3Option) (smp3core.StreamConfig, error) {
	activationWindow, err := parseSMP3Duration(option.ActivationWindow, time.Second)
	if err != nil {
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: activation-window: %w", err)
	}
	ackInterval, err := parseSMP3Duration(option.AckInterval, 20*time.Millisecond)
	if err != nil {
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: ack-interval: %w", err)
	}
	retransmitTimeout, err := parseSMP3Duration(option.RetransmitTimeout, 1500*time.Millisecond)
	if err != nil {
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: retransmit-timeout: %w", err)
	}
	recoveryTimeout, err := parseSMP3Duration(option.RecoveryTimeout, 15*time.Second)
	if err != nil {
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: recovery-timeout: %w", err)
	}
	startupPolicy := smp3core.StreamStartupFirstReady
	switch strings.ToLower(strings.TrimSpace(option.StartupPolicy)) {
	case "", "first-ready":
	case "preferred":
		startupPolicy = smp3core.StreamStartupPreferred
	default:
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: startup-policy must be first-ready or preferred")
	}
	maxActiveLegs := option.MaxActiveLegs
	if maxActiveLegs == 0 {
		maxActiveLegs = smp3core.DefaultMaxActiveStreamLegs
	}
	if maxActiveLegs < 1 || maxActiveLegs > smp3core.MaxStreamLegIDCount {
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: max-active-legs must be between 1 and %d", smp3core.MaxStreamLegIDCount)
	}
	if int(option.StartupPreferredLeg) >= maxActiveLegs {
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: startup-preferred-leg must be less than max-active-legs")
	}
	startupGrace, err := parseSMP3StartupGrace(option.StartupGrace)
	if err != nil {
		return smp3core.StreamConfig{}, err
	}
	mode := smp3core.StreamSchedulerAggregation
	switch strings.ToLower(strings.TrimSpace(option.SchedulerMode)) {
	case "", "aggregation":
	case "adaptive":
		mode = smp3core.StreamSchedulerAdaptive
	case "static":
		mode = smp3core.StreamSchedulerStatic
	default:
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: scheduler-mode must be adaptive, static, or aggregation")
	}
	capacityMode := smp3core.StreamCapacityFixed
	switch strings.ToLower(strings.TrimSpace(option.CapacityMode)) {
	case "":
		if mode == smp3core.StreamSchedulerAggregation {
			capacityMode = smp3core.StreamCapacityDynamic
		}
	case "fixed":
	case "dynamic":
		if mode != smp3core.StreamSchedulerAggregation {
			return smp3core.StreamConfig{}, fmt.Errorf("smp3: capacity-mode dynamic requires scheduler-mode aggregation")
		}
		capacityMode = smp3core.StreamCapacityDynamic
	default:
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: capacity-mode must be fixed or dynamic")
	}
	activationMode := smp3core.StreamActivationLegacy
	switch strings.ToLower(strings.TrimSpace(option.ActivationMode)) {
	case "":
		if mode == smp3core.StreamSchedulerAggregation {
			activationMode = smp3core.StreamActivationDynamic
		}
	case "legacy":
	case "dynamic":
		if mode != smp3core.StreamSchedulerAggregation {
			return smp3core.StreamConfig{}, fmt.Errorf("smp3: activation-mode dynamic requires scheduler-mode aggregation")
		}
		activationMode = smp3core.StreamActivationDynamic
	default:
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: activation-mode must be legacy or dynamic")
	}
	holMode := smp3core.StreamHOLLegacy
	switch strings.ToLower(strings.TrimSpace(option.HOLMode)) {
	case "":
		if mode == smp3core.StreamSchedulerAggregation {
			holMode = smp3core.StreamHOLCompletion
		}
	case "legacy", "disabled":
	case "completion":
		if mode != smp3core.StreamSchedulerAggregation {
			return smp3core.StreamConfig{}, fmt.Errorf("smp3: hol-mode completion requires scheduler-mode aggregation")
		}
		holMode = smp3core.StreamHOLCompletion
	default:
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: hol-mode must be legacy, disabled, or completion")
	}
	pathAware := true
	switch strings.ToLower(strings.TrimSpace(option.PathAwareMode)) {
	case "", "enabled":
	case "disabled":
		pathAware = false
	default:
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: path-aware-mode must be enabled or disabled")
	}
	if option.ExperimentalPathAware {
		if strings.EqualFold(strings.TrimSpace(option.PathAwareMode), "disabled") {
			return smp3core.StreamConfig{}, fmt.Errorf("smp3: experimental-path-aware conflicts with path-aware-mode disabled")
		}
		pathAware = true
	}
	boundedRescueMode := strings.ToLower(strings.TrimSpace(option.BoundedRescueMode))
	if boundedRescueMode == "" {
		boundedRescueMode = "bounded"
	}
	if boundedRescueMode != "bounded" && boundedRescueMode != "disabled" {
		return smp3core.StreamConfig{}, fmt.Errorf("smp3: bounded-rescue-mode must be bounded or disabled")
	}
	boundedRescueBPS := option.BoundedRescueBudgetBasisPoints
	if boundedRescueBPS == 0 {
		boundedRescueBPS = 300
	}
	var boundedRescue *smp3core.StreamBoundedRescueConfig
	if boundedRescueMode == "bounded" {
		boundedRescue = &smp3core.StreamBoundedRescueConfig{
			Enabled: true, BudgetBasisPoints: boundedRescueBPS,
			BurstBytes: option.BoundedRescueBurstBytes,
		}
		chunkSize := option.ChunkSize
		if chunkSize <= 0 {
			chunkSize = 64 * 1024
		}
		if err := smp3core.ValidateStreamBoundedRescueConfig(*boundedRescue, uint64(chunkSize), maxActiveLegs); err != nil {
			return smp3core.StreamConfig{}, fmt.Errorf("smp3: invalid bounded rescue configuration: %w", err)
		}
	}
	threshold := option.ActivationThresholdMbps
	if threshold == 0 {
		threshold = 80
	}
	return smp3core.StreamConfig{
		SchedulerMode:               mode,
		CapacityMode:                capacityMode,
		ActivationMode:              activationMode,
		HOLMode:                     holMode,
		BoundedRescue:               boundedRescue,
		ChunkSize:                   option.ChunkSize,
		QueueFrames:                 option.QueueFrames,
		ThresholdBytesPS:            threshold * 1000 * 1000 / 8,
		ActivationWindow:            activationWindow,
		BandwidthMbps:               append([]uint32(nil), option.BandwidthMbps...),
		MaxActiveLegs:               maxActiveLegs,
		MaxReorderFrames:            option.MaxReorderFrames,
		MaxInflightFrames:           option.MaxInflightFrames,
		AckInterval:                 ackInterval,
		RetransmitTimeout:           retransmitTimeout,
		RecoveryTimeout:             recoveryTimeout,
		ExperimentalPathAware:       pathAware,
		ExperimentalArrivalFeedback: option.ExperimentalArrivalFeedback,
		PathRole:                    smp3core.StreamPathRoleClient,
		StartupPolicy:               startupPolicy,
		StartupPreferredLeg:         smp3core.LegID(option.StartupPreferredLeg),
		StartupGrace:                startupGrace,
	}, nil
}

func parseSMP3StartupGrace(value string) (time.Duration, error) {
	if strings.TrimSpace(value) == "" {
		return 0, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration < 0 {
		return 0, fmt.Errorf("smp3: invalid startup-grace %q", value)
	}
	if duration > smp3core.MaxStreamStartupGrace {
		return 0, fmt.Errorf("smp3: startup-grace must be <= %s", smp3core.MaxStreamStartupGrace)
	}
	return duration, nil
}

func parseSMP3Duration(value string, fallback time.Duration) (time.Duration, error) {
	if strings.TrimSpace(value) == "" {
		return fallback, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil || duration <= 0 {
		return 0, fmt.Errorf("invalid duration %q", value)
	}
	return duration, nil
}

func isSMP3Proxy(proxy C.Proxy) bool {
	data, err := proxy.MarshalJSON()
	if err != nil {
		return false
	}
	var mapping map[string]any
	if json.Unmarshal(data, &mapping) != nil {
		return false
	}
	typ, _ := mapping["type"].(string)
	return strings.EqualFold(typ, "smp3")
}

// ValidateSMP3Config is called by the pinned Mihomo config parser before any
// proxy is constructed, so missing/duplicate/recursive child names fail at
// config load instead of silently falling back to DIRECT.
func ValidateSMP3Config(mapping map[string]any, available map[string]struct{}) error {
	typ, _ := mapping["type"].(string)
	if typ != "smp3" {
		return nil
	}
	name, _ := mapping["name"].(string)
	if name == "" {
		return fmt.Errorf("smp3: missing name")
	}
	names, err := smp3LegNames(mapping["legs"])
	if err != nil {
		return err
	}
	if len(names) < 1 || len(names) > smp3core.MaxStreamLegIDCount {
		return fmt.Errorf("smp3 %s: legs must contain between 1 and %d entries", name, smp3core.MaxStreamLegIDCount)
	}
	maxActive := smp3core.DefaultMaxActiveStreamLegs
	if raw, exists := mapping["max-active-legs"]; exists {
		value, ok := mappingInteger(raw)
		if !ok || value < 1 || value > smp3core.MaxStreamLegIDCount {
			return fmt.Errorf("smp3 %s: max-active-legs must be between 1 and %d", name, smp3core.MaxStreamLegIDCount)
		}
		maxActive = value
	}
	if len(names) > maxActive {
		return fmt.Errorf("smp3 %s: configured legs exceed max-active-legs %d", name, maxActive)
	}
	if udp, ok := mapping["udp"].(map[string]any); ok {
		if enabled, _ := udp["enabled"].(bool); enabled && len(names) > 2 {
			return fmt.Errorf("smp3 %s: UDP currently supports at most two configured legs", name)
		}
	}
	seenNames := make(map[string]struct{}, len(names))
	for _, child := range names {
		if strings.TrimSpace(child) == "" {
			return fmt.Errorf("smp3 %s: leg proxy names are required", name)
		}
		if _, exists := seenNames[child]; exists {
			return fmt.Errorf("smp3 %s: leg proxy names must be unique", name)
		}
		seenNames[child] = struct{}{}
		if child == name {
			return fmt.Errorf("smp3 %s: recursive child reference %q is unsupported", name, child)
		}
		if _, ok := available[child]; !ok {
			return fmt.Errorf("smp3 %s: child proxy not found: %s", name, child)
		}
	}
	if fallback, _ := mapping["leg1-fallback"].(string); fallback != "" {
		if _, exists := seenNames[fallback]; fallback == name || exists {
			return fmt.Errorf("smp3 %s: leg1 fallback must be a separate child proxy", name)
		}
		if _, ok := available[fallback]; !ok {
			return fmt.Errorf("smp3 %s: fallback proxy not found: %s", name, fallback)
		}
	}
	return nil
}

func mappingInteger(value any) (int, bool) {
	switch number := value.(type) {
	case int:
		return number, true
	case int64:
		return int(number), int64(int(number)) == number
	case uint64:
		return int(number), uint64(int(number)) == number
	case float64:
		converted := int(number)
		return converted, float64(converted) == number
	default:
		return 0, false
	}
}

func smp3LegNames(value any) ([]string, error) {
	var names []string
	switch legs := value.(type) {
	case []map[string]any:
		for _, leg := range legs {
			name, _ := leg["proxy"].(string)
			names = append(names, name)
		}
	case []any:
		for _, raw := range legs {
			leg, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("smp3: invalid leg entry")
			}
			name, _ := leg["proxy"].(string)
			names = append(names, name)
		}
	default:
		return nil, fmt.Errorf("smp3: legs must be a list")
	}
	return names, nil
}

var _ C.ProxyAdapter = (*SMP3)(nil)
