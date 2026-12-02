package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
)

var Version = "2.7.1"

type Duration time.Duration

func (d *Duration) UnmarshalJSON(data []byte) error {
	var value string
	if err := json.Unmarshal(data, &value); err == nil {
		parsed, err := time.ParseDuration(value)
		if err != nil {
			return err
		}
		*d = Duration(parsed)
		return nil
	}
	var nanos int64
	if err := json.Unmarshal(data, &nanos); err != nil {
		return errors.New("duration must be a string such as 10s or an integer nanosecond value")
	}
	*d = Duration(nanos)
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }
func (d Duration) Time() time.Duration          { return time.Duration(d) }

type Config struct {
	Listen                  string            `json:"listen"`
	SidecarListeners        []string          `json:"sidecar_listeners,omitempty"`
	CarrierTLS              CarrierTLSOptions `json:"carrier_tls,omitempty"`
	Password                string            `json:"password"`
	ApplicationTarget       string            `json:"application_target,omitempty"`
	MaxSessions             int               `json:"max_sessions,omitempty"`
	MaxConnections          int               `json:"max_connections,omitempty"`
	IdleTimeout             Duration          `json:"idle_timeout,omitempty"`
	GracefulShutdownTimeout Duration          `json:"graceful_shutdown_timeout,omitempty"`
	LogLevel                string            `json:"log_level,omitempty"`
	HelloReadTimeout        Duration          `json:"hello_read_timeout"`
	RecoveryTimeout         Duration          `json:"recovery_timeout"`
	Stream                  StreamOptions     `json:"stream"`
	UDP                     UDPOptions        `json:"udp"`
	Telemetry               TelemetryOptions  `json:"telemetry"`
	drainEventObserver      func(smp3core.StreamDrainEvent)
}

// CarrierTLSOptions enables an end-to-end TLS listener for SMP3 TCP carriers.
// Both paths must be configured; leaving both empty preserves legacy TCP.
type CarrierTLSOptions struct {
	CertFile string `json:"cert_file,omitempty"`
	KeyFile  string `json:"key_file,omitempty"`
}

type StreamOptions struct {
	SchedulerMode                  string   `json:"scheduler_mode"`
	CapacityMode                   string   `json:"capacity_mode,omitempty"`
	ActivationMode                 string   `json:"activation_mode,omitempty"`
	HOLMode                        string   `json:"hol_mode,omitempty"`
	ExperimentalArrivalFeedback    bool     `json:"experimental_arrival_feedback,omitempty"`
	ExperimentalPathAware          bool     `json:"experimental_path_aware,omitempty"`
	BoundedRescueMode              string   `json:"bounded_rescue_mode,omitempty"`
	BoundedRescueBudgetBasisPoints uint16   `json:"bounded_rescue_budget_basis_points,omitempty"`
	BoundedRescueBurstBytes        uint64   `json:"bounded_rescue_burst_bytes,omitempty"`
	ActivationThresholdMbps        uint32   `json:"activation_threshold_mbps"`
	ActivationWindow               Duration `json:"activation_window"`
	ChunkSize                      int      `json:"chunk_size"`
	QueueFrames                    int      `json:"queue_frames"`
	BandwidthMbps                  []uint32 `json:"bandwidth_mbps"`
	MaxActiveLegs                  int      `json:"max_active_legs,omitempty"`
	MaxReorderFrames               int      `json:"max_reorder_frames"`
	MaxInflightFrames              int      `json:"max_inflight_frames"`
	AckInterval                    Duration `json:"ack_interval"`
	RetransmitTimeout              Duration `json:"retransmit_timeout"`
	schedulerModeExplicit          bool
	capacityModeExplicit           bool
	activationModeExplicit         bool
	holModeExplicit                bool
}

func (c *StreamOptions) UnmarshalJSON(data []byte) error {
	type streamOptionsAlias StreamOptions
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	decoded := streamOptionsAlias(*c)
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*c = StreamOptions(decoded)
	_, c.schedulerModeExplicit = fields["scheduler_mode"]
	_, c.capacityModeExplicit = fields["capacity_mode"]
	_, c.activationModeExplicit = fields["activation_mode"]
	_, c.holModeExplicit = fields["hol_mode"]
	return nil
}

type UDPOptions struct {
	Enabled                    bool     `json:"enabled"`
	Mode                       string   `json:"mode"`
	QueueFrames                int      `json:"queue_frames"`
	MaxDatagramSize            int      `json:"max_datagram_size"`
	DedupWindow                uint64   `json:"dedup_window"`
	IdleTimeout                Duration `json:"idle_timeout"`
	AdaptiveQueueDelay         Duration `json:"adaptive_queue_delay"`
	AdaptiveDuplicateThreshold int      `json:"adaptive_duplicate_threshold"`
}

func DefaultConfig() Config {
	return Config{
		Listen:                  "127.0.0.1:24444",
		MaxSessions:             256,
		MaxConnections:          1024,
		GracefulShutdownTimeout: Duration(30 * time.Second),
		LogLevel:                "info",
		HelloReadTimeout:        Duration(10 * time.Second),
		RecoveryTimeout:         Duration(15 * time.Second),
		Stream: StreamOptions{
			SchedulerMode:                  "aggregation",
			CapacityMode:                   "dynamic",
			ActivationMode:                 "dynamic",
			HOLMode:                        "completion",
			ExperimentalPathAware:          true,
			BoundedRescueMode:              "bounded",
			BoundedRescueBudgetBasisPoints: 300,
			ActivationThresholdMbps:        80,
			ActivationWindow:               Duration(time.Second),
			ChunkSize:                      64 * 1024,
			QueueFrames:                    256,
			BandwidthMbps:                  []uint32{128, 500},
			MaxActiveLegs:                  smp3core.DefaultMaxActiveStreamLegs,
			MaxReorderFrames:               4096,
			MaxInflightFrames:              1024,
			AckInterval:                    Duration(20 * time.Millisecond),
			RetransmitTimeout:              Duration(1500 * time.Millisecond),
		},
		UDP: UDPOptions{
			Mode:                       "adaptive",
			QueueFrames:                256,
			MaxDatagramSize:            16384,
			DedupWindow:                4096,
			IdleTimeout:                Duration(2 * time.Minute),
			AdaptiveQueueDelay:         Duration(120 * time.Millisecond),
			AdaptiveDuplicateThreshold: 0,
		},
	}
}

func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config: %w", err)
	}
	config := DefaultConfig()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return Config{}, fmt.Errorf("decode config: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return Config{}, errors.New("config contains more than one JSON value")
		}
		return Config{}, fmt.Errorf("decode trailing config data: %w", err)
	}
	if config.Telemetry.Enabled && strings.TrimSpace(config.Telemetry.AccountingPath) == "" {
		// A config-loaded server must retain lifetime accounting across process
		// generations. Keep the default beside the config, while allowing an
		// explicit path for service-managed data directories.
		config.Telemetry.AccountingPath = filepath.Join(filepath.Dir(path), "telemetry-accounting.json")
	}
	if err := config.NormalizeAndValidate(); err != nil {
		return Config{}, err
	}
	return config, nil
}

func (c *Config) NormalizeAndValidate() error {
	if (c.CarrierTLS.CertFile == "") != (c.CarrierTLS.KeyFile == "") {
		return errors.New("carrier_tls.cert_file and carrier_tls.key_file must be configured together")
	}
	if c.CarrierTLS.CertFile != "" {
		if strings.TrimSpace(c.CarrierTLS.CertFile) == "" || strings.TrimSpace(c.CarrierTLS.KeyFile) == "" {
			return errors.New("carrier_tls certificate and key paths must not be whitespace")
		}
	}
	type listenerConfig struct {
		address string
		field   string
	}
	addresses := []listenerConfig{{address: c.Listen, field: "listen"}}
	for index, address := range c.SidecarListeners {
		addresses = append(addresses, listenerConfig{address: address, field: fmt.Sprintf("sidecar_listeners[%d]", index)})
	}
	seen := make(map[string]string, len(addresses))
	publicListener := false
	for index, configured := range addresses {
		canonical, err := normalizeListenAddress(configured.address)
		if err != nil {
			if index == 0 {
				if configured.address == "" {
					return errors.New("invalid listen: address is empty")
				}
				return fmt.Errorf("invalid listen %q: %w", configured.address, err)
			}
			return fmt.Errorf("invalid %s %q: %w", configured.field, configured.address, err)
		}
		host, _, _ := net.SplitHostPort(configured.address)
		if !isLoopbackHost(host) {
			publicListener = true
		}
		// Port zero asks the kernel for a fresh endpoint, so repeated :0
		// entries are independent listeners rather than duplicate endpoints.
		if !strings.HasSuffix(canonical, ":0") {
			if previous, exists := seen[canonical]; exists {
				return fmt.Errorf("duplicate SMP3 listener %q conflicts with %s", configured.address, previous)
			}
			seen[canonical] = configured.field
		}
	}
	if c.Password == "" {
		return errors.New("empty password")
	}
	if c.ApplicationTarget != "" {
		target, err := normalizeDestination(c.ApplicationTarget)
		if err != nil {
			return fmt.Errorf("invalid application_target: %w", err)
		}
		c.ApplicationTarget = target
	} else {
		for _, configured := range addresses {
			host, _, _ := net.SplitHostPort(configured.address)
			if !isLoopbackHost(host) {
				return errors.New("application_target is required when an SMP3 listener is not loopback")
			}
		}
	}
	if publicListener && c.CarrierTLS.CertFile == "" {
		return errors.New("carrier_tls certificate and key are required when an SMP3 listener is not loopback")
	}
	if c.MaxSessions == 0 {
		c.MaxSessions = 256
	}
	if c.MaxSessions < 1 || c.MaxSessions > 1<<20 {
		return errors.New("invalid max_sessions: must be between 1 and 1048576")
	}
	if c.MaxConnections == 0 {
		c.MaxConnections = 1024
	}
	if c.MaxConnections < 1 || c.MaxConnections > 1<<20 {
		return errors.New("invalid max_connections: must be between 1 and 1048576")
	}
	if c.IdleTimeout.Time() < 0 {
		return errors.New("invalid idle_timeout: must not be negative")
	}
	if c.GracefulShutdownTimeout.Time() <= 0 {
		c.GracefulShutdownTimeout = Duration(30 * time.Second)
	}
	if c.GracefulShutdownTimeout.Time() > 10*time.Minute {
		return errors.New("invalid graceful_shutdown_timeout: must be at most 10m")
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
		c.LogLevel = strings.ToLower(c.LogLevel)
	default:
		return fmt.Errorf("invalid log_level %q", c.LogLevel)
	}
	if c.HelloReadTimeout.Time() <= 0 {
		c.HelloReadTimeout = Duration(10 * time.Second)
	}
	if c.RecoveryTimeout.Time() <= 0 {
		c.RecoveryTimeout = Duration(15 * time.Second)
	}
	if err := c.Telemetry.NormalizeAndValidate(); err != nil {
		return err
	}
	if err := validateStream(&c.Stream); err != nil {
		return err
	}
	if c.UDP.Enabled {
		if err := validateUDP(&c.UDP); err != nil {
			return err
		}
	}
	return nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func normalizeListenAddress(address string) (string, error) {
	if address == "" {
		return "", errors.New("address is empty")
	}
	host, portText, err := net.SplitHostPort(address)
	if err != nil || host == "" && !strings.HasPrefix(address, ":") {
		return "", errors.New("expected host:port")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 0 || port > 65535 {
		return "", fmt.Errorf("invalid port %q", portText)
	}
	host = strings.ToLower(host)
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "*"
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}

func validateStream(c *StreamOptions) error {
	if c.MaxActiveLegs == 0 {
		c.MaxActiveLegs = smp3core.DefaultMaxActiveStreamLegs
	}
	if c.MaxActiveLegs < 1 || c.MaxActiveLegs > smp3core.MaxStreamLegIDCount {
		return fmt.Errorf("invalid stream.max_active_legs: must be between 1 and %d", smp3core.MaxStreamLegIDCount)
	}
	if c.SchedulerMode == "" {
		c.SchedulerMode = "aggregation"
	}
	if c.SchedulerMode != "adaptive" && c.SchedulerMode != "static" && c.SchedulerMode != "aggregation" {
		return fmt.Errorf("invalid scheduler_mode %q", c.SchedulerMode)
	}
	if c.CapacityMode == "" {
		if c.SchedulerMode == "aggregation" {
			c.CapacityMode = "dynamic"
		} else {
			c.CapacityMode = "fixed"
		}
	}
	if c.schedulerModeExplicit && c.SchedulerMode != "aggregation" && !c.capacityModeExplicit && c.CapacityMode == "dynamic" {
		c.CapacityMode = "fixed"
	}
	if c.CapacityMode != "fixed" && c.CapacityMode != "dynamic" {
		return fmt.Errorf("invalid stream.capacity_mode %q", c.CapacityMode)
	}
	if c.CapacityMode == "dynamic" && c.SchedulerMode != "aggregation" {
		return errors.New("stream.capacity_mode dynamic requires scheduler_mode aggregation")
	}
	if c.ActivationMode == "" {
		if c.SchedulerMode == "aggregation" {
			c.ActivationMode = "dynamic"
		} else {
			c.ActivationMode = "legacy"
		}
	}
	if c.schedulerModeExplicit && c.SchedulerMode != "aggregation" && !c.activationModeExplicit && c.ActivationMode == "dynamic" {
		c.ActivationMode = "legacy"
	}
	if c.ActivationMode != "legacy" && c.ActivationMode != "dynamic" {
		return fmt.Errorf("invalid stream.activation_mode %q", c.ActivationMode)
	}
	if c.ActivationMode == "dynamic" && c.SchedulerMode != "aggregation" {
		return errors.New("stream.activation_mode dynamic requires scheduler_mode aggregation")
	}
	if c.HOLMode == "" {
		if c.SchedulerMode == "aggregation" {
			c.HOLMode = "completion"
		} else {
			c.HOLMode = "legacy"
		}
	}
	if c.schedulerModeExplicit && c.SchedulerMode != "aggregation" && !c.holModeExplicit && c.HOLMode == "completion" {
		c.HOLMode = "legacy"
	}
	if c.HOLMode != "legacy" && c.HOLMode != "disabled" && c.HOLMode != "completion" {
		return fmt.Errorf("invalid stream.hol_mode %q", c.HOLMode)
	}
	if c.HOLMode == "completion" && c.SchedulerMode != "aggregation" {
		return errors.New("stream.hol_mode completion requires scheduler_mode aggregation")
	}
	if c.BoundedRescueMode == "" {
		c.BoundedRescueMode = "bounded"
	}
	if c.BoundedRescueMode != "bounded" && c.BoundedRescueMode != "disabled" {
		return fmt.Errorf("invalid stream.bounded_rescue_mode %q", c.BoundedRescueMode)
	}
	if c.BoundedRescueBudgetBasisPoints == 0 {
		c.BoundedRescueBudgetBasisPoints = 300
	}
	if c.ActivationWindow.Time() <= 0 {
		c.ActivationWindow = Duration(time.Second)
	}
	if c.ChunkSize == 0 {
		c.ChunkSize = 64 * 1024
	}
	if c.ChunkSize < 1024 || c.ChunkSize > 1<<20 {
		return errors.New("invalid chunk_size: must be between 1024 and 1048576")
	}
	if c.BoundedRescueMode == "bounded" {
		if err := smp3core.ValidateStreamBoundedRescueConfig(smp3core.StreamBoundedRescueConfig{
			Enabled: true, BudgetBasisPoints: c.BoundedRescueBudgetBasisPoints,
			BurstBytes: c.BoundedRescueBurstBytes,
		}, uint64(c.ChunkSize), c.MaxActiveLegs); err != nil {
			return fmt.Errorf("invalid stream.bounded_rescue configuration: %w", err)
		}
	}
	if c.QueueFrames == 0 {
		c.QueueFrames = 256
	}
	if c.QueueFrames < 8 || c.QueueFrames > 4096 {
		return errors.New("invalid queue_frames: must be between 8 and 4096")
	}
	if len(c.BandwidthMbps) > c.MaxActiveLegs {
		return fmt.Errorf("invalid bandwidth_mbps: cannot exceed max_active_legs (%d)", c.MaxActiveLegs)
	}
	for _, bandwidth := range c.BandwidthMbps {
		if bandwidth == 0 {
			return errors.New("invalid bandwidth_mbps: entries must be positive")
		}
	}
	if c.MaxReorderFrames == 0 {
		c.MaxReorderFrames = 4096
	}
	if c.MaxReorderFrames < 1 || c.MaxReorderFrames > 1<<20 {
		return errors.New("invalid max_reorder_frames")
	}
	if c.MaxInflightFrames == 0 {
		c.MaxInflightFrames = 1024
	}
	if c.MaxInflightFrames < 1 || c.MaxInflightFrames > 1<<20 {
		return errors.New("invalid max_inflight_frames")
	}
	if c.AckInterval.Time() <= 0 {
		c.AckInterval = Duration(20 * time.Millisecond)
	}
	if c.RetransmitTimeout.Time() <= 0 {
		c.RetransmitTimeout = Duration(1500 * time.Millisecond)
	}
	if c.AckInterval.Time() <= 0 || c.RetransmitTimeout.Time() <= 0 {
		return errors.New("invalid stream timeout")
	}
	return nil
}

func validateUDP(c *UDPOptions) error {
	if c.Mode == "" {
		c.Mode = "adaptive"
	}
	if c.Mode != "adaptive" && c.Mode != "stripe" && c.Mode != "duplicate" {
		return fmt.Errorf("invalid udp mode %q", c.Mode)
	}
	if c.QueueFrames == 0 {
		c.QueueFrames = 256
	}
	if c.QueueFrames < 8 || c.QueueFrames > 4096 {
		return errors.New("invalid udp queue_frames: must be between 8 and 4096")
	}
	if c.MaxDatagramSize == 0 {
		c.MaxDatagramSize = 16384
	}
	if c.MaxDatagramSize < 512 || c.MaxDatagramSize > 16384 {
		return errors.New("invalid max_datagram_size: must be between 512 and 16384")
	}
	if c.DedupWindow == 0 {
		c.DedupWindow = 4096
	}
	if c.DedupWindow < 64 || c.DedupWindow > 1<<20 {
		return errors.New("invalid dedup_window")
	}
	if c.IdleTimeout.Time() <= 0 {
		c.IdleTimeout = Duration(2 * time.Minute)
	}
	if c.IdleTimeout.Time() < 5*time.Second || c.IdleTimeout.Time() > time.Hour {
		return errors.New("invalid idle_timeout: must be between 5s and 1h")
	}
	if c.AdaptiveQueueDelay.Time() <= 0 {
		c.AdaptiveQueueDelay = Duration(120 * time.Millisecond)
	}
	if c.AdaptiveQueueDelay.Time() < time.Millisecond || c.AdaptiveQueueDelay.Time() > 5*time.Second {
		return errors.New("invalid adaptive_queue_delay")
	}
	if c.AdaptiveDuplicateThreshold < 0 || c.AdaptiveDuplicateThreshold > c.MaxDatagramSize {
		return errors.New("invalid adaptive_duplicate_threshold")
	}
	return nil
}
