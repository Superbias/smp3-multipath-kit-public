# Experimental receiver arrival feedback (shadow only)

This prototype adds authenticated diagnostic feedback to canonical `core/`.
It is **default off**, has opt-in Native/Standalone host entries, and does
not change scheduling, capacity weights, cumulative ACKs, rescue, or recovery.
No production deployment or throughput improvement is claimed.

## Meaning

The receiver counts DATA bytes accepted as unique by its receive window,
including out-of-order buffered bytes. A duplicate, later contiguous release,
or queued frame belonging to an old Carrier generation is not credited again.
The ordinary cumulative ACK still waits for the existing delivery rules.

Each direction requests counter snapshots on the same authenticated Carrier.
After two replies, the sender calculates `delta unique bytes / delta peer
monotonic elapsed time`. Clocks do not have to be synchronized. This includes
receiver backpressure and current offered-load effects: **it is not available
bandwidth, physical-link capacity, application goodput, or a new ACK**.
Rescue bytes count on whichever Carrier first delivers unique DATA.

`ShadowArrivalFeedback(id)` reads an immutable snapshot through atomic views.
`ShadowArrivalShares()` normalizes fresh positive observations for active legs
for diagnosis only. Missing, idle, expired, or replaced legs make a complete
set unavailable. These methods are never called by scheduler decisions.
Different leg windows are asynchronous; the shares are not an atomic network
measurement. Their underlying windows and observation times must be retained.

## Opt-in and compatibility

Both peers must advertise/select Version7 capability `1 << 2` and explicitly
construct Core with `ExperimentalArrivalFeedback: true` and a protocol role.
The selection requires existing PathRTT and coordinated-drain capabilities.
The shadow flag enables the existing RTT probe transport, independently of
`ExperimentalPathAware`; it does **not** enable that DATA scheduling policy.

Hosts must pass the authenticated `StreamPathAuth` from the same HELLO/READY
exchange to `AttachLegWithProtocolAuth`. See
[host integration](EXPERIMENTAL_ARRIVAL_HOSTS.md) for the opt-in entries.
Current default hosts do not advertise this capability.

An older V7 decoder rejects unknown capability bits. Therefore a shadow-capable
HELLO cannot be sent to arbitrary deployed old peers. There is no automatic
version fallback here. An offer without the new bit keeps the old protocol;
an unnegotiated arrival frame is a protocol error. A frozen older-source process interoperability matrix is recorded in the host
integration evidence; arbitrary-version discovery and WAN remain separate gates.

## Wire format

Stream frame type `7`, value `0`, fixed payload length `84` bytes. Other lengths
are rejected before allocation. All multibyte integers are big endian.

| Offset | Bytes | Field |
|---|---:|---|
| 0 | 8 | `SMP3ARV1` |
| 8 | 1 | message version `1` |
| 9 | 1 | request `1`, response `2` |
| 10 | 1 | measured DATA direction: client-to-server `1`, server-to-client `2` |
| 11 | 1 | leg ID |
| 12 | 16 | session ID |
| 28 | 8 | nonzero request token |
| 36 | 8 | receiver monotonic nanoseconds since this binding (response) |
| 44 | 8 | unique accepted bytes in this generation (response) |
| 52 | 32 | HMAC-SHA256 |

Request counters must be zero. The response echoes the request direction and
token, and travels on the same connection's bounded control queue.

The key is `HMAC-SHA256(authenticated probeKey,
"SMP3-ARRIVAL-CONTROL-KEY-V1")`. The message MAC covers
`"SMP3-ARRIVAL-MESSAGE-V1" || payload[0:52]`. The probe key already binds the
password-authenticated HELLO/READY session, selected capabilities, leg ID and
fresh client/server nonces. Direction, token, counters and magic are covered.
Local Carrier identity and generation are checked through the current leg;
fresh handshake nonces produce a different key after reconnection.

This provides message integrity even on a Carrier without its own authenticated
transport. It does not hide traffic, secure a weak/shared password, prevent
an authenticated endpoint from lying about counters, or authenticate DATA in
place of the existing transport/protocol. Retain existing Carrier security.

## Bounds and invalidation

One pending request per leg, one-second request interval, two-second expiry;
these are feedback transport timers, not recovery policy changes. A full control
queue drops/cancels the sample. No extra write goroutine bypasses the serial
Carrier writer. A blocked Carrier can expire feedback rather than block observers.
Tokens are engine-wide monotonic and saturate without wraparound. Peer requests
and responses reject replay. Timeout/cancel does not reuse a token.

Counter rollback or intervals over 30 seconds clear the rate and rebaseline.
Non-increasing peer elapsed time is ignored. First response only seeds a baseline.
Local validity ends at request start plus two seconds, so a late reply cannot
renew stale feedback. Close, failure and same-ID replacement remove the atomic
view; the existing engine generation high-water remains authoritative.

No queue/inflight limits, ACK rules, or 200 ms / 700 ms / 5 s recovery parameters
are changed. Continuous 1 Hz traffic per direction per enabled leg and its
control-queue interference still require load/WAN evaluation before adoption.

## Reproduction and scope

Run Core tests with `GOWORK=off`:

```text
go test -run ArrivalShadow -count=20 -timeout=3m
go test -race -run ArrivalShadow -count=3 -timeout=3m
go test ./... -count=1 -timeout=4m
go test -race ./... -count=1 -timeout=4m
go vet ./...
```

`TestArrivalShadowIndependentTCPProcesses` starts a distinct test executable
process, performs real authenticated V7 HELLO/READY on two loopback TCP
connections, transfers/echoes 8 MiB, checks hashes, strict EOF and TX/RX drain,
and logs both PIDs, feedback identities, directions, windows and shares.
It is **Core-process integration**, not Native/Standalone or WAN validation.
The payload is deliberately paced to obtain multiple samples; its loopback
rate and shares must not be presented as production throughput results.
