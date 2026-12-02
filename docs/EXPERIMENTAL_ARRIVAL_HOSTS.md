# Receiver arrival feedback: experimental host integration

Default OFF. Shadow observations do not change DATA scheduling or capacity weights.
This is a development interface, not a production performance recommendation.

## Configuration

Standalone client and server: under the existing stream options, set
`experimental_arrival_feedback: true` on both peers.
Native Mihomo: on the `type: smp3` outbound set
`experimental-arrival-feedback: true`; enable the Standalone server stream flag too.
Keep the existing carrier, authentication, queue, inflight and startup configuration.
These flags do not enable ExperimentalPathAware DATA scheduling.

Opt-in offers authenticated V7 capabilities coordinated drain + PathRTT + arrival.
An authenticated subset READY is accepted: application data continues without arrival
feedback if the peer does not select arrival. Missing reports are unavailable data,
not zero path capacity. Do not feed offered-load observations directly into weights.

An older decoder can reject the new bit. Experimental arrival handshake failure
never automatically retries V6/V4, even if legacy fallback options are enabled.
To connect to a known old endpoint, explicitly turn the arrival flag OFF and create
a new session. Default Native remains its existing V6 route; Standalone keeps its
existing default protocol route. Authentication failure is never compatibility proof.

## Audit and test scope

The host passes the same authenticated handshake binding into canonical Core.
No host scheduler or recovery state machine is introduced. Core is byte-identical
to the preceding arrival-shadow prototype. Each test binary is frozen with source
and binary SHA-256 and complete commands and exit codes.

The Windows Go 1.25.5 matrix runs client and server in distinct test-executable
processes using real loopback TCP. Native invokes the actual adapter API in a test
executable, not the full Mihomo CLI. Standalone invokes its actual Client/Server APIs.
There are 11 data transfers (8 MiB echo, SHA, strict EOF, TX/RX drain) and 2 expected
old-peer rejections. New/new is repeated three times per host. Disabled server,
new client with feature disabled against old server, and old Standalone client
against new server are included. The old source is specifically bc36ebe plus the
recorded earlier TX-causality patch; it is not every deployed version.

The payload is paced to observe both-direction feedback. A test-only peer-readiness
barrier waits for both sides to capture feedback before graceful close. The initial
run that closed before server feedback readiness remains a failed evidence sample.
Do not interpret the paced loopback rate as throughput or aggregation improvement.
Full Mihomo CLI, physical Carrier/WAN, production rollout, and overhead under load
remain NOT RUN. Native all-legacy-fallback-options-on rejection is statically guarded
but not separately exercised as an independent-process case; Standalone unit tests
exercise that combination. No production configuration or binary was changed.
