# SMP3 v2.7.1

## Changes
- Reconciles the existing N-Leg bounded HOL Rescue configuration and defaults with the current documented main branch.
- Includes cumulative ACK/drain, sequence allocation, ACK-derived service lower-bound and receive-gap diagnostic changes from the locally qualified aggregation candidate.
- Adds opt-in authenticated arrival-feedback snapshots to canonical Core and Native/Standalone configuration. Both hosts use the same Core. The new feedback is shadow telemetry only; it does not change scheduler weights or prove WAN speedup.
- `experimental-arrival-feedback` (Native) / `experimental_arrival_feedback` (Standalone stream) remain OFF by default. Enable on both endpoints only when compatible. Old endpoints can reject the new capability; no silent fallback is provided when this feature is enabled.
- No packet captures, test HTTP service, or test observer file-output hooks are included in production builds.

## Deployment
Keep the recommended existing-proxy convergence topology. The landing SMP3 remains loopback-only behind your existing encrypted proxy carriers. Neither Realm nor a separate SMP3 Front is required.

Upgrading a running server or Native Core restarts its process and may interrupt active sessions. Keep the prior binary, configuration and systemd override for rollback. Reconnect clients after rollback if needed; arbitrary version/route switches do not guarantee session preservation.

## Artifacts and limits
Assets include Windows Native Mihomo; Linux Native Mihomo; Linux amd64/arm64 and Windows Standalone client/server; Android arm64 Standalone CLI (not an APK). This release does not rebuild the Android management APK or compatibility smp3-proxy; do not relabel older binaries as this version.

Local data-integrity and protocol tests are recorded separately from WAN measurements. No new WAN aggregation speedup, Windows 512 MiB performance qualification, or long-duration resource stability is claimed for arrival feedback. The earlier resource incident and failed diagnostics remain in the local evidence archive.
