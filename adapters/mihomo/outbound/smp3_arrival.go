package outbound

import (
	"fmt"
	smp3core "github.com/Superbias/smp3-multipath-kit-public/smp3core"
	C "github.com/metacubex/mihomo/constant"
	"time"
)

// The shadow experiment uses V7 only. Transport refusal does not authenticate
// an old peer and must never activate the existing V6/V4 fallback options.
func (ss *smp3Session) negotiateArrivalCarrier(conn C.Conn, id uint8) (*smp3core.StreamPathAuth, bool, error) {
	started := time.Now()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, false, err
	}
	defer conn.SetDeadline(time.Time{})
	caps := smp3core.StreamCapabilityPathRTT | smp3core.StreamCapabilityCoordinatedDrain | smp3core.StreamCapabilityArrivalFeedback
	hello, err := writeSMP3HelloCapabilities(conn, ss.sessionID, smp3core.LegID(id), ss.destination, ss.owner.option.Password, smp3core.Version7, caps, false)
	if err != nil {
		return nil, false, err
	}
	_, auth, err := smp3core.ReadStreamReadyV2(conn, hello, []byte(ss.owner.option.Password))
	if err != nil {
		return nil, false, err
	}
	if !auth.CoordinatedDrainEnabled() {
		return nil, false, fmt.Errorf("smp3 shadow: authenticated V7 READY omitted coordinated drain")
	}
	if auth.PathRTTEnabled() {
		if measured, err := auth.WithCarrierHandshakeRTT(time.Since(started)); err == nil {
			auth = measured
		}
	}
	// The peer may select only the original capabilities. Core then publishes
	// no arrival feedback and keeps the original DATA scheduling policy.
	return &auth, true, nil
}
