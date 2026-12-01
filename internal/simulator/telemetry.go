package simulator

import (
	"crypto/rand"
	"fmt"
	"math"
	"time"
)

type snapshotValue struct {
	Value     any       `json:"value"`
	UpdatedAt time.Time `json:"updated_at"`
	LastKnown bool      `json:"last_known"`
}

type statistic struct {
	Count        int     `json:"count"`
	Min          float64 `json:"min"`
	Max          float64 `json:"max"`
	Mean         float64 `json:"mean"`
	Last         float64 `json:"last"`
	InvalidCount int     `json:"invalid_count"`
}

type event struct {
	Sequence   int       `json:"sequence"`
	ReceivedAt time.Time `json:"received_at"`
	Type       string    `json:"type"`
}

type batch struct {
	Type            string                   `json:"type"`
	SchemaVersion   int                      `json:"schema_version"`
	AppVersion      string                   `json:"app_version"`
	SessionID       string                   `json:"session_id"`
	StreamID        string                   `json:"stream_id"`
	BatchID         string                   `json:"batch_id"`
	Sequence        int                      `json:"sequence"`
	WindowStartedAt time.Time                `json:"window_started_at"`
	WindowEndedAt   time.Time                `json:"window_ended_at"`
	FramesReceived  int                      `json:"frames_received"`
	Snapshot        map[string]snapshotValue `json:"snapshot"`
	Statistics      map[string]statistic     `json:"statistics"`
	Events          []event                  `json:"events"`
	Loss            struct {
		BatchesDropped int `json:"batches_dropped"`
		EventsDropped  int `json:"events_dropped"`
	} `json:"loss"`
}

func uuid() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[:4], b[4:6], b[6:8], b[8:10], b[10:]), nil
}

type pilot struct {
	index     int
	sessionID string
	streamID  string
	start     time.Time
	sequence  int
}

func newPilot(index int, now time.Time) (*pilot, error) {
	sessionID, err := uuid()
	if err != nil {
		return nil, err
	}
	streamID, err := uuid()
	if err != nil {
		return nil, err
	}
	return &pilot{index: index, sessionID: sessionID, streamID: streamID, start: now}, nil
}

func (p *pilot) next(end time.Time, interval time.Duration) (batch, error) {
	id, err := uuid()
	if err != nil {
		return batch{}, err
	}
	p.sequence++
	end = end.UTC()
	start := end.Add(-interval)
	b := batch{Type: "telemetry.batch", SchemaVersion: 1, AppVersion: "synthetic-demo",
		SessionID: p.sessionID, StreamID: p.streamID, BatchID: id, Sequence: p.sequence,
		WindowStartedAt: start, WindowEndedAt: end, FramesReceived: 5,
		Snapshot: make(map[string]snapshotValue), Statistics: make(map[string]statistic),
		Events: []event{}}
	snapshot := func(path string, value any) {
		b.Snapshot[path] = snapshotValue{Value: value, UpdatedAt: end}
	}
	numeric := func(path string, value func(time.Time) float64) {
		var stats statistic
		for i := 1; i <= 5; i++ {
			v := math.Round(value(start.Add(time.Duration(i)*interval/5))*100) / 100
			if i == 1 || v < stats.Min {
				stats.Min = v
			}
			if i == 1 || v > stats.Max {
				stats.Max = v
			}
			stats.Count++
			stats.Mean += (v - stats.Mean) / float64(stats.Count)
			stats.Last = v
		}
		b.Statistics[path] = stats
		snapshot(path, stats.Last)
	}
	phase := float64(p.index) * 0.7
	wave := func(t time.Time, seconds float64) float64 {
		return math.Sin(t.Sub(p.start).Seconds()/seconds + phase)
	}
	shipIndex := p.index
	if p.index == 4 {
		shipIndex = 1
	}
	snapshot("game.state", "GAME_STATE_IN_GAME")
	snapshot("game.game_mode", "Synthetic demo")
	snapshot("game.debug.shard_name", "Demo shard 1")
	snapshot("actor.state.player_name", fmt.Sprintf("Synthetic pilot %02d", p.index+1))
	snapshot("actor.state.location.hierarchy.display_name", []string{"Demo system", fmt.Sprintf("Demo sector %d", shipIndex%4+1)})
	numeric("actor.vitals.heart_rate", func(t time.Time) float64 { return 68 + float64(p.index%8)*2 + 4*wave(t, 12) })
	numeric("actor.vitals.health.current", func(time.Time) float64 { return 88 + float64(p.index%12) })
	numeric("actor.vitals.health.max", func(time.Time) float64 { return 100 })
	if p.index%5 == 4 && p.index != 4 {
		snapshot("actor.state.locomotion", "ACTOR_LOCOMOTION_STATE_ON_FOOT")
		snapshot("actor.state.crew_role", "ACTOR_CREW_ROLE_UNSPECIFIED")
	} else {
		snapshot("actor.state.locomotion", "ACTOR_LOCOMOTION_STATE_SEATED")
		role := "ACTOR_CREW_ROLE_PILOT"
		if p.index == 4 {
			role = "ACTOR_CREW_ROLE_GUNNER"
		}
		snapshot("actor.state.crew_role", role)
		vessels := [...]struct{ name, className string }{
			{"Avenger Titan", "AEGS_Avenger_Titan"},
			{"Cutlass Black", "DRAK_Cutlass_Black"},
			{"Corsair", "DRAK_Corsair"},
			{"Prospector", "MISC_Prospector"},
			{"Gladius", "AEGS_Gladius"},
			{"Carrack", "ANVL_Carrack"},
			{"C2 Hercules", "CRUS_Starlifter_C2"},
			{"Freelancer", "MISC_Freelancer"},
		}
		ordinal := shipIndex - shipIndex/5
		vessel := vessels[ordinal%len(vessels)]
		vesselName := vessel.name
		if ordinal >= len(vessels) {
			vesselName = fmt.Sprintf("%s %d", vessel.name, ordinal/len(vessels)+1)
		}
		snapshot("vehicle.state.name", vesselName)
		snapshot("vehicle.state.class_name", vessel.className)
		snapshot("vehicle.state.type", "VEHICLE_TYPE_SPACESHIP")
		cycle := func(t time.Time) float64 {
			return math.Mod(math.Max(0, t.Sub(p.start).Seconds())+float64(shipIndex%6)*20, 120)
		}
		shipWave := func(t time.Time, seconds float64) float64 {
			return math.Sin(t.Sub(p.start).Seconds()/seconds + float64(shipIndex)*0.7)
		}
		phase := cycle(end)
		landed := phase < 20 || phase >= 110
		snapshot("vehicle.state.flight.state.is_landed", landed)
		mode := "VEHICLE_MASTER_MODE_SCM"
		if phase >= 40 && phase < 90 {
			mode = "VEHICLE_MASTER_MODE_NAVIGATION"
		}
		snapshot("vehicle.state.master_mode.mode", mode)
		numeric("vehicle.state.flight.instruments.speed", func(t time.Time) float64 {
			phase := cycle(t)
			throttle := 0.0
			switch {
			case phase >= 20 && phase < 40:
				throttle = (phase - 20) / 20
			case phase >= 40 && phase < 90:
				throttle = 1
			case phase >= 90 && phase < 110:
				throttle = (110 - phase) / 20
			}
			return throttle * (120 + float64(shipIndex%6)*25 + 18*shipWave(t, 9))
		})
		numeric("vehicle.state.flight.instruments.hydrogen_fuel", func(t time.Time) float64 {
			return math.Max(0.1, 0.9-float64(shipIndex%7)*0.07-math.Max(0, t.Sub(p.start).Seconds())/100000)
		})
		numeric("vehicle.state.shields.level", func(t time.Time) float64 {
			return 0.75 + 0.08*shipWave(t, 20)
		})
		numeric("vehicle.state.health", func(t time.Time) float64 {
			return math.Min(1, 0.96-float64(shipIndex%4)*0.24+0.04*shipWave(t, 18))
		})
		snapshot("vehicle.state.lights_enabled", landed)
	}
	if p.sequence == 1 {
		b.Events = append(b.Events, event{Sequence: 1, ReceivedAt: end, Type: "GAME_EVENT_TYPE_ACTOR_SPAWN"})
	}
	return b, nil
}
