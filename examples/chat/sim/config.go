// Package sim models realistic Slack-like enterprise chat workloads, evaluates
// godo's architectural capacity limits, and drives live HTTP/WebSocket tests.
package sim

import (
	"errors"
	"fmt"
	"math"
	"time"
)

// Tier classifies a chat channel by subscription breadth and message rate.
type Tier int

const (
	// TierMega represents company-wide channels subscribed by ~50% of users
	// (for example, #general and #announcements) with town-hall bursts.
	TierMega Tier = iota
	// TierFirehose represents high-frequency automated or ops channels
	// (alerts, deploys, CI/CD, customer feed) with sustained writes.
	TierFirehose
	// TierActive represents bursty team and project channels with threaded
	// conversations and typing indicators.
	TierActive
	// TierQuiet represents long-tail archival or low-traffic channels that
	// rarely receive messages but may still hold online subscribers.
	TierQuiet
)

// String returns the canonical lowercase tier label.
func (t Tier) String() string {
	switch t {
	case TierMega:
		return "mega"
	case TierFirehose:
		return "firehose"
	case TierActive:
		return "active"
	case TierQuiet:
		return "quiet"
	default:
		return fmt.Sprintf("tier(%d)", int(t))
	}
}

// EventKind identifies a simulated client or bot action.
type EventKind int

const (
	// EventSendMessage submits a durable send_message mutation.
	EventSendMessage EventKind = iota
	// EventTyping emits an ephemeral.broadcast typing indicator.
	EventTyping
	// EventReconnect simulates a client reconnecting and catching up missed events.
	EventReconnect
	// EventReadHistory simulates a user opening a quiet channel to read history.
	EventReadHistory
)

// String returns the canonical lowercase event label.
func (k EventKind) String() string {
	switch k {
	case EventSendMessage:
		return "send_message"
	case EventTyping:
		return "typing"
	case EventReconnect:
		return "reconnect"
	case EventReadHistory:
		return "read_history"
	default:
		return fmt.Sprintf("event(%d)", int(k))
	}
}

// Config configures deterministic enterprise chat traffic generation.
type Config struct {
	Name               string        `json:"name"`
	Users              int           `json:"users"`
	Channels           int           `json:"channels"`
	OnlineFraction     float64       `json:"online_fraction"`
	AvgChannelsPerUser int           `json:"avg_channels_per_user"`
	Duration           time.Duration `json:"duration_ns"`
	Seed               uint64        `json:"seed"`

	MegaChannels       int           `json:"mega_channels"`
	MegaSubscriberFrac float64       `json:"mega_subscriber_frac"`
	MegaBaseMsgPerSec  float64       `json:"mega_base_msg_per_sec"`
	MegaBurstMsgPerSec float64       `json:"mega_burst_msg_per_sec"`
	MegaBurstDuration  time.Duration `json:"mega_burst_duration_ns"`
	MegaBursts         int           `json:"mega_bursts"`

	FirehoseChannels     int     `json:"firehose_channels"`
	FirehoseMsgPerSecMin float64 `json:"firehose_msg_per_sec_min"`
	FirehoseMsgPerSecMax float64 `json:"firehose_msg_per_sec_max"`
	FirehoseSubMin       int     `json:"firehose_sub_min"`
	FirehoseSubMax       int     `json:"firehose_sub_max"`

	ActiveChannelFrac  float64 `json:"active_channel_frac"`
	ActiveMsgPerSecMin float64 `json:"active_msg_per_sec_min"`
	ActiveMsgPerSecMax float64 `json:"active_msg_per_sec_max"`
	ActiveClusterMin   int     `json:"active_cluster_min"`
	ActiveClusterMax   int     `json:"active_cluster_max"`

	QuietMsgPerSecMin float64 `json:"quiet_msg_per_sec_min"`
	QuietMsgPerSecMax float64 `json:"quiet_msg_per_sec_max"`

	TypingRatio                float64 `json:"typing_ratio"`
	ReconnectRatePerUserPerMin float64 `json:"reconnect_rate_per_user_per_min"`
	QuietReadRatePerSec        float64 `json:"quiet_read_rate_per_sec"`
	PayloadBytesMean           int     `json:"payload_bytes_mean"`
	LongPayloadProb            float64 `json:"long_payload_prob"`
	LongPayloadBytes           int     `json:"long_payload_bytes"`
}

// Defaults fills zero-valued optional fields with realistic Slack-like defaults.
func (c *Config) Defaults() {
	if c.Name == "" {
		c.Name = "custom"
	}
	if c.OnlineFraction == 0 {
		c.OnlineFraction = 0.55
	}
	if c.AvgChannelsPerUser == 0 {
		c.AvgChannelsPerUser = 18
	}
	if c.Duration == 0 {
		c.Duration = 60 * time.Second
	}
	if c.Seed == 0 {
		c.Seed = 42
	}
	if c.MegaChannels == 0 && c.Channels > 0 {
		c.MegaChannels = max(2, int(math.Round(0.0005*float64(c.Channels))))
	}
	if c.MegaSubscriberFrac == 0 {
		c.MegaSubscriberFrac = 0.50
	}
	if c.MegaBaseMsgPerSec == 0 {
		c.MegaBaseMsgPerSec = 0.05
	}
	if c.MegaBurstMsgPerSec == 0 {
		c.MegaBurstMsgPerSec = 3.0
	}
	if c.MegaBurstDuration == 0 {
		c.MegaBurstDuration = 15 * time.Second
	}
	if c.MegaBursts == 0 {
		c.MegaBursts = 1
	}
	if c.FirehoseChannels == 0 && c.Channels > 0 {
		c.FirehoseChannels = max(2, int(math.Round(0.0075*float64(c.Channels))))
	}
	if c.FirehoseMsgPerSecMin == 0 {
		c.FirehoseMsgPerSecMin = 4.0
	}
	if c.FirehoseMsgPerSecMax == 0 {
		c.FirehoseMsgPerSecMax = 20.0
	}
	if c.FirehoseSubMin == 0 {
		c.FirehoseSubMin = 50
	}
	if c.FirehoseSubMax == 0 {
		c.FirehoseSubMax = 2000
	}
	if c.ActiveChannelFrac == 0 {
		c.ActiveChannelFrac = 0.14
	}
	if c.ActiveMsgPerSecMin == 0 {
		c.ActiveMsgPerSecMin = 0.08
	}
	if c.ActiveMsgPerSecMax == 0 {
		c.ActiveMsgPerSecMax = 1.2
	}
	if c.ActiveClusterMin == 0 {
		c.ActiveClusterMin = 3
	}
	if c.ActiveClusterMax == 0 {
		c.ActiveClusterMax = 10
	}
	if c.QuietMsgPerSecMin == 0 {
		c.QuietMsgPerSecMin = 0.0005
	}
	if c.QuietMsgPerSecMax == 0 {
		c.QuietMsgPerSecMax = 0.005
	}
	if c.TypingRatio == 0 {
		c.TypingRatio = 0.35
	}
	if c.ReconnectRatePerUserPerMin == 0 {
		c.ReconnectRatePerUserPerMin = 0.08
	}
	if c.PayloadBytesMean == 0 {
		c.PayloadBytesMean = 240
	}
	if c.LongPayloadProb == 0 {
		c.LongPayloadProb = 0.05
	}
	if c.LongPayloadBytes == 0 {
		c.LongPayloadBytes = 4096
	}
}

// Validate checks that configuration bounds produce a coherent simulation.
func (c Config) Validate() error {
	if c.Users < 10 {
		return errors.New("users must be >= 10")
	}
	if c.Channels < 5 {
		return errors.New("channels must be >= 5")
	}
	if c.OnlineFraction <= 0 || c.OnlineFraction > 1 {
		return errors.New("online_fraction must be in (0, 1]")
	}
	if c.AvgChannelsPerUser < 1 {
		return errors.New("avg_channels_per_user must be >= 1")
	}
	if c.Duration <= 0 {
		return errors.New("duration must be > 0")
	}
	if c.MegaChannels < 0 || c.FirehoseChannels < 0 {
		return errors.New("mega_channels and firehose_channels must be >= 0")
	}
	if c.MegaChannels+c.FirehoseChannels >= c.Channels {
		return errors.New("mega_channels + firehose_channels must be < channels")
	}
	if c.MegaSubscriberFrac <= 0 || c.MegaSubscriberFrac > 1 {
		return errors.New("mega_subscriber_frac must be in (0, 1]")
	}
	if c.FirehoseMsgPerSecMin < 0 || c.FirehoseMsgPerSecMax < c.FirehoseMsgPerSecMin {
		return errors.New("invalid firehose message rate bounds")
	}
	if c.ActiveChannelFrac < 0 || c.ActiveChannelFrac >= 1 {
		return errors.New("active_channel_frac must be in [0, 1)")
	}
	if c.ActiveMsgPerSecMin < 0 || c.ActiveMsgPerSecMax < c.ActiveMsgPerSecMin {
		return errors.New("invalid active message rate bounds")
	}
	if c.ActiveClusterMin < 1 || c.ActiveClusterMax < c.ActiveClusterMin {
		return errors.New("invalid active cluster bounds")
	}
	if c.QuietMsgPerSecMin < 0 || c.QuietMsgPerSecMax < c.QuietMsgPerSecMin {
		return errors.New("invalid quiet message rate bounds")
	}
	if c.TypingRatio < 0 || c.TypingRatio > 1 {
		return errors.New("typing_ratio must be in [0, 1]")
	}
	if c.ReconnectRatePerUserPerMin < 0 || c.QuietReadRatePerSec < 0 {
		return errors.New("rates must be >= 0")
	}
	if c.PayloadBytesMean < 16 || c.LongPayloadBytes < c.PayloadBytesMean {
		return errors.New("invalid payload byte sizes")
	}
	if c.LongPayloadProb < 0 || c.LongPayloadProb > 1 {
		return errors.New("long_payload_prob must be in [0, 1]")
	}
	return nil
}

// PresetNames returns the built-in company scale presets in ascending order.
func PresetNames() []string {
	return []string{"small_startup", "mid_company", "large_org", "mega_enterprise"}
}

// Preset returns a calibrated enterprise chat configuration by name.
func Preset(name string) (Config, error) {
	var c Config
	switch name {
	case "small_startup":
		c = Config{
			Name:               "small_startup",
			Users:              1000,
			Channels:           150,
			AvgChannelsPerUser: 12,
			MegaChannels:       2,
			FirehoseChannels:   3,
			Duration:           60 * time.Second,
		}
	case "mid_company":
		c = Config{
			Name:               "mid_company",
			Users:              10000,
			Channels:           1200,
			AvgChannelsPerUser: 18,
			MegaChannels:       3,
			FirehoseChannels:   15,
			Duration:           60 * time.Second,
		}
	case "large_org":
		c = Config{
			Name:               "large_org",
			Users:              50000,
			Channels:           5000,
			AvgChannelsPerUser: 22,
			MegaChannels:       4,
			FirehoseChannels:   40,
			Duration:           60 * time.Second,
		}
	case "mega_enterprise":
		c = Config{
			Name:               "mega_enterprise",
			Users:              100000,
			Channels:           10000,
			AvgChannelsPerUser: 25,
			MegaChannels:       5,
			FirehoseChannels:   75,
			Duration:           60 * time.Second,
		}
	default:
		return Config{}, fmt.Errorf("unknown preset %q (expected one of %v)", name, PresetNames())
	}
	c.Defaults()
	return c, nil
}
