package sim

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/viethoangcr/go-durable-objects/actor"
)

// ChatroomDefinition returns the exact Beacon chatroom actor definition used by
// cmd/godo/examples.go so live simulations match production behavior.
func ChatroomDefinition() actor.Definition {
	send := actor.Method{Retryable: true, Handle: func(ctx context.Context, t *actor.Turn, req *actor.Request) (*actor.Response, error) {
		if len(req.Payload) == 0 {
			return nil, actor.ErrInvalid
		}
		seq, err := t.EmitBroadcast(ctx, "", "message.created", req.Payload)
		if err != nil {
			return nil, err
		}
		if _, err := t.SQL.ExecContext(ctx, "INSERT INTO messages VALUES(?,?)", seq, req.Payload); err != nil {
			return nil, err
		}
		return &actor.Response{Payload: []byte(strconv.FormatUint(seq, 10))}, nil
	}}
	return actor.Definition{
		Migrations: []string{"CREATE TABLE messages(seq INTEGER PRIMARY KEY, body BLOB NOT NULL)"},
		Methods:    map[string]actor.Method{"send_message": send},
		Streams:    &actor.StreamConfig{},
	}
}

// LiveConfig configures live HTTP/WebSocket execution of a generated Workload.
type LiveConfig struct {
	TargetURL        string
	ConnModel        ConnModel
	GatewayCount     int
	MaxDirectStreams int
	MaxChannels      int
	TimeScale        float64
	SendConcurrency  int
	Prefix           string
	RequestTimeout   time.Duration
}

// LatencySummary reports nearest-rank percentiles in milliseconds.
type LatencySummary struct {
	Count int     `json:"count"`
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	P99MS float64 `json:"p99_ms"`
	MaxMS float64 `json:"max_ms"`
}

// TierLiveStats aggregates observed live metrics for a single channel tier.
type TierLiveStats struct {
	SendOK             int64          `json:"send_ok"`
	Send429            int64          `json:"send_429"`
	Send503            int64          `json:"send_503"`
	SendErrors         int64          `json:"send_errors"`
	Deliveries         int64          `json:"deliveries"`
	ExpectedDeliveries int64          `json:"expected_deliveries"`
	SendLatency        LatencySummary `json:"send_latency"`
	FanoutLatency      LatencySummary `json:"fanout_latency"`
}

// LiveResult reports empirical results from RunLive.
type LiveResult struct {
	WorkloadName          string                   `json:"workload_name"`
	ConnModel             string                   `json:"conn_model"`
	ElapsedSec            float64                  `json:"elapsed_sec"`
	ChannelsActive        int                      `json:"channels_active"`
	Gateways              int                      `json:"gateways"`
	StreamsAttempted      int64                    `json:"streams_attempted"`
	StreamsConnected      int64                    `json:"streams_connected"`
	StreamsRejected1013   int64                    `json:"streams_rejected_1013"`
	StreamsRejectedOther  int64                    `json:"streams_rejected_other"`
	StreamsDisconnected   int64                    `json:"streams_disconnected"`
	SendOK                int64                    `json:"send_ok"`
	Send429               int64                    `json:"send_429"`
	Send503               int64                    `json:"send_503"`
	SendErrors            int64                    `json:"send_errors"`
	TypingSent            int64                    `json:"typing_sent"`
	ReconnectsDone        int64                    `json:"reconnects_done"`
	ReconnectErrors       int64                    `json:"reconnect_errors"`
	HistoryReadsOK        int64                    `json:"history_reads_ok"`
	HistoryReadErrors     int64                    `json:"history_read_errors"`
	DeliveriesObserved    int64                    `json:"deliveries_observed"`
	ExpectedDeliveries    int64                    `json:"expected_deliveries"`
	VirtualUserDeliveries int64                    `json:"virtual_user_deliveries"`
	OrderViolations       int64                    `json:"order_violations"`
	DuplicateEvents       int64                    `json:"duplicate_events"`
	SendLatency           LatencySummary           `json:"send_latency"`
	FanoutLatency         LatencySummary           `json:"fanout_latency"`
	ByTier                map[string]TierLiveStats `json:"by_tier"`
}

type wsFrame struct {
	Type           string   `json:"type"`
	AfterSeq       string   `json:"afterSeq,omitempty"`
	HeadSeq        string   `json:"headSeq,omitempty"`
	Seq            string   `json:"seq,omitempty"`
	Tag            string   `json:"tag,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	Payload        string   `json:"payload,omitempty"`
	Method         string   `json:"method,omitempty"`
	IdempotencyKey string   `json:"idempotencyKey,omitempty"`
}

type simPayload struct {
	Client string `json:"client"`
	Name   string `json:"name"`
	Text   string `json:"text"`
	SentNS int64  `json:"sent_ns"`
	ChIdx  int    `json:"ch"`
}

type liveRecorder struct {
	mu            sync.Mutex
	sendLats      []float64
	fanoutLats    []float64
	tierSend      map[Tier][]float64
	tierFanout    map[Tier][]float64
	tierSendOK    map[Tier]int64
	tierSend429   map[Tier]int64
	tierSend503   map[Tier]int64
	tierSendErr   map[Tier]int64
	tierDeliv     map[Tier]int64
	tierExpected  map[Tier]int64
	seenByStream  map[string]map[uint64]bool
	cursorByKey   map[string]uint64
	orderViol     atomic.Int64
	dupEvents     atomic.Int64
	deliveries    atomic.Int64
	virtualDeliv  atomic.Int64
	expectedDeliv atomic.Int64
}

func newLiveRecorder() *liveRecorder {
	return &liveRecorder{
		tierSend:     make(map[Tier][]float64),
		tierFanout:   make(map[Tier][]float64),
		tierSendOK:   make(map[Tier]int64),
		tierSend429:  make(map[Tier]int64),
		tierSend503:  make(map[Tier]int64),
		tierSendErr:  make(map[Tier]int64),
		tierDeliv:    make(map[Tier]int64),
		tierExpected: make(map[Tier]int64),
		seenByStream: make(map[string]map[uint64]bool),
		cursorByKey:  make(map[string]uint64),
	}
}

func summarizeLats(samples []float64) LatencySummary {
	if len(samples) == 0 {
		return LatencySummary{}
	}
	cp := make([]float64, len(samples))
	copy(cp, samples)
	sort.Float64s(cp)
	pick := func(p float64) float64 {
		idx := max(0, min(len(cp)-1, int(math.Ceil(p*float64(len(cp))))-1))
		return math.Round(cp[idx]*100) / 100
	}
	return LatencySummary{
		Count: len(cp),
		P50MS: pick(0.50),
		P95MS: pick(0.95),
		P99MS: pick(0.99),
		MaxMS: pick(1.00),
	}
}

type streamHandle struct {
	mu      sync.Mutex
	conn    *websocket.Conn
	roomID  string
	tier    Tier
	gwID    int
	cursor  uint64
	closed  atomic.Bool
	ready   chan error
	done    chan struct{}
	key     string
	gwShare int64
}

func (sh *streamHandle) sendJSON(v any) error {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.conn == nil || sh.closed.Load() {
		return errors.New("stream closed")
	}
	_ = sh.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return sh.conn.WriteJSON(v)
}

func (sh *streamHandle) close() {
	if sh.closed.Swap(true) {
		return
	}
	sh.mu.Lock()
	c := sh.conn
	sh.mu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

func wsURLFor(baseURL, room string) (string, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/") + "/v1/actors/chatroom/" + url.PathEscape(room) + "/ws")
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	return u.String(), nil
}

func originFor(baseURL string) string {
	u, err := url.Parse(baseURL)
	if err != nil {
		return baseURL
	}
	return u.Scheme + "://" + u.Host
}

func makePayload(chIdx, targetBytes int) []byte {
	base := simPayload{
		Client: "chatsim",
		Name:   "SimBot",
		Text:   "",
		SentNS: time.Now().UnixNano(),
		ChIdx:  chIdx,
	}
	raw, _ := json.Marshal(base)
	pad := max(0, targetBytes-len(raw))
	if pad > 0 {
		base.Text = strings.Repeat("x", pad)
		raw, _ = json.Marshal(base)
	}
	return raw
}

// RunLive executes w against a live godo or chat-upstream HTTP/WebSocket target.
func RunLive(ctx context.Context, w *Workload, cfg LiveConfig) (*LiveResult, error) {
	if cfg.TargetURL == "" {
		return nil, errors.New("TargetURL is required")
	}
	if cfg.TimeScale <= 0 {
		cfg.TimeScale = 1.0
	}
	if cfg.SendConcurrency <= 0 {
		cfg.SendConcurrency = 64
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.Prefix == "" {
		cfg.Prefix = fmt.Sprintf("sim-%d", time.Now().UnixNano()%100000)
	}
	if cfg.ConnModel == ConnGatewayMux && cfg.GatewayCount <= 0 {
		cfg.GatewayCount = 2
	}
	if cfg.ConnModel == ConnDirectPerRoom && cfg.MaxDirectStreams <= 0 {
		cfg.MaxDirectStreams = 512
	}

	target := strings.TrimRight(cfg.TargetURL, "/")
	origin := originFor(target)
	dialer := websocket.Dialer{HandshakeTimeout: cfg.RequestTimeout}
	httpClient := &http.Client{
		Timeout: cfg.RequestTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        max(256, cfg.SendConcurrency*2),
			MaxIdleConnsPerHost: max(256, cfg.SendConcurrency*2),
			IdleConnTimeout:     60 * time.Second,
			DisableCompression:  true,
		},
	}
	defer httpClient.CloseIdleConnections()

	// Determine active channels slice (optional cap for smaller single-pod runs).
	activeIdx := make([]int, 0, len(w.Channels))
	for i := range w.Channels {
		if cfg.MaxChannels > 0 && len(activeIdx) >= cfg.MaxChannels {
			break
		}
		activeIdx = append(activeIdx, i)
	}
	allowed := make(map[int]bool, len(activeIdx))
	for _, idx := range activeIdx {
		allowed[idx] = true
	}

	res := &LiveResult{
		WorkloadName:   w.Config.Name,
		ConnModel:      cfg.ConnModel.String(),
		ChannelsActive: len(activeIdx),
		Gateways:       cfg.GatewayCount,
		ByTier:         make(map[string]TierLiveStats),
	}
	rec := newLiveRecorder()
	var (
		attempted atomic.Int64
		connected atomic.Int64
		rej1013   atomic.Int64
		rejOther  atomic.Int64
		disconn   atomic.Int64
		sendOK    atomic.Int64
		send429   atomic.Int64
		send503   atomic.Int64
		sendErr   atomic.Int64
		typingCnt atomic.Int64
		reconnOK  atomic.Int64
		reconnErr atomic.Int64
		histOK    atomic.Int64
		histErr   atomic.Int64
	)

	var wg sync.WaitGroup
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var (
		streamsMu  sync.Mutex
		byChannel  = make(map[int][]*streamHandle)
		allStreams []*streamHandle
	)

	openStream := func(chIdx, gwID int, afterSeq uint64, gwShare int64) (*streamHandle, error) {
		ch := w.Channels[chIdx]
		roomID := cfg.Prefix + "-" + ch.ID
		wsURL, err := wsURLFor(target, roomID)
		if err != nil {
			return nil, err
		}
		attempted.Add(1)
		hdr := http.Header{"Origin": []string{origin}}
		conn, _, err := dialer.DialContext(runCtx, wsURL, hdr)
		if err != nil {
			rejOther.Add(1)
			return nil, err
		}
		key := fmt.Sprintf("%d:%d", gwID, chIdx)
		sh := &streamHandle{
			conn:    conn,
			roomID:  roomID,
			tier:    ch.Tier,
			gwID:    gwID,
			cursor:  afterSeq,
			ready:   make(chan error, 1),
			done:    make(chan struct{}),
			key:     key,
			gwShare: gwShare,
		}
		if err := sh.sendJSON(wsFrame{
			Type:     "subscribe",
			AfterSeq: strconv.FormatUint(afterSeq, 10),
			Tags:     []string{"online"},
		}); err != nil {
			sh.close()
			rejOther.Add(1)
			return nil, err
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(sh.done)
			defer sh.close()
			first := true
			for {
				_, raw, rerr := conn.ReadMessage()
				if rerr != nil {
					if first {
						var ce *websocket.CloseError
						if errors.As(rerr, &ce) && ce.Code == websocket.CloseTryAgainLater {
							rej1013.Add(1)
						} else {
							rejOther.Add(1)
						}
						sh.ready <- rerr
					} else if !sh.closed.Load() && runCtx.Err() == nil {
						disconn.Add(1)
					}
					return
				}
				var f wsFrame
				if json.Unmarshal(raw, &f) != nil {
					continue
				}
				if first {
					first = false
					if f.Type != "subscribed" {
						rejOther.Add(1)
						sh.ready <- fmt.Errorf("unexpected first frame %q", f.Type)
						return
					}
					connected.Add(1)
					sh.ready <- nil
					continue
				}
				if f.Type != "message.created" || f.Seq == "" {
					continue
				}
				seq, perr := strconv.ParseUint(f.Seq, 10, 64)
				if perr != nil || seq == 0 {
					continue
				}
				rec.mu.Lock()
				seen := rec.seenByStream[sh.key]
				if seen == nil {
					seen = make(map[uint64]bool)
					rec.seenByStream[sh.key] = seen
				}
				if seen[seq] {
					rec.dupEvents.Add(1)
					rec.mu.Unlock()
					continue
				}
				prev := rec.cursorByKey[sh.key]
				if prev > 0 && seq != prev+1 {
					rec.orderViol.Add(1)
				}
				if seq > prev {
					rec.cursorByKey[sh.key] = seq
					sh.cursor = seq
				}
				seen[seq] = true
				if sh.gwShare <= 0 {
					// Short-lived history read probe; do not inflate subscriber deliveries.
					rec.mu.Unlock()
					continue
				}
				rec.deliveries.Add(1)
				rec.virtualDeliv.Add(sh.gwShare)
				rec.tierDeliv[sh.tier]++
				if f.Payload != "" {
					if decoded, derr := base64.StdEncoding.DecodeString(f.Payload); derr == nil {
						var p simPayload
						if json.Unmarshal(decoded, &p) == nil && p.SentNS > 0 {
							ms := float64(time.Now().UnixNano()-p.SentNS) / float64(time.Millisecond)
							if ms >= 0 && ms < 60000 {
								rec.fanoutLats = append(rec.fanoutLats, ms)
								rec.tierFanout[sh.tier] = append(rec.tierFanout[sh.tier], ms)
							}
						}
					}
				}
				rec.mu.Unlock()
			}
		}()

		select {
		case err := <-sh.ready:
			if err != nil {
				sh.close()
				return nil, err
			}
			return sh, nil
		case <-runCtx.Done():
			sh.close()
			return nil, runCtx.Err()
		}
	}

	start := time.Now()
	if cfg.ConnModel == ConnDirectPerRoom {
		// Connect direct subscriber sockets proportionally (prioritizing mega channel #0).
		dialSem := make(chan struct{}, min(32, max(4, cfg.SendConcurrency)))
		var dialWG sync.WaitGroup
		remaining := cfg.MaxDirectStreams
		for _, chIdx := range activeIdx {
			if remaining <= 0 {
				break
			}
			ch := w.Channels[chIdx]
			want := min(remaining, max(1, ch.OnlineSubscribers))
			if ch.Tier == TierMega && chIdx == 0 {
				want = min(remaining, ch.OnlineSubscribers)
			} else if len(activeIdx) > 1 {
				want = min(remaining, max(1, min(ch.OnlineSubscribers, 8)))
			}
			remaining -= want
			for s := range want {
				dialWG.Add(1)
				dialSem <- struct{}{}
				go func(cIdx, subID int) {
					defer dialWG.Done()
					defer func() { <-dialSem }()
					sh, err := openStream(cIdx, subID, 0, 1)
					if err != nil {
						return
					}
					streamsMu.Lock()
					byChannel[cIdx] = append(byChannel[cIdx], sh)
					allStreams = append(allStreams, sh)
					streamsMu.Unlock()
				}(chIdx, s)
			}
		}
		dialWG.Wait()
	} else {
		// Gateway multiplexing: 1 stream per (gateway pod, active channel).
		dialSem := make(chan struct{}, min(32, max(4, cfg.SendConcurrency)))
		var dialWG sync.WaitGroup
		for _, chIdx := range activeIdx {
			ch := w.Channels[chIdx]
			if ch.OnlineSubscribers <= 0 {
				continue
			}
			gws := min(cfg.GatewayCount, ch.OnlineSubscribers)
			share := int64(max(1, int(math.Round(float64(ch.OnlineSubscribers)/float64(gws)))))
			for gw := range gws {
				dialWG.Add(1)
				dialSem <- struct{}{}
				go func(cIdx, gwID int, gwShare int64) {
					defer dialWG.Done()
					defer func() { <-dialSem }()
					sh, err := openStream(cIdx, gwID, 0, gwShare)
					if err != nil {
						return
					}
					streamsMu.Lock()
					byChannel[cIdx] = append(byChannel[cIdx], sh)
					allStreams = append(allStreams, sh)
					streamsMu.Unlock()
				}(chIdx, gw, share)
			}
		}
		dialWG.Wait()
	}

	// Replay generated events according to TimeScale.
	sendSem := make(chan struct{}, cfg.SendConcurrency)
	var eventWG sync.WaitGroup
	replayStart := time.Now()
	var seqID atomic.Uint64

	for _, ev := range w.Events {
		if runCtx.Err() != nil {
			break
		}
		if !allowed[ev.ChannelIdx] {
			continue
		}
		due := replayStart.Add(time.Duration(float64(ev.At) / cfg.TimeScale))
		if wait := time.Until(due); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-runCtx.Done():
				timer.Stop()
				goto drain
			case <-timer.C:
			}
		}
		ch := w.Channels[ev.ChannelIdx]
		switch ev.Kind {
		case EventSendMessage:
			id := seqID.Add(1)
			sendSem <- struct{}{}
			eventWG.Add(1)
			go func(ev Event, ch ChannelSpec, reqID uint64) {
				defer eventWG.Done()
				defer func() { <-sendSem }()
				roomID := cfg.Prefix + "-" + ch.ID
				postURL := target + "/v1/actors/chatroom/" + url.PathEscape(roomID) + "/send_message"
				body := makePayload(ev.ChannelIdx, ev.PayloadBytes)
				req, err := http.NewRequestWithContext(runCtx, http.MethodPost, postURL, bytes.NewReader(body))
				if err != nil {
					sendErr.Add(1)
					return
				}
				req.Header.Set("Content-Type", "application/octet-stream")
				req.Header.Set("Idempotency-Key", fmt.Sprintf("%s-%d", cfg.Prefix, reqID))
				t0 := time.Now()
				resp, err := httpClient.Do(req)
				ms := float64(time.Since(t0).Microseconds()) / 1000.0
				if err != nil {
					sendErr.Add(1)
					rec.mu.Lock()
					rec.tierSendErr[ch.Tier]++
					rec.mu.Unlock()
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()

				rec.mu.Lock()
				rec.sendLats = append(rec.sendLats, ms)
				rec.tierSend[ch.Tier] = append(rec.tierSend[ch.Tier], ms)
				switch resp.StatusCode {
				case http.StatusOK:
					sendOK.Add(1)
					rec.tierSendOK[ch.Tier]++
					streamsMu.Lock()
					exp := int64(len(byChannel[ev.ChannelIdx]))
					streamsMu.Unlock()
					rec.expectedDeliv.Add(exp)
					rec.tierExpected[ch.Tier] += exp
				case http.StatusTooManyRequests:
					send429.Add(1)
					rec.tierSend429[ch.Tier]++
				case http.StatusServiceUnavailable:
					send503.Add(1)
					rec.tierSend503[ch.Tier]++
				default:
					sendErr.Add(1)
					rec.tierSendErr[ch.Tier]++
				}
				rec.mu.Unlock()
			}(ev, ch, id)

		case EventTyping:
			streamsMu.Lock()
			list := byChannel[ev.ChannelIdx]
			var pick *streamHandle
			if len(list) > 0 {
				pick = list[0]
			}
			streamsMu.Unlock()
			if pick != nil {
				_ = pick.sendJSON(wsFrame{
					Type:    "ephemeral.broadcast",
					Tag:     "online",
					Payload: base64.StdEncoding.EncodeToString([]byte("typing")),
				})
				typingCnt.Add(1)
			}

		case EventReconnect:
			if cfg.ConnModel != ConnGatewayMux {
				continue
			}
			streamsMu.Lock()
			list := byChannel[ev.ChannelIdx]
			var targetSH *streamHandle
			if len(list) > 0 {
				targetSH = list[0]
			}
			streamsMu.Unlock()
			if targetSH != nil && !targetSH.closed.Load() {
				eventWG.Add(1)
				go func(chIdx int, old *streamHandle) {
					defer eventWG.Done()
					old.close()
					<-old.done
					rec.mu.Lock()
					after := rec.cursorByKey[old.key]
					rec.mu.Unlock()
					next, err := openStream(chIdx, old.gwID, after, old.gwShare)
					if err != nil {
						reconnErr.Add(1)
						return
					}
					streamsMu.Lock()
					cur := byChannel[chIdx]
					for i, item := range cur {
						if item == old {
							cur[i] = next
							break
						}
					}
					allStreams = append(allStreams, next)
					streamsMu.Unlock()
					reconnOK.Add(1)
				}(ev.ChannelIdx, targetSH)
			}

		case EventReadHistory:
			sendSem <- struct{}{}
			eventWG.Add(1)
			go func(chIdx int) {
				defer eventWG.Done()
				defer func() { <-sendSem }()
				sh, err := openStream(chIdx, 9000+int(seqID.Add(1)%1000), 0, 0)
				if err != nil {
					histErr.Add(1)
					return
				}
				sh.close()
				histOK.Add(1)
			}(ev.ChannelIdx)
		}
	}

drain:
	eventWG.Wait()
	// Allow brief grace window for in-flight broadcast frames to arrive.
	deadline := time.Now().Add(min(2*time.Second, cfg.RequestTimeout))
	for time.Now().Before(deadline) {
		if rec.deliveries.Load() >= rec.expectedDeliv.Load() {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancelRun()
	streamsMu.Lock()
	for _, sh := range allStreams {
		sh.close()
	}
	streamsMu.Unlock()
	wg.Wait()

	res.ElapsedSec = math.Round(time.Since(start).Seconds()*100) / 100
	res.StreamsAttempted = attempted.Load()
	res.StreamsConnected = connected.Load()
	res.StreamsRejected1013 = rej1013.Load()
	res.StreamsRejectedOther = rejOther.Load()
	res.StreamsDisconnected = disconn.Load()
	res.SendOK = sendOK.Load()
	res.Send429 = send429.Load()
	res.Send503 = send503.Load()
	res.SendErrors = sendErr.Load()
	res.TypingSent = typingCnt.Load()
	res.ReconnectsDone = reconnOK.Load()
	res.ReconnectErrors = reconnErr.Load()
	res.HistoryReadsOK = histOK.Load()
	res.HistoryReadErrors = histErr.Load()
	res.DeliveriesObserved = rec.deliveries.Load()
	res.ExpectedDeliveries = rec.expectedDeliv.Load()
	res.VirtualUserDeliveries = rec.virtualDeliv.Load()
	res.OrderViolations = rec.orderViol.Load()
	res.DuplicateEvents = rec.dupEvents.Load()

	rec.mu.Lock()
	res.SendLatency = summarizeLats(rec.sendLats)
	res.FanoutLatency = summarizeLats(rec.fanoutLats)
	for _, tier := range []Tier{TierMega, TierFirehose, TierActive, TierQuiet} {
		res.ByTier[tier.String()] = TierLiveStats{
			SendOK:             rec.tierSendOK[tier],
			Send429:            rec.tierSend429[tier],
			Send503:            rec.tierSend503[tier],
			SendErrors:         rec.tierSendErr[tier],
			Deliveries:         rec.tierDeliv[tier],
			ExpectedDeliveries: rec.tierExpected[tier],
			SendLatency:        summarizeLats(rec.tierSend[tier]),
			FanoutLatency:      summarizeLats(rec.tierFanout[tier]),
		}
	}
	rec.mu.Unlock()
	return res, nil
}
