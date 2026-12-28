package actor

import (
	"errors"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/encoding/protojson"
)

type socket struct {
	conn  *websocket.Conn
	key   Key
	first bool
}

func (s *socket) Recv() (*Frame, error) {
	kind, raw, err := s.conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	f := new(Frame)
	if kind != websocket.TextMessage || protojson.Unmarshal(raw, f) != nil {
		return nil, ErrInvalid
	}
	if s.first {
		s.first = false
		if f.Namespace != "" && f.Namespace != s.key.Namespace || f.ActorId != "" && f.ActorId != s.key.ID {
			return nil, ErrInvalid
		}
		f.Namespace, f.ActorId = s.key.Namespace, s.key.ID
	}
	return f, nil
}

func (s *socket) Send(f *Frame) error {
	buf, err := protojson.Marshal(f)
	if err != nil {
		return err
	}
	return s.conn.WriteMessage(websocket.TextMessage, buf)
}

func (s Server) websocket(w http.ResponseWriter, r *http.Request) {
	key := Key{r.PathValue("namespace"), r.PathValue("actor_id")}
	ctx := s.Manager.tel.Extract(r.Context(), r.Header)
	ctx, err := s.authenticate(ctx, func() Credentials { return httpCredentials(r) })
	if err == nil {
		err = s.authorize(ctx, Operation{Transport: TransportWebSocket, Action: ActionConnect, Namespace: key.Namespace, ActorID: key.ID})
	}
	if err != nil {
		writeError(w, err)
		return
	}
	var upgrade websocket.Upgrader // same-origin check by default
	c, err := upgrade.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer c.Close()
	c.SetReadLimit(2 * maxFrame)
	wire := &socket{c, key, true}
	err = s.serveStream(ctx, wire, TransportWebSocket, key)
	code := websocket.CloseServiceRestart
	if errors.Is(err, ErrInvalid) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrForbidden) {
		code = websocket.ClosePolicyViolation
	} else if errors.Is(err, ErrOverloaded) {
		code = websocket.CloseTryAgainLater
	}
	c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(time.Second))
}
