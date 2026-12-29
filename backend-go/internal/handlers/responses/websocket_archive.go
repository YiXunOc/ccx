package responses

import (
	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/observability"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/gorilla/websocket"
)

const responsesWebSocketArchiveProtocol = "responses.websocket"

// One logical capture per application message and the response(s) it triggers.
// The bridge forwards the context to HTTP transport but does not record its
// internal request/response as client traffic.
type archivedResponsesSocket struct {
	*websocket.Conn
	collection *logger.RequestLogCollection
	sink       *logger.FailedRequestLog
	archive    *rawarchive.Session
	sequence   uint64
}

func (c *archivedResponsesSocket) readMessage() (int, []byte, error) {
	kind, p, err := c.Conn.ReadMessage()
	c.archive = nil
	c.sequence = 0
	c.sink = nil
	if err == nil && c.collection != nil {
		capture := c.collection.Capture()
		c.sink = capture.Sink
		if capture.Archive.Matches(responsesWebSocketArchiveProtocol) {
			c.archive = capture.Archive.Start(observability.NewCorrelationID(), responsesWebSocketArchiveProtocol)
			c.sequence++
			c.archive.Message(rawarchive.StreamInfo{Boundary: rawarchive.ClientRequest}, kind, c.sequence, p, "message_read")
		}
	}
	return kind, p, err
}

func (c *archivedResponsesSocket) WriteMessage(kind int, p []byte) error {
	err := c.Conn.WriteMessage(kind, p)
	if c.archive != nil {
		c.sequence++
		info := rawarchive.StreamInfo{Boundary: rawarchive.ClientResponse}
		if err == nil {
			c.archive.Message(info, kind, c.sequence, p, "message_written")
		} else {
			// Gorilla returns no byte count on failed message writes.
			c.archive.UnobservableMessage(info, kind, c.sequence, "message_write_error")
		}
	}
	return err
}
