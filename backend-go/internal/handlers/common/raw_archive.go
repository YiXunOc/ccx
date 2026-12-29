package common

import (
	"io"
	"net/http"

	"github.com/BenedictKing/ccx/internal/logger"
	"github.com/BenedictKing/ccx/internal/middleware"
	"github.com/BenedictKing/ccx/internal/rawarchive"
	"github.com/gin-gonic/gin"
)

// WithRequestLogCollection snapshots both writers once for a new HTTP request.
func WithRequestLogCollection(collection *logger.RequestLogCollection, limit int, protocol string, next gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		capture := collection.Capture()
		if capture.Sink == nil {
			next(c)
			return
		}
		WithRawArchive(capture.Archive, protocol, WithRequestLog(func() *logger.FailedRequestLog { return capture.Sink }, limit, protocol, next))(c)
	}
}

func WithRawArchive(store *rawarchive.Store, protocol string, next gin.HandlerFunc) gin.HandlerFunc {
	if !store.Matches(protocol) {
		return next
	}
	return func(c *gin.Context) {
		var request *rawarchive.Body
		var output *rawArchiveWriter
		middleware.OnProxyAuthenticated(c, func() {
			if output != nil || rawarchive.FromContext(c.Request.Context()) != nil {
				return
			}
			id := EnsureRequestCorrelation(c)
			session := store.Start(id, protocol)
			c.Request = c.Request.WithContext(rawarchive.WithSession(c.Request.Context(), session))
			if index := failedRequestFromGin(c); index != nil {
				index.rawIndex = true
			}
			ingress := session.Stream(rawarchive.StreamInfo{Boundary: rawarchive.ClientRequest, Encoding: c.GetHeader("Content-Encoding")})
			if c.Request.Body == nil || c.Request.Body == http.NoBody {
				ingress.Finish("no_body", 0)
			} else {
				if ingress != nil {
					request = rawarchive.ObserveBody(c.Request.Body, ingress, 0)
				}
				if request != nil {
					c.Request.Body = request
				}
			}
			if stream := session.Stream(rawarchive.StreamInfo{Boundary: rawarchive.ClientResponse}); stream != nil {
				output = &rawArchiveWriter{ResponseWriter: c.Writer, stream: stream}
				c.Writer = output
			}
		})
		defer func() {
			if request != nil {
				request.Finish()
			}
			if output != nil {
				terminal, status := "finished", output.Status()
				if value := recover(); value != nil {
					if !output.Written() {
						status = http.StatusInternalServerError
					}
					output.stream.Finish("handler_panic", status)
					panic(value)
				}
				if output.writeFailed {
					terminal = "write_error"
				} else if c.Request.Context().Err() != nil {
					terminal = "context_done"
				}
				output.stream.Finish(terminal, status)
			}
		}()
		next(c)
	}
}

type rawArchiveWriter struct {
	gin.ResponseWriter
	stream      *rawarchive.Stream
	writeFailed bool
}

func (w *rawArchiveWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *rawArchiveWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.stream.Append(p[:n])
	if err != nil || n != len(p) {
		w.writeFailed = true
	}
	return n, err
}
func (w *rawArchiveWriter) WriteString(s string) (int, error) {
	n, err := w.ResponseWriter.WriteString(s)
	w.stream.AppendString(s[:n])
	if err != nil || n != len(s) {
		w.writeFailed = true
	}
	return n, err
}

// Route io.Copy through Write so the accepted byte count is observed too.
func (w *rawArchiveWriter) ReadFrom(src io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{w}, src)
}
