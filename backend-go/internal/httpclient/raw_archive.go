package httpclient

import (
	"io"
	"net/http"

	"github.com/BenedictKing/ccx/internal/rawarchive"
)

func roundTripArchived(next http.RoundTripper, req *http.Request, archive *rawarchive.Session) (*http.Response, error) {
	attempt := rawarchive.Attempt(req.Context())
	if attempt == "" {
		attempt = archive.NewID()
	}
	transport := archive.NewID()
	tx := archive.Stream(rawarchive.StreamInfo{Boundary: rawarchive.UpstreamRequest, AttemptID: attempt, TransportID: transport, Encoding: req.Header.Get("Content-Encoding")})
	if req.Body == nil || req.Body == http.NoBody {
		tx.Finish("no_body", 0)
	} else if tx != nil {
		defer tx.HoldPublication()()
		// Copy only the request struct. Preserve the original GetBody for redirects
		// and explicit direct->proxy replay in the owning client.
		copyReq := *req
		copyReq.Body = rawarchive.ObserveBody(req.Body, tx, 0)
		if replay := req.GetBody; replay != nil {
			copyReq.GetBody = func() (io.ReadCloser, error) { tx.MarkOpaqueRetry(); return replay() }
		}
		req = &copyReq
	}
	resp, err := next.RoundTrip(req)
	info := rawarchive.StreamInfo{Boundary: rawarchive.UpstreamResponse, AttemptID: attempt, TransportID: transport}
	if resp == nil {
		archive.Stream(info).Finish("no_response", 0)
		return resp, err
	}
	info.Encoding = resp.Header.Get("Content-Encoding")
	info.AutoUncompressed = resp.Uncompressed
	rx := archive.Stream(info)
	if resp.Body == nil || resp.Body == http.NoBody {
		rx.Finish("no_body", resp.StatusCode)
	} else if rx != nil {
		resp.Body = rawarchive.ObserveBody(resp.Body, rx, resp.StatusCode)
	}
	return resp, err
}
