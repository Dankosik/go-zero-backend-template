package probe

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/cenkalti/backoff/v7"
)

const Marker = "smoke-sensitive-probe"

type HTTPResult struct {
	Status int
	Header http.Header
	Media  string
	Body   jsontext.Value
	Err    error
}

var client = http.Client{
	Timeout:       3 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func Mark(req *http.Request) {
	req.Header.Set("Authorization", "Bearer "+Marker)
	req.Header.Set("Cookie", "session="+Marker)
}

func Get(ctx context.Context, url string, limit int64) HTTPResult {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return HTTPResult{Err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	Mark(req)
	return Send(req, limit)
}

func Send(req *http.Request, limit int64) HTTPResult {
	return SendWith(&client, req, limit)
}

func SendWith(client *http.Client, req *http.Request, limit int64) HTTPResult {
	res, err := client.Do(req)
	if err != nil {
		return HTTPResult{Err: err}
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	err = errors.Join(err, res.Body.Close())
	if int64(len(data)) > limit || bytes.Contains(data, []byte(Marker)) || strings.Contains(fmt.Sprint(res.Header, res.Trailer), Marker) {
		return HTTPResult{Status: res.StatusCode, Err: errors.New("oversized response or sensitive marker disclosed")}
	}
	if err != nil {
		return HTTPResult{Status: res.StatusCode, Err: err}
	}
	contentType, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	return HTTPResult{Status: res.StatusCode, Header: res.Header, Media: contentType, Body: data}
}

func WaitReady(ctx context.Context, address string, want int, limit int64) HTTPResult {
	pending := errors.New("service not ready")
	r, err := backoff.Retry(ctx, func() (HTTPResult, error) {
		r := Get(ctx, address+"/readyz", limit)
		if r.Status != 0 && r.Err != nil {
			return r, backoff.Permanent(r.Err)
		}
		if r.Status == want || r.Status >= 300 && r.Status < 400 {
			return r, nil
		}
		if err := ctx.Err(); err != nil {
			return r, backoff.Permanent(err)
		}
		return r, pending
	}, backoff.WithBackOff(backoff.NewConstantBackOff(10*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		r.Err = err
	}
	return r
}
