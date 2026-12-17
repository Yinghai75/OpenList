package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/net"
)

var errReadIdle = errors.New("download idle timeout")

// Only time upstream waits. A blocked destination or a local rate limiter
// must not invalidate a healthy range request.
type idleBody struct {
	io.ReadCloser
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timeout time.Duration
}

func (b *idleBody) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	timer := time.AfterFunc(b.timeout, func() { b.cancel(errReadIdle) })
	defer timer.Stop()
	for {
		n, err := b.ReadCloser.Read(p)
		if n > 0 {
			return n, err
		}
		if cause := context.Cause(b.ctx); cause != nil {
			return 0, cause
		}
		if err != nil {
			return 0, err
		}
	}
}

func (b *idleBody) Close() error {
	b.cancel(nil)
	return b.ReadCloser.Close()
}

// The existing chunk and stream readers keep the byte offset on body
// errors. Before response headers arrive there is no offset to advance.
func requestRange(ctx context.Context, p *net.HttpRequestParams, idle time.Duration) (*http.Response, error) {
	if idle <= 0 {
		return net.DefaultHttpRequestFunc(ctx, p)
	}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		child, cancel := context.WithCancelCause(ctx)
		timer := time.AfterFunc(idle, func() { cancel(errReadIdle) })
		resp, err := net.DefaultHttpRequestFunc(child, p)
		if !timer.Stop() {
			cancel(errReadIdle)
			if resp != nil {
				_ = resp.Body.Close()
			}
			if attempt < net.DefaultPartBodyMaxRetries && ctx.Err() == nil {
				continue
			}
			return nil, context.Cause(child)
		}
		if err != nil {
			cancel(nil)
			return nil, err
		}
		want := fmt.Sprintf("bytes %d-%d/%d", p.Range.Start, p.Range.Start+p.Range.Length-1, p.Size)
		whole := p.Range.Start == 0 && p.Range.Length == p.Size
		if !(resp.StatusCode == http.StatusPartialContent && resp.Header.Get("Content-Range") == want ||
			whole && resp.StatusCode == http.StatusOK && resp.ContentLength == p.Size) {
			cancel(nil)
			_ = resp.Body.Close()
			return nil, errors.New("download returned unexpected byte range")
		}
		resp.Body = &idleBody{ReadCloser: resp.Body, ctx: child, cancel: cancel, timeout: idle}
		return resp, nil
	}
}
