package stream

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/stretchr/testify/require"
)

func TestIdleResume(t *testing.T) {
	var stalls, resumes atomic.Int32
	var stopped atomic.Int64
	data := []byte("0123456789abcdef")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Range") {
		case "bytes=0-7":
			stalls.Add(1)
			w.Header().Set("Content-Range", "bytes 0-7/16")
			w.WriteHeader(206)
			_, _ = w.Write(data[:3])
			w.(http.Flusher).Flush()
			stopped.Store(time.Now().UnixNano())
			select {
			case <-r.Context().Done():
			case <-time.After(4 * time.Second):
			}
			return
		case "bytes=3-7":
			resumes.Add(1)
			elapsed := time.Since(time.Unix(0, stopped.Load()))
			t.Logf("resume %s after %s", r.Header.Get("Range"), elapsed)
			if elapsed < 290*time.Millisecond || elapsed > 3*time.Second {
				t.Errorf("bad idle time %s", elapsed)
			}
		case "bytes=8-15":
		default:
			t.Errorf("unexpected request %s", r.Header.Get("Range"))
			http.Error(w, "bad range", 416)
			return
		}
		http.ServeContent(w, r, "test", time.Time{}, bytes.NewReader(data))
	}))
	defer server.Close()
	rr, err := GetRangeReaderFromLink(16, &model.Link{URL: server.URL, Concurrency: 2, PartSize: 8, ReadIdleTimeout: 300 * time.Millisecond})
	require.NoError(t, err)
	rc, err := NewResumableReader(t.Context(), rr, 16)
	require.NoError(t, err)
	defer rc.Close()
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, data, got)
	require.EqualValues(t, 1, stalls.Load())
	require.EqualValues(t, 1, resumes.Load())
}

func TestIdleSingle(t *testing.T) {
	for _, mode := range []string{"headers", "flow", "wrong-range"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 && mode == "headers" {
					select {
					case <-r.Context().Done():
					case <-time.After(2 * time.Second):
						t.Error("request was not cancelled while waiting for headers")
					}
					return
				}
				if mode == "wrong-range" {
					w.Header().Set("Content-Range", "bytes 1-4/5")
					w.WriteHeader(206)
					return
				}
				w.Header().Set("Content-Range", "bytes 0-3/4")
				w.WriteHeader(206)
				for i := 0; i < 4; i++ {
					if mode == "flow" {
						time.Sleep(75 * time.Millisecond)
					}
					fmt.Fprint(w, i)
					w.(http.Flusher).Flush()
				}
			}))
			defer srv.Close()
			rr, err := GetRangeReaderFromLink(4, &model.Link{URL: srv.URL, ReadIdleTimeout: 200 * time.Millisecond})
			require.NoError(t, err)
			rc, err := NewResumableReader(t.Context(), rr, 4)
			if mode == "wrong-range" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			defer rc.Close()
			got, err := io.ReadAll(rc)
			require.NoError(t, err)
			require.Equal(t, "0123", string(got))
			if mode == "headers" {
				require.EqualValues(t, 2, calls.Load())
			} else {
				require.EqualValues(t, 1, calls.Load())
			}
		})
	}
}
