package _115_open

import (
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/stretchr/testify/require"
)

func TestCopyDownloadLink(t *testing.T) {
	d := &Open115{}
	var optimizer driver.CopyLinkOptimizer = d
	const threshold = 128 << 20
	src := &model.Link{URL: "https://example.invalid/file"}
	require.Same(t, src, optimizer.CopyDownloadLink(src, threshold))
	d.ParallelCopy = true
	require.Same(t, src, optimizer.CopyDownloadLink(src, 0))
	for _, size := range []int64{threshold - 1, threshold, 5 << 30} {
		link := optimizer.CopyDownloadLink(src, size)
		require.NotSame(t, src, link)
		require.Equal(t, src.URL, link.URL)
		require.Equal(t, 10*time.Second, link.ReadIdleTimeout)
		if size >= threshold {
			require.Equal(t, 2, link.Concurrency)
			require.Equal(t, 64<<20, link.PartSize)
		} else {
			require.Zero(t, link.Concurrency)
			require.Zero(t, link.PartSize)
		}
		require.Zero(t, src.Concurrency)
		require.Zero(t, src.PartSize)
		require.Zero(t, src.ReadIdleTimeout)
		require.NoError(t, link.Close())
	}
}
