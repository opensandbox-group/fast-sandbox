package reconciler

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPausePollIntervalBackoffSchedule(t *testing.T) {
	base := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	since := &metav1.Time{Time: base}

	require.Equal(t, 100*time.Millisecond, pausePollInterval(nil, base, ObservationPollInterval))
	require.Equal(t, 100*time.Millisecond, pausePollInterval(&metav1.Time{}, base, ObservationPollInterval))
	require.Equal(t, 100*time.Millisecond, pausePollInterval(since, base.Add(500*time.Millisecond), ObservationPollInterval))
	require.Equal(t, 250*time.Millisecond, pausePollInterval(since, base.Add(1500*time.Millisecond), ObservationPollInterval))
	require.Equal(t, 500*time.Millisecond, pausePollInterval(since, base.Add(4*time.Second), ObservationPollInterval))
	require.Equal(t, ObservationPollInterval, pausePollInterval(since, base.Add(6*time.Second), ObservationPollInterval))
	require.Equal(t, DeletionPollInterval, pausePollInterval(since, base.Add(20*time.Second), DeletionPollInterval))
	// Respects smaller maxInterval caps.
	require.Equal(t, 50*time.Millisecond, pausePollInterval(since, base, 50*time.Millisecond))
}
