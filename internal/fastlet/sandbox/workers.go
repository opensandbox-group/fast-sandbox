package sandbox

import "context"

// StartWorker attaches asynchronous work to Fastlet's process lifetime.
func (m *SandboxManager) StartWorker(run func()) {
	m.workerMu.Lock()
	if m.workerClosed {
		m.workerMu.Unlock()
		return
	}
	m.workers.Add(1)
	m.workerMu.Unlock()
	go func() {
		defer m.workers.Done()
		run()
	}()
}

func (m *SandboxManager) StopWorkers(ctx context.Context) error {
	m.mu.Lock()
	m.stopping, m.draining = true, true
	for _, worker := range m.dataPlaneWorkers {
		worker.cancel()
	}
	for _, worker := range m.imageBootWorkers {
		worker.cancel()
	}
	m.mu.Unlock()
	m.workerMu.Lock()
	m.workerClosed = true
	m.workerMu.Unlock()
	if m.cancelWorkers != nil {
		m.cancelWorkers()
	}
	done := make(chan struct{})
	go func() {
		m.workers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
