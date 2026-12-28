package ws

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiaqinglv/wsx/internal/pkg/pool"
)

func TestLazyTaskPoolNewServerDefersCreation(t *testing.T) {
	var calls atomic.Int32
	srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
			calls.Add(1)
			return pool.New(opts)
		}
	}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("NewServer eagerly created task pool %d times", calls.Load())
	}
	if srv.peekTask() != nil {
		t.Fatal("NewServer eagerly bound task pool")
	}

	first := srv.GetTask()
	if first == nil {
		t.Fatal("GetTask did not lazily create task pool")
	}
	if calls.Load() != 1 {
		t.Fatalf("GetTask pool creation calls = %d, want 1", calls.Load())
	}
	if second := srv.GetTask(); second != first {
		t.Fatal("repeated GetTask returned a different pool")
	}
	if calls.Load() != 1 {
		t.Fatalf("repeated GetTask created pool again: calls=%d", calls.Load())
	}
	if err := first.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("release lazy pool: %v", err)
	}
}

func TestLazyTaskPoolConcurrentGetTaskSamePointer(t *testing.T) {
	var calls atomic.Int32
	srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
			calls.Add(1)
			time.Sleep(5 * time.Millisecond)
			return pool.New(opts)
		}
	}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	const workers = 16
	start := make(chan struct{})
	results := make([]*pool.Pool, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx] = srv.GetTask()
		}(i)
	}
	close(start)
	wg.Wait()

	if calls.Load() != 1 {
		t.Fatalf("concurrent GetTask pool creations = %d, want 1", calls.Load())
	}
	first := results[0]
	if first == nil {
		t.Fatal("concurrent GetTask returned nil pool")
	}
	for i, got := range results {
		if got != first {
			t.Fatalf("concurrent GetTask[%d] = %p, want %p", i, got, first)
		}
	}
	if err := first.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("release lazy pool: %v", err)
	}
}

func TestLazyTaskPoolSubmitRunCreateAndUse(t *testing.T) {
	var calls atomic.Int32
	srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
			calls.Add(1)
			return pool.New(opts)
		}
	}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	submitDone := make(chan bool, 1)
	if err := srv.SubmitTask(context.Background(), func(taskCtx context.Context) {
		submitDone <- srv.GetTask().IsTaskContext(taskCtx)
	}); err != nil {
		t.Fatalf("SubmitTask: %v", err)
	}
	select {
	case ok := <-submitDone:
		if !ok {
			t.Fatal("SubmitTask task context not recognized by lazy pool")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SubmitTask task did not run")
	}
	if err := srv.RunTask(context.Background(), func(taskCtx context.Context) error {
		if !srv.GetTask().IsTaskContext(taskCtx) {
			return errors.New("RunTask task context not recognized by lazy pool")
		}
		return nil
	}); err != nil {
		t.Fatalf("RunTask: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("SubmitTask/RunTask pool creations = %d, want 1", calls.Load())
	}
	taskPool := srv.GetTask()
	if taskPool == nil {
		t.Fatal("GetTask returned nil after SubmitTask/RunTask")
	}
	if err := taskPool.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
		t.Fatalf("release lazy pool: %v", err)
	}
}

func TestLazyTaskPoolCreationFailure(t *testing.T) {
	t.Run("newPool error", func(t *testing.T) {
		sentinel := errors.New("injected pool failure")
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), logger, func(s *Server) {
			s.newPoolFn = func(pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return nil, sentinel
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if got := srv.GetTask(); got != nil {
			t.Fatalf("GetTask with failing newPool = %v, want nil", got)
		}
		if !strings.Contains(logBuf.String(), "create task pool failed") {
			t.Fatalf("pool creation error not logged: %q", logBuf.String())
		}
		requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), sentinel)
		requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), sentinel)
		if calls.Load() == 0 {
			t.Fatal("newPool error path did not call constructor")
		}
	})

	t.Run("nil pool without error", func(t *testing.T) {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return nil, nil
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if got := srv.GetTask(); got != nil {
			t.Fatalf("GetTask with nil pool = %v, want nil", got)
		}
		requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), nil)
		if calls.Load() == 0 {
			t.Fatal("nil pool path did not call constructor")
		}
	})
}

func TestLazyTaskPoolStopWithoutPoolDoesNotCreate(t *testing.T) {
	var calls atomic.Int32
	srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
			calls.Add(1)
			return pool.New(opts)
		}
	}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop without pool: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("Stop without pool created task pool %d times", calls.Load())
	}
	if got := srv.GetTask(); got != nil {
		t.Fatalf("GetTask after Stop-before-pool = %v, want nil", got)
	}
	if calls.Load() != 0 {
		t.Fatalf("GetTask after Stop created task pool: calls=%d", calls.Load())
	}

	var nilSrv *Server
	if nilSrv.peekTask() != nil {
		t.Fatal("nil Server peekTask should be nil")
	}
}

func TestLazyTaskPoolStopReleasesCreatedPool(t *testing.T) {
	t.Run("lazy pool", func(t *testing.T) {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return pool.New(opts)
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		p := srv.GetTask()
		if p == nil {
			t.Fatal("GetTask did not create lazy pool")
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if st := p.Stats(); !st.Closed || st.Release != 1 {
			t.Fatalf("lazy pool stats after Stop = %+v", st)
		}
		if got := srv.GetTask(); got != p {
			t.Fatal("GetTask after Stop should return existing (released) pool pointer")
		}
		if calls.Load() != 1 {
			t.Fatalf("GetTask after Stop created new pool: calls=%d", calls.Load())
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("repeated Stop: %v", err)
		}
		if st := p.Stats(); st.Release != 1 {
			t.Fatalf("repeated Stop released pool again: %+v", st)
		}
	})

	t.Run("explicit task pool before Stop", func(t *testing.T) {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return pool.New(opts)
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		p := newRound9Pool(t, 1)
		mustSetTask(t, srv, p)
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if st := p.Stats(); !st.Closed || st.Release != 1 {
			t.Fatalf("explicit task pool stats after Stop = %+v", st)
		}
		if calls.Load() != 0 {
			t.Fatalf("Stop with explicit pool lazily created pool: calls=%d", calls.Load())
		}
		if got := srv.GetTask(); got != p {
			t.Fatal("GetTask after Stop should return explicit pool pointer")
		}
	})

	t.Run("explicit SetTaskChecked", func(t *testing.T) {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return pool.New(opts)
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		p := newRound9Pool(t, 1)
		if err := srv.SetTaskChecked(p); err != nil {
			t.Fatalf("SetTaskChecked: %v", err)
		}
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if st := p.Stats(); !st.Closed || st.Release != 1 {
			t.Fatalf("explicit SetTaskChecked pool stats after Stop = %+v", st)
		}
		if calls.Load() != 0 {
			t.Fatalf("Stop with explicit checked pool lazily created pool: calls=%d", calls.Load())
		}
	})
}

func TestLazyTaskPoolStopPrecheckDoesNotCreate(t *testing.T) {
	var calls atomic.Int32
	srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
			calls.Add(1)
			return pool.New(opts)
		}
	}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	other := newRound9Pool(t, 1)
	defer other.ReleaseTimeoutContext(context.Background(), time.Second)
	var stopErr error
	if err := other.RunGuarded(context.Background(), func(taskCtx context.Context) error {
		stopErr = srv.Stop(taskCtx)
		return nil
	}); err != nil {
		t.Fatalf("RunGuarded: %v", err)
	}
	if stopErr != nil {
		t.Fatalf("Stop from foreign task ctx = %v, want nil", stopErr)
	}
	if calls.Load() != 0 {
		t.Fatalf("Stop precheck created task pool %d times", calls.Load())
	}
	if got := srv.GetTask(); got != nil || calls.Load() != 0 {
		t.Fatalf("GetTask after stopped precheck = %v, calls=%d", got, calls.Load())
	}
}

func TestLazyTaskPoolGetTaskStateGating(t *testing.T) {
	t.Run("without pool", func(t *testing.T) {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return pool.New(opts)
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		atomic.StoreInt32(&srv.state, serverStateStopping)
		if got := srv.GetTask(); got != nil || calls.Load() != 0 {
			t.Fatalf("GetTask while stopping without pool = %v, calls=%d", got, calls.Load())
		}
		requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), ErrServerClosed)
		requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), ErrServerClosed)
		if calls.Load() != 0 {
			t.Fatalf("SubmitTask/RunTask while stopping created pool: calls=%d", calls.Load())
		}
		atomic.StoreInt32(&srv.state, serverStateStopped)
		if got := srv.GetTask(); got != nil || calls.Load() != 0 {
			t.Fatalf("GetTask while stopped without pool = %v, calls=%d", got, calls.Load())
		}
		requireServerStateError(t, srv.SubmitTask(context.Background(), func(context.Context) {}), ErrServerClosed)
		requireServerStateError(t, srv.RunTask(context.Background(), func(context.Context) error { return nil }), ErrServerClosed)
		if calls.Load() != 0 {
			t.Fatalf("SubmitTask/RunTask while stopped created pool: calls=%d", calls.Load())
		}
	})

	t.Run("with existing pool", func(t *testing.T) {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return pool.New(opts)
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		p := srv.GetTask()
		if p == nil {
			t.Fatal("GetTask did not create pool")
		}
		atomic.StoreInt32(&srv.state, serverStateStopping)
		if got := srv.GetTask(); got != p {
			t.Fatal("GetTask while stopping should return existing pool pointer")
		}
		atomic.StoreInt32(&srv.state, serverStateStopped)
		if got := srv.GetTask(); got != p {
			t.Fatal("GetTask while stopped should return existing pool pointer")
		}
		if calls.Load() != 1 {
			t.Fatalf("state-gated GetTask created extra pool: calls=%d", calls.Load())
		}
		if err := p.ReleaseTimeoutContext(context.Background(), time.Second); err != nil {
			t.Fatalf("release pool: %v", err)
		}
	})
}

func TestLazyTaskPoolSetTaskCheckedOverrideAndClear(t *testing.T) {
	t.Run("override and clear without lazy creation", func(t *testing.T) {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return pool.New(opts)
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		p1 := newRound9Pool(t, 1)
		defer p1.ReleaseTimeoutContext(context.Background(), time.Second)
		mustSetTask(t, srv, p1)
		if srv.GetTask() != p1 || calls.Load() != 0 {
			t.Fatalf("SetTaskChecked override failed: calls=%d", calls.Load())
		}
		p2 := newRound9Pool(t, 1)
		defer p2.ReleaseTimeoutContext(context.Background(), time.Second)
		if err := srv.SetTaskChecked(p2); err != nil {
			t.Fatalf("SetTaskChecked: %v", err)
		}
		if srv.GetTask() != p2 || calls.Load() != 0 {
			t.Fatalf("SetTaskChecked override failed: calls=%d", calls.Load())
		}
		mustSetTask(t, srv, nil)
		if got := srv.GetTask(); got != nil || calls.Load() != 0 {
			t.Fatalf("GetTask after SetTaskChecked(nil) = %v, calls=%d", got, calls.Load())
		}
		if err := srv.SetTaskChecked(nil); err != nil {
			t.Fatalf("SetTaskChecked(nil): %v", err)
		}
		if got := srv.GetTask(); got != nil || calls.Load() != 0 {
			t.Fatalf("GetTask after SetTaskChecked(nil) = %v, calls=%d", got, calls.Load())
		}
	})

	t.Run("SetTaskChecked override during lazy creation", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		createdCh := make(chan *pool.Pool, 1)
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				close(started)
				<-release
				p, err := pool.New(opts)
				if p != nil {
					createdCh <- p
				}
				return p, err
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		getDone := make(chan *pool.Pool, 1)
		go func() { getDone <- srv.GetTask() }()
		<-started
		override := newRound9Pool(t, 1)
		defer override.ReleaseTimeoutContext(context.Background(), time.Second)
		mustSetTask(t, srv, override)
		close(release)
		if got := <-getDone; got != override {
			t.Fatalf("GetTask override during creation = %p, want %p", got, override)
		}
		created := <-createdCh
		if st := created.Stats(); !st.Closed || st.Release != 1 {
			t.Fatalf("discarded created pool stats = %+v", st)
		}
		if calls.Load() != 1 {
			t.Fatalf("pool creation calls = %d, want 1", calls.Load())
		}
	})

	t.Run("explicit clear during lazy creation", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		createdCh := make(chan *pool.Pool, 1)
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				close(started)
				<-release
				p, err := pool.New(opts)
				if p != nil {
					createdCh <- p
				}
				return p, err
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		getDone := make(chan *pool.Pool, 1)
		go func() { getDone <- srv.GetTask() }()
		<-started
		mustSetTask(t, srv, nil)
		close(release)
		if got := <-getDone; got != nil {
			t.Fatalf("GetTask after clear during creation = %v, want nil", got)
		}
		created := <-createdCh
		if st := created.Stats(); !st.Closed || st.Release != 1 {
			t.Fatalf("discarded cleared pool stats = %+v", st)
		}
		if got := srv.GetTask(); got != nil || calls.Load() != 1 {
			t.Fatalf("GetTask after explicit clear = %v, calls=%d", got, calls.Load())
		}
	})

	t.Run("Stop while lazy creation in flight", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		createdCh := make(chan *pool.Pool, 1)
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				close(started)
				<-release
				p, err := pool.New(opts)
				if p != nil {
					createdCh <- p
				}
				return p, err
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		getDone := make(chan *pool.Pool, 1)
		go func() { getDone <- srv.GetTask() }()
		<-started
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Stop(stopCtx); err != nil {
			t.Fatalf("Stop while creation in flight: %v", err)
		}
		close(release)
		if got := <-getDone; got != nil {
			t.Fatalf("GetTask racing Stop = %v, want nil", got)
		}
		created := <-createdCh
		if st := created.Stats(); !st.Closed || st.Release != 1 {
			t.Fatalf("discarded stopped pool stats = %+v", st)
		}
		if got := srv.GetTask(); got != nil || calls.Load() != 1 {
			t.Fatalf("GetTask after Stop = %v, calls=%d", got, calls.Load())
		}
	})
}

func TestLazyTaskPoolConcurrentLifecycleRace(t *testing.T) {
	for iter := 0; iter < 5; iter++ {
		var calls atomic.Int32
		srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
			s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
				calls.Add(1)
				return pool.New(opts)
			}
		}, nil)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				<-start
				for j := 0; j < 10; j++ {
					switch id % 3 {
					case 0:
						_ = srv.GetTask()
					case 1:
						_ = srv.SubmitTask(context.Background(), func(context.Context) {})
					default:
						_ = srv.RunTask(context.Background(), func(context.Context) error { return nil })
					}
				}
			}(i)
		}
		close(start)
		go func() {
			time.Sleep(time.Millisecond)
			_ = srv.Stop(context.Background())
		}()
		wg.Wait()
		if err := srv.Stop(context.Background()); err != nil {
			t.Fatalf("final Stop: %v", err)
		}
		if calls.Load() > 1 {
			t.Fatalf("race created pool %d times, want at most 1", calls.Load())
		}
		if got := srv.GetTask(); got == nil {
			// 允许 Stop 先于任何创建完成（池被丢弃），但状态必须稳定不再创建。
			if atomic.LoadInt32(&srv.state) != serverStateStopped {
				t.Fatalf("state = %d, want stopped", atomic.LoadInt32(&srv.state))
			}
		}
	}
}

func TestLazyTaskPoolRetiredPoolReleasedByStop(t *testing.T) {
	var calls atomic.Int32
	srv, err := NewServer(context.Background(), covValidConfig(), covDiscardLogger(), func(s *Server) {
		s.newPoolFn = func(opts pool.Options) (*pool.Pool, error) {
			calls.Add(1)
			return pool.New(opts)
		}
	}, nil)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	lazyPool := srv.GetTask()
	if lazyPool == nil {
		t.Fatal("GetTask did not create lazy pool")
	}
	explicit := newRound9Pool(t, 1)
	mustSetTask(t, srv, explicit)
	if srv.GetTask() != explicit {
		t.Fatal("SetTaskChecked did not replace lazy pool")
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if st := lazyPool.Stats(); !st.Closed || st.Release != 1 {
		t.Fatalf("retired lazy pool stats after Stop = %+v", st)
	}
	if st := explicit.Stats(); !st.Closed || st.Release != 1 {
		t.Fatalf("replacement pool stats after Stop = %+v", st)
	}
	if calls.Load() != 1 {
		t.Fatalf("pool creations = %d, want 1", calls.Load())
	}
	if err := srv.Stop(context.Background()); err != nil {
		t.Fatalf("repeated Stop: %v", err)
	}
	if st := lazyPool.Stats(); st.Release != 1 {
		t.Fatalf("repeated Stop released lazy pool again: %+v", st)
	}
}
