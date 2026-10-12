package flowx

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type verKey struct {
	key     string
	version int
}

type latestEntry struct {
	g  *Graph
	at time.Time
}

// CachedGraphRepo 是 GraphRepo 的实现。
//
//   - Get(key, version):已发布版本不可变,构建后永久缓存,永不失效。
//   - Latest(key):只有它会随新版本发布而变化,用短 TTL 缓存。
//     多实例部署时,别的进程最多延迟一个 TTL 才看到新版本。这是可以接受的:
//     实例在 Start 时绑定版本,最坏情况是刚发布的几秒内有单据用了旧版本,
//     不会出现状态错乱。同一进程内发布后调用 Invalidate 可以立即生效。
//
// 缓存未命中时可能有多个 goroutine 同时构建同一个版本,结果相同,后写入的覆盖先写入的,
// 没有正确性问题。若并发很高,可以在此处加 singleflight。
type CachedGraphRepo struct {
	store     DefinitionStore
	latestTTL time.Duration
	now       func() time.Time

	mu     sync.RWMutex
	byVer  map[verKey]*Graph
	latest map[string]latestEntry
}

var _ GraphRepo = (*CachedGraphRepo)(nil)

type CachedGraphRepoOption func(*CachedGraphRepo)

// WithRepoClock 注入时钟,便于在测试里推进 TTL;默认用 time.Now。
func WithRepoClock(now func() time.Time) CachedGraphRepoOption {
	return func(r *CachedGraphRepo) { r.now = now }
}

func NewCachedGraphRepo(store DefinitionStore, latestTTL time.Duration, opts ...CachedGraphRepoOption) *CachedGraphRepo {
	r := &CachedGraphRepo{
		store: store, latestTTL: latestTTL, now: time.Now,
		byVer:  map[verKey]*Graph{},
		latest: map[string]latestEntry{},
	}
	for _, o := range opts {
		o(r)
	}
	return r
}

func (r *CachedGraphRepo) Get(ctx context.Context, key string, version int) (*Graph, error) {
	if g := r.cached(key, version); g != nil {
		return g, nil
	}
	def, err := r.store.GetVersion(ctx, key, version)
	if err != nil {
		return nil, err
	}
	return r.fromDefinition(def)
}

func (r *CachedGraphRepo) Latest(ctx context.Context, key string) (*Graph, error) {
	r.mu.RLock()
	e, ok := r.latest[key]
	r.mu.RUnlock()
	if ok && r.now().Sub(e.at) < r.latestTTL {
		return e.g, nil
	}

	def, err := r.store.GetLatest(ctx, key)
	if err != nil {
		return nil, err
	}
	g, err := r.fromDefinition(def)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	r.latest[key] = latestEntry{g: g, at: r.now()}
	r.mu.Unlock()
	return g, nil
}

// Invalidate 让某个模板的 Latest 缓存立即失效。已发布版本不可变,所以不需要清 byVer。
func (r *CachedGraphRepo) Invalidate(key string) {
	r.mu.Lock()
	delete(r.latest, key)
	r.mu.Unlock()
}

func (r *CachedGraphRepo) cached(key string, version int) *Graph {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.byVer[verKey{key, version}]
}

func (r *CachedGraphRepo) fromDefinition(def *Definition) (*Graph, error) {
	if g := r.cached(def.Key, def.Version); g != nil {
		return g, nil
	}
	g, err := BuildGraph(def)
	if err != nil {
		return nil, fmt.Errorf("build graph %s@%d: %w", def.Key, def.Version, err)
	}
	r.mu.Lock()
	r.byVer[verKey{def.Key, def.Version}] = g
	r.mu.Unlock()
	return g, nil
}
