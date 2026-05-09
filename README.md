# rediskit

`rediskit` 是一个 Redis 功能边界包。它把业务常用的 Redis 能力收敛到一个小接口 `Store`，并在接口之上提供锁、限流、队列、Pub/Sub、序列号等工具。

模块不依赖 Web 框架和具体项目配置。生产环境可以使用 `goredis` 子包接入 `github.com/redis/go-redis/v9`，单元测试和单进程本地开发可以使用内存实现。

## 安装

```bash
go get github.com/CrazyLionCat/rediskit
```

## 包结构

- 根包 `rediskit`：`Store` 接口、内存实现、JSON helper、锁基础能力、固定窗口限流。
- `goredis`：`go-redis/v9` 适配器，实现 `rediskit.Store`。
- `queue`：FIFO 队列和优先级队列。
- `pubsub`：发布订阅和 JSON 消息收发。
- `sequence`：普通序列号、日期序列号、日期时间序列号。
- `lock`：包级默认锁工具，适合旧代码或简单项目快速使用。

## Store 接口

核心抽象是 `rediskit.Store`。业务工具只依赖这个接口，不直接依赖 `go-redis`。

```go
type Store interface {
	SetString(ctx context.Context, key string, value string, ttl time.Duration) error
	GetString(ctx context.Context, key string) (string, error)
	SetNX(ctx context.Context, key string, value string, ttl time.Duration) (bool, error)
	CompareAndDelete(ctx context.Context, key string, value string) (bool, error)
	Incr(ctx context.Context, key string) (int64, error)
	Expire(ctx context.Context, key string, ttl time.Duration) error
	// 还包括 set/list/zset/pubsub 等方法
}
```

## 生产环境接入 Redis

使用 `goredis.NewClient` 创建真实 Redis store。

```go
package main

import (
	"context"
	"time"

	"github.com/CrazyLionCat/rediskit"
	"github.com/CrazyLionCat/rediskit/goredis"
)

func main() {
	ctx := context.Background()

	store := goredis.NewClient(goredis.Config{
		Addr:      "127.0.0.1:6379",
		Password:  "",
		DB:        0,
		KeyPrefix: "myapp:",
	})
	defer store.Close()

	if err := store.Ping(ctx); err != nil {
		panic(err)
	}

	_ = rediskit.SetJSON(ctx, store, "user:1", map[string]any{
		"name": "admin",
	}, time.Minute)
}
```

如果项目里已经创建好了 `*redis.Client`，可以用 `goredis.Wrap`：

```go
store := goredis.Wrap(rawRedisClient, "myapp:")
```

`KeyPrefix` 会自动加在所有 key 前面，例如业务 key `user:1` 会变成 `myapp:user:1`。

## 内存实现

`NewMemoryStore` 是进程内实现，主要用于单元测试和本地无 Redis fallback。

```go
store := rediskit.NewMemoryStore()

_ = store.SetString(ctx, "hello", "world", time.Minute)
value, err := store.GetString(ctx, "hello")
_, _ = value, err
```

注意：

- 内存实现不是生产 Redis 替代品。
- 程序重启后数据会丢失。
- 多个服务实例之间不共享数据。
- 它适合测试锁、队列、限流等逻辑，不适合集群部署。

## JSON 存取

```go
type User struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

err := rediskit.SetJSON(ctx, store, "user:1", User{
	ID:   1,
	Name: "admin",
}, 10*time.Minute)
if err != nil {
	return err
}

var user User
ok, err := rediskit.GetJSON(ctx, store, "user:1", &user)
if err != nil {
	return err
}
if !ok {
	// key 不存在
}
```

批量 JSON：

```go
err := rediskit.MSetJSON(ctx, store, []rediskit.JSONItem{
	{Key: "user:1", Value: User{ID: 1, Name: "admin"}},
	{Key: "user:2", Value: User{ID: 2, Name: "guest"}},
}, time.Minute)
if err != nil {
	return err
}

users, err := rediskit.MGetJSON[User](ctx, store, "user:1", "user:2")
_, _ = users, err
```

## 分布式锁

推荐使用根包里的 `LockManager`，它不依赖全局变量。

```go
manager := rediskit.NewLockManager(store, "lock")

lock, ok, err := manager.TryLock(ctx, "order:pay:1001", 30*time.Second)
if err != nil {
	return err
}
if !ok {
	return errors.New("操作正在处理中，请稍后再试")
}
defer lock.Release(ctx)

// 执行业务逻辑
```

锁释放使用 `CompareAndDelete`，只会删除当前 token 持有的锁，避免误删其他请求重新拿到的锁。

## 固定窗口限流

```go
limiter := rediskit.NewFixedWindowLimiter(store, "rate")

result, err := limiter.Allow(ctx, "login:alice", 5, time.Minute)
if err != nil {
	return err
}
if !result.Allowed {
	return errors.New("请求过于频繁")
}

fmt.Println(result.Count, result.Remaining)
```

`Allow(ctx, key, limit, window)` 表示在 `window` 时间窗口内，`key` 最多允许 `limit` 次。

## FIFO 队列

```go
package yourpkg

import (
	"context"

	"github.com/CrazyLionCat/rediskit"
	"github.com/CrazyLionCat/rediskit/queue"
)

type Job struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

func enqueue(ctx context.Context, store rediskit.Store) error {
	manager := queue.New(store)
	return manager.Add(ctx, "jobs", Job{ID: 1, Name: "sync-user"})
}

func consume(ctx context.Context, store rediskit.Store) error {
	manager := queue.New(store)

	job, ok, err := queue.Poll[Job](ctx, manager, "jobs")
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	_ = job
	return nil
}
```

阻塞消费：

```go
job, ok, err := queue.BlockingPoll[Job](ctx, manager, "jobs", 5*time.Second)
_, _, _ = job, ok, err
```

订阅式后台消费：

```go
cancel, err := queue.SubscribeBlockingQueue[Job](ctx, manager, "jobs", func(ctx context.Context, job Job) error {
	// 处理 job
	return nil
})
if err != nil {
	return err
}
defer cancel()
```

## 优先级队列

优先级队列底层使用 sorted set，分数越小越先出队。

```go
manager := queue.New(store)

_ = manager.AddPriority(ctx, "jobs", 10, Job{ID: 1, Name: "first"})
_ = manager.AddPriority(ctx, "jobs", 20, Job{ID: 2, Name: "second"})

job, ok, err := queue.PollPriority[Job](ctx, manager, "jobs")
_, _, _ = job, ok, err
```

## Pub/Sub

```go
package yourpkg

import (
	"context"

	"github.com/CrazyLionCat/rediskit"
	"github.com/CrazyLionCat/rediskit/pubsub"
)

type Event struct {
	Name string `json:"name"`
}

func publish(ctx context.Context, store rediskit.Store) error {
	manager := pubsub.New(store)
	return manager.PublishJSON(ctx, "events", Event{Name: "created"})
}

func subscribe(ctx context.Context, store rediskit.Store) error {
	manager := pubsub.New(store)
	sub, err := manager.Subscribe(ctx, "events")
	if err != nil {
		return err
	}
	defer sub.Close()

	var event Event
	message, err := pubsub.ReceiveJSON(ctx, sub, &event)
	if err != nil {
		return err
	}

	_, _ = message, event
	return nil
}
```

## 序列号

普通递增序列：

```go
gen := sequence.New(store)

id, err := gen.NextID(ctx, "order", sequence.Options{
	InitValue: 1000,
	StepValue: 1,
	Expire:    24 * time.Hour,
})
_, _ = id, err
```

补零序列：

```go
text, err := gen.PaddedNextString(ctx, "order", 6, sequence.Options{})
// 000001
_, _ = text, err
```

日期序列：

```go
id, err := gen.DateID(ctx, sequence.PatternOptions{
	Prefix:     "ORD",
	WithPrefix: true,
	MinWidth:   6,
})
// ORD20260509000001
_, _ = id, err
```

日期时间序列：

```go
id, err := gen.DateTimeID(ctx, sequence.PatternOptions{
	Prefix:     "MSG",
	WithPrefix: true,
	MinWidth:   4,
})
// MSG202605091430010001
_, _ = id, err
```

## 包级锁工具

`lock` 子包提供一个包级默认 manager，适合迁移旧代码或小项目快速使用。复杂项目建议优先使用 `rediskit.NewLockManager(store, prefix)`。

```go
import redlock "github.com/CrazyLionCat/rediskit/lock"

redlock.SetStore(store)

l, ok, err := redlock.TryLock(ctx, "job:1", 30*time.Second)
if err != nil || !ok {
	return err
}
defer redlock.Unlock(ctx, l)
```

## 错误约定

- `rediskit.ErrNil`：key 不存在，对齐 Redis nil 语义。
- `rediskit.ErrNilStore`：未传入 store。
- `rediskit.ErrSubscriptionClosed`：订阅已关闭。

## 设计边界

- `rediskit` 不负责读取项目配置。配置读取应放在业务项目或 infra 层。
- `rediskit` 不默认创建全局 Redis 连接。生产代码应显式创建 `goredis.Client` 并注入需要的组件。
- 内存实现只用于测试和单进程 fallback，不用于多实例生产部署。
- 队列和 Pub/Sub 是轻量封装，不替代专业消息队列；需要 ACK、重试、死信、延迟消息时应在业务层扩展或使用专门 MQ。
