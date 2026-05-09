package sequence

import (
	"context"
	"fmt"
	"strings"
	"time"

	commonredis "github.com/CrazyLionCat/rediskit"
)

const (
	DefaultInitValue = int64(1)
	DefaultStepValue = int64(1)
	DefaultMinWidth  = 6

	defaultKeyPrefix      = "sequence"
	defaultDateExpire     = 24 * time.Hour
	defaultDateTimeExpire = time.Minute
)

type Generator struct {
	store commonredis.Store
}

type Options struct {
	Expire    time.Duration
	InitValue int64
	StepValue int64
}

type PatternOptions struct {
	Prefix     string
	WithPrefix bool
	MinWidth   int
	Time       time.Time
	InitValue  int64
	StepValue  int64
}

func New(store commonredis.Store) *Generator {
	return &Generator{store: store}
}

func (g *Generator) NextID(ctx context.Context, key string, options Options) (int64, error) {
	if g == nil || g.store == nil {
		return 0, commonredis.ErrNilStore
	}
	key = normalizeBusinessKey(key)
	if key == "" {
		return 0, fmt.Errorf("sequence key is empty")
	}
	options = normalizeOptions(options)
	storeKey := commonredis.PrefixKey(defaultKeyPrefix, key)
	raw, err := g.store.Incr(ctx, storeKey)
	if err != nil {
		return 0, err
	}
	if raw == 1 && options.Expire > 0 {
		if err := g.store.Expire(ctx, storeKey, options.Expire); err != nil {
			return 0, err
		}
	}
	return options.InitValue + (raw-1)*options.StepValue, nil
}

func (g *Generator) NextString(ctx context.Context, key string, options Options) (string, error) {
	id, err := g.NextID(ctx, key, options)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%d", id), nil
}

func (g *Generator) PaddedNextString(ctx context.Context, key string, width int, options Options) (string, error) {
	text, err := g.NextString(ctx, key, options)
	if err != nil {
		return "", err
	}
	return LeftPadZero(text, width), nil
}

func (g *Generator) DateID(ctx context.Context, options PatternOptions) (string, error) {
	return g.patternID(ctx, options, "20060102", defaultDateExpire)
}

func (g *Generator) DateTimeID(ctx context.Context, options PatternOptions) (string, error) {
	return g.patternID(ctx, options, "20060102150405", defaultDateTimeExpire)
}

func (g *Generator) PaddedDateID(ctx context.Context, prefix string, withPrefix bool) (string, error) {
	return g.DateID(ctx, PatternOptions{
		Prefix:     prefix,
		WithPrefix: withPrefix,
		MinWidth:   DefaultMinWidth,
	})
}

func (g *Generator) PaddedDateTimeID(ctx context.Context, prefix string, withPrefix bool) (string, error) {
	return g.DateTimeID(ctx, PatternOptions{
		Prefix:     prefix,
		WithPrefix: withPrefix,
		MinWidth:   DefaultMinWidth,
	})
}

func (g *Generator) patternID(ctx context.Context, options PatternOptions, layout string, expire time.Duration) (string, error) {
	at := options.Time
	if at.IsZero() {
		at = time.Now()
	}
	timePrefix := at.Format(layout)
	businessPrefix := strings.TrimSpace(options.Prefix)
	sequenceKey := businessPrefix + timePrefix
	next, err := g.NextString(ctx, sequenceKey, Options{
		Expire:    expire,
		InitValue: options.InitValue,
		StepValue: options.StepValue,
	})
	if err != nil {
		return "", err
	}
	next = LeftPadZero(next, options.MinWidth)
	if options.WithPrefix {
		return sequenceKey + next, nil
	}
	return timePrefix + next, nil
}

func normalizeOptions(options Options) Options {
	if options.InitValue <= 0 {
		options.InitValue = DefaultInitValue
	}
	if options.StepValue <= 0 {
		options.StepValue = DefaultStepValue
	}
	return options
}

func normalizeBusinessKey(key string) string {
	key = strings.TrimSpace(key)
	return strings.Trim(key, ":")
}

func LeftPadZero(value string, width int) string {
	if width <= 0 || len(value) >= width {
		return value
	}
	return strings.Repeat("0", width-len(value)) + value
}
