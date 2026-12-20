package nats

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/memo"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// RemoteConfig configures a [Remote].
type RemoteConfig struct {
	// Bucket names the JetStream KV bucket; it is required.
	Bucket string
	// Replicas and MaxBytes apply when Create makes the bucket.
	Replicas int
	MaxBytes int64
	// Create makes the bucket when it does not exist yet.
	Create bool
	// MaxAge is the bucket TTL when creating on servers without per-message TTL.
	MaxAge time.Duration
	// RemoteTTL is the intended entry lifetime for fallback validation.
	RemoteTTL time.Duration
	// Concurrency bounds the parallel KV requests of one batch.
	Concurrency int
}

// Remote is a [memo.Remote] backed by a NATS JetStream KV bucket.
type Remote struct {
	js      jetstream.JetStream
	kv      jetstream.KeyValue
	stream  jetstream.Stream
	prefix  string
	perKey  bool
	maxAge  time.Duration
	workers conc.Parallel
}

// NewRemote opens a dedicated KV bucket, optionally creating it.
func NewRemote(ctx context.Context, js jetstream.JetStream, cfg RemoteConfig) (*Remote, error) {
	if js == nil || cfg.Bucket == "" || cfg.RemoteTTL < 0 || cfg.MaxAge < 0 {
		return nil, errors.New("memo/nats: JetStream and bucket required")
	}
	kv, err := js.KeyValue(ctx, cfg.Bucket)
	if cfg.Create && errors.Is(err, jetstream.ErrBucketNotFound) {
		spec := jetstream.KeyValueConfig{Bucket: cfg.Bucket, History: 1, Replicas: cfg.Replicas, MaxBytes: cfg.MaxBytes, LimitMarkerTTL: time.Minute}
		kv, err = js.CreateKeyValue(ctx, spec)
		if errors.Is(err, jetstream.ErrLimitMarkerTTLNotSupported) {
			spec.LimitMarkerTTL = 0
			spec.TTL = cfg.MaxAge
			if spec.TTL == 0 {
				spec.TTL = time.Minute
			}
			kv, err = js.CreateKeyValue(ctx, spec)
		}
		if errors.Is(err, jetstream.ErrBucketExists) {
			kv, err = js.KeyValue(ctx, cfg.Bucket)
		}
	}
	if err != nil {
		return nil, err
	}
	stream, err := js.Stream(ctx, "KV_"+cfg.Bucket)
	if err != nil {
		return nil, err
	}
	spec := stream.CachedInfo().Config
	if spec.MaxMsgsPerSubject != 1 {
		return nil, errors.New("memo/nats: bucket History must be 1")
	}
	if !spec.AllowMsgTTL && spec.MaxAge == 0 {
		return nil, errors.New("memo/nats: existing bucket requires per-key TTL or MaxAge")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 16
	}
	r := &Remote{js, kv, stream, "$KV." + cfg.Bucket + ".", spec.AllowMsgTTL, spec.MaxAge, conc.Parallel{Limit: cfg.Concurrency}}
	if err := r.ValidateTTL(cfg.RemoteTTL); err != nil {
		return nil, err
	}
	return r, nil
}

// ValidateTTL also checks the actual cache TTL when memo.New attaches the adapter.
func (r *Remote) ValidateTTL(ttl time.Duration) error {
	if r.maxAge > 0 && ttl > r.maxAge {
		return errors.New("memo/nats: bucket MaxAge is shorter than RemoteTTL")
	}
	return nil
}

func encode(k string) string {
	if k == "" {
		return "="
	}
	if base64.RawURLEncoding.EncodedLen(len(k)) > 255 {
		return fmt.Sprintf("h.%x", sha256.Sum256([]byte(k)))
	}
	return base64.RawURLEncoding.EncodeToString([]byte(k))
}

// Get reads the KV stream directly to preserve custom headers, which KV.Get strips.
func (r *Remote) Get(ctx context.Context, keys []string) (map[string]memo.RemoteEntry, error) {
	entries, err := r.workers.Map(ctx, keys, func(ctx context.Context, k string) (*memo.RemoteEntry, error) {
		m, err := r.stream.GetLastMsgForSubject(ctx, r.prefix+encode(k))
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if m.Header.Get("KV-Operation") != "" || m.Header.Get(jetstream.MarkerReasonHeader) != "" {
			return nil, nil
		}
		ttl := r.maxAge
		if v, _ := time.ParseDuration(m.Header.Get(jetstream.MsgTTLHeader)); v > 0 && (ttl == 0 || v < ttl) {
			ttl = v
		}
		if ttl > 0 {
			ttl = time.Until(m.Time.Add(ttl))
			if ttl <= 0 {
				return nil, nil
			}
		}
		return &memo.RemoteEntry{Key: k, Value: m.Data, Missing: m.Header.Get("Memo-Missing") == "1", RemainingTTL: ttl}, nil
	})
	out := make(map[string]memo.RemoteEntry, len(entries))
	for _, e := range entries {
		if e != nil {
			out[e.Key] = *e
		}
	}
	return out, err
}

// Set stores the entries, with a per-message TTL when the server supports it.
func (r *Remote) Set(ctx context.Context, entries []memo.RemoteEntry, ttl time.Duration) error {
	if err := r.ValidateTTL(ttl); err != nil {
		return err
	}
	var opts []jetstream.PublishOpt
	if r.perKey && ttl > 0 {
		opts = append(opts, jetstream.WithMsgTTL(ttl))
	}
	return r.workers.ForEach(ctx, entries, func(ctx context.Context, e memo.RemoteEntry) error {
		m := nats.NewMsg(r.prefix + encode(e.Key))
		if e.Missing {
			m.Header.Set("Memo-Missing", "1")
		} else {
			m.Data = e.Value
		}
		_, err := r.js.PublishMsg(ctx, m, opts...)
		return err
	})
}

// Delete purges the keys from the bucket.
func (r *Remote) Delete(ctx context.Context, keys []string) error {
	var opts []jetstream.KVDeleteOpt
	if r.perKey {
		opts = append(opts, jetstream.PurgeTTL(time.Minute))
	}
	return r.workers.ForEach(ctx, keys, func(ctx context.Context, k string) error { return r.kv.Purge(ctx, encode(k), opts...) })
}
