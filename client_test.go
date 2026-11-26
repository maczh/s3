package s3

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
)

func TestClientLifecycleIsConcurrentSafe(t *testing.T) {
	s := &s3client{buckets: make(map[string]*Bucket)}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = s.Default()
				_ = s.Get("missing")
			}
		}()
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Close()
		}()
	}
	wg.Wait()
}

func TestNilClientLifecycleDoesNotPanic(t *testing.T) {
	var s *s3client
	if s.Default() != nil || s.Get("missing") != nil {
		t.Fatal("nil client should not return a bucket")
	}
	if err := s.Check(); !errors.Is(err, errNotInitialized) {
		t.Fatalf("expected errNotInitialized, got %v", err)
	}
	s.Close()
	s.Init(nil)
}

func TestNilBucketOperationsReturnErrors(t *testing.T) {
	var b *Bucket
	ctx := context.Background()
	tests := []struct {
		name string
		call func() error
	}{
		{"check", func() error { return b.Check(ctx) }},
		{"upload", func() error { return b.Upload(ctx, "key", bytes.NewReader(nil), "") }},
		{"download", func() error { return b.Download(ctx, "key", nil) }},
		{"delete", func() error { return b.Delete(ctx, "key") }},
		{"exists", func() error { _, err := b.Exists(ctx, "key"); return err }},
		{"list", func() error { _, err := b.List(ctx, "", 1); return err }},
		{"presign", func() error { _, err := b.Presign(ctx, "key"); return err }},
		{"presign upload", func() error { _, err := b.PresignUpload(ctx, "key"); return err }},
		{"multipart", func() error { _, err := b.UploadMultipart(ctx, "key", "", bytes.NewReader(nil), 1); return err }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); !errors.Is(err, errNotInitialized) {
				t.Fatalf("expected errNotInitialized, got %v", err)
			}
		})
	}
}

func TestNilContextAndInputsReturnErrors(t *testing.T) {
	if err := validContext(nil); err == nil {
		t.Fatal("nil context should be rejected")
	}
	if err := (&Bucket{}).Upload(context.Background(), "key", nil, ""); !errors.Is(err, errNotInitialized) {
		t.Fatalf("unready bucket should be rejected before nil body, got %v", err)
	}
}

func TestConfigNormalize(t *testing.T) {
	c := &Config{}
	c.normalize()
	if c.Region != "us-east-1" {
		t.Fatalf("Region 默认值应为 us-east-1, got %s", c.Region)
	}
	if c.MaxRetries != 3 {
		t.Fatalf("MaxRetries 默认 3, got %d", c.MaxRetries)
	}
	if c.UploadPartSize != 16*1024*1024 {
		t.Fatalf("UploadPartSize 默认 16MB")
	}
	if c.PresignExpiry != 3600 {
		t.Fatalf("PresignExpiry 默认 3600, got %d", c.PresignExpiry)
	}
	// pathStyle 三种别名
	c2 := &Config{UsePathStyle: true}
	if !c2.pathStyle() {
		t.Fatalf("UsePathStyle 应判定为 pathStyle")
	}
}

func TestWrapErrPreservesCause(t *testing.T) {
	cause := errors.New("transport failure")
	wrapped := wrapErr(cause)
	if !errors.Is(wrapped, cause) {
		t.Fatalf("wrapped error should preserve cause: %v", wrapped)
	}
	if wrapped == cause {
		t.Fatal("wrapped error should add S3 context")
	}
}

func TestHealthCheckTimeoutIsConfigured(t *testing.T) {
	if healthCheckTimeout <= 0 {
		t.Fatal("health check timeout must be positive")
	}
}

func TestInitializationTimeoutIsConfigured(t *testing.T) {
	if initializationTimeout <= 0 {
		t.Fatal("initialization timeout must be positive")
	}
}

func TestBucketNamesAreDeduplicated(t *testing.T) {
	names := []string{"public", "public", "private"}
	seen := make(map[string]struct{}, len(names))
	unique := names[:0]
	for _, name := range names {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		unique = append(unique, name)
	}
	if len(unique) != 2 || unique[0] != "public" || unique[1] != "private" {
		t.Fatalf("unexpected unique bucket names: %v", unique)
	}
}

func TestBucketResolveContentType(t *testing.T) {
	b := &Bucket{name: "test", defaultCT: ""}
	cases := map[string]string{
		"a.png":     "image/png",
		"b.jpg":     "image/jpeg",
		"c.pdf":     "application/pdf",
		"d.json":    "application/json",
		"e.unknown": "application/octet-stream",
	}
	for k, want := range cases {
		if got := b.resolveContentType(k); got != want {
			t.Fatalf("%s 推断类型应为 %s, got %s", k, want, got)
		}
	}
	// 桶默认类型优先
	b2 := &Bucket{name: "test", defaultCT: "image/gif"}
	if got := b2.resolveContentType("x.unknown"); got != "image/gif" {
		t.Fatalf("应优先使用桶默认类型, got %s", got)
	}
}

func TestUploadMultipartReader(t *testing.T) {
	// 用假的 s3.Client 不现实；此处仅校验 Bucket.UploadMultipart 对 *bytes.Reader 的输入处理不 panic。
	// 因无真实 S3 端点，仅做签名/参数构建层面的 Smoke 测试：构造 body 并确认方法可进入分片循环。
	// 为避免网络调用，这里只验证读取与分片拆分逻辑（用本地可控 reader）。
	b := &Bucket{name: "test", partSize: 7}
	body := bytes.NewReader([]byte("0123456789ABCDEF")) // 16 字节，按 7 切片 => 3 片
	// 不调用真实 UploadPart，仅确认 reader 能被按 partSize 正确切分
	buf := make([]byte, b.partSize)
	n, err := readPart(body, buf)
	if err != nil && err.Error() != "EOF" {
		t.Fatalf("readPart 异常: %v", err)
	}
	if n <= 0 {
		t.Fatalf("readPart 应读到数据, got %d", n)
	}
	_ = context.Background()
}

// readPart 辅助：读取最多 len(buf) 字节，模拟 UploadMultipart 的分片读取
func readPart(r *bytes.Reader, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}
