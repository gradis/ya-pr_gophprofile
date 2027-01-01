package avatar

import (
	"bytes"
	"context"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/trace"
)

//go:embed migrations/*.sql
var migrations embed.FS

type Config struct {
	Database, AMQP, Host, User, Password, Bucket, Addr string
	TLS                                                bool
}

func LoadConfig() (Config, error) {
	c := Config{Bucket: "avatars", Addr: ":8080"}
	for name, dst := range map[string]*string{"DATABASE_URL": &c.Database, "AMQP_URL": &c.AMQP, "S3_HOST": &c.Host, "S3_USER": &c.User, "S3_PASS": &c.Password, "S3_BUCKET": &c.Bucket, "HTTP_ADDR": &c.Addr} {
		v, ok := os.LookupEnv(name)
		if !ok && *dst != "" {
			continue
		}
		if strings.TrimSpace(v) == "" {
			return c, fmt.Errorf("%s is required", name)
		}
		*dst = v
	}
	if v, ok := os.LookupEnv("S3_TLS"); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return c, fmt.Errorf("S3_TLS: %w", err)
		}
		c.TLS = b
	}
	if _, err := amqp.ParseURI(c.AMQP); err != nil {
		return c, errors.New("invalid AMQP_URL")
	}
	if _, err := net.ResolveTCPAddr("tcp", c.Addr); err != nil {
		return c, fmt.Errorf("HTTP_ADDR: %w", err)
	}
	return c, nil
}

type objects struct {
	client *minio.Client
	bucket string
}

var errOversize = errors.New("object exceeds size limit")

func (o objects) finishSpan(span trace.Span, op, key string, size int, err error) {
	defer span.End()
	span.SetAttributes(attribute.String("aws.s3.bucket", o.bucket), attribute.String("rpc.method", op))
	if key != "" {
		span.SetAttributes(attribute.String("aws.s3.key", key))
	}
	if size >= 0 {
		span.SetAttributes(attribute.Int("object.size", size))
	}
	var resp minio.ErrorResponse
	if errors.As(err, &resp) {
		span.SetAttributes(attribute.String("error.type", resp.Code))
	}
	recordFailure(span, err)
}

func (o objects) check(ctx context.Context) (resultErr error) {
	ctx, span := begin(ctx, "s3.check", trace.SpanKindClient)
	defer func() { o.finishSpan(span, "HeadBucket", "", -1, resultErr) }()
	ok, err := o.client.BucketExists(ctx, o.bucket)
	if err != nil {
		return fmt.Errorf("check bucket: %w", err)
	}
	if !ok {
		return errors.New("missing bucket")
	}
	return nil
}

func (o objects) put(ctx context.Context, key string, b []byte, mime string) (resultErr error) {
	ctx, span := begin(ctx, "s3.put", trace.SpanKindClient)
	defer func() { o.finishSpan(span, "PutObject", key, len(b), resultErr) }()
	_, err := o.client.PutObject(ctx, o.bucket, key, bytes.NewReader(b), int64(len(b)), minio.PutObjectOptions{ContentType: mime})
	if err != nil {
		return fmt.Errorf("put %s: %w", key, err)
	}
	return nil
}

func readObject(r io.Reader) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if len(b) > limit {
		return nil, errOversize
	}
	return b, err
}

func (o objects) get(ctx context.Context, key string) (result []byte, resultErr error) {
	ctx, span := begin(ctx, "s3.get", trace.SpanKindClient)
	defer func() { o.finishSpan(span, "GetObject", key, len(result), resultErr) }()
	f, err := o.client.GetObject(ctx, o.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", key, err)
	}
	defer func() { _ = f.Close() }()
	b, err := readObject(f)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	return b, nil
}

func (o objects) remove(ctx context.Context, key string) (resultErr error) {
	ctx, span := begin(ctx, "s3.remove", trace.SpanKindClient)
	defer func() { o.finishSpan(span, "DeleteObject", key, -1, resultErr) }()
	if err := o.client.RemoveObject(ctx, o.bucket, key, minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("remove %s: %w", key, err)
	}
	return nil
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
	defer func() { _ = db.Close() }()
	dir, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	locker, err := lock.NewPostgresSessionLocker(lock.WithLockTimeout(1, 20))
	if err != nil {
		return err
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, db, dir, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}
	_, err = provider.Up(ctx)
	return err
}

type Service struct {
	*app
	pool *pgxpool.Pool
	cfg  Config
}

func (s *Service) Close() { s.pool.Close() }

func New(ctx context.Context, c Config, logger *slog.Logger) (*Service, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(c.Database)
	if err != nil {
		return nil, errors.New("invalid DATABASE_URL")
	}
	cfg.MaxConns = 16
	cfg.ConnConfig.Tracer = sqlTracer{}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect database: %w", err)
	}
	if err = migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}
	client, err := minio.New(c.Host, &minio.Options{Creds: credentials.NewStaticV4(c.User, c.Password, ""), Secure: c.TLS})
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("initialize S3: %w", err)
	}
	files := objects{client, c.Bucket}
	if files.check(ctx) != nil {
		if err = client.MakeBucket(ctx, c.Bucket, minio.MakeBucketOptions{}); err != nil && files.check(ctx) != nil {
			pool.Close()
			return nil, fmt.Errorf("create bucket: %w", err)
		}
	}
	s := &Service{&app{logger: logger, db: pool, files: files}, pool, c}
	s.brokerOK = s.probe
	return s, nil
}
