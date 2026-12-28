package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	s3ClientCacheTTL        = 5 * time.Minute
	s3ClientCacheMaxEntries = 256
	s3FailoverThreshold     = 3
	s3FailbackInterval      = 60 * time.Second
)

type ObjectInfo struct {
	Key          string
	ETag         string
	Size         int64
	ContentType  string
	LastModified time.Time
}

type cachedTenantS3 struct {
	client    *TenantS3
	expiresAt time.Time
}

type S3Factory struct {
	cfg        *Config
	httpClient *http.Client

	mu                 sync.RWMutex
	activeEndpoint     string
	consecTransportErr int
	lastFailoverAt     time.Time
	lastFailbackProbe  time.Time
	clientCache        map[string]cachedTenantS3
}

type TenantS3 struct {
	factory        *S3Factory
	endpoint       string
	internalS3     *s3.Client
	internalSigner *s3.PresignClient
	publicSigner   *s3.PresignClient
}

func NewS3Factory(cfg *Config) *S3Factory {
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: 8 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   8 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	active := ""
	if len(cfg.S3Endpoints) > 0 {
		active = cfg.S3Endpoints[0]
		for _, ep := range cfg.S3Endpoints {
			if tcpReachable(ep, 2*time.Second) {
				active = ep
				break
			}
			log.Printf("[gateway/s3] endpoint %s unreachable during startup probe", ep)
		}
	}
	log.Printf("[gateway/s3] active internal S3 endpoint: %s (public presign: %s)", active, cfg.S3PublicEndpoint)

	return &S3Factory{
		cfg:            cfg,
		activeEndpoint: active,
		httpClient:     &http.Client{Transport: tr},
		clientCache:    make(map[string]cachedTenantS3, 32),
	}
}

func (f *S3Factory) ActiveEndpoint() string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.activeEndpoint
}

func (f *S3Factory) Endpoints() []string { return f.cfg.S3Endpoints }

func (f *S3Factory) onSuccess(ep string) {
	f.mu.Lock()
	if f.activeEndpoint == ep {
		f.consecTransportErr = 0
		// Opportunistic failback to primary endpoint after cooldown
		if len(f.cfg.S3Endpoints) > 1 && ep != f.cfg.S3Endpoints[0] && time.Since(f.lastFailbackProbe) >= s3FailbackInterval {
			f.lastFailbackProbe = time.Now()
			primary := f.cfg.S3Endpoints[0]
			f.mu.Unlock()
			if tcpReachable(primary, 1*time.Second) {
				f.mu.Lock()
				if f.activeEndpoint == ep {
					log.Printf("[gateway/s3] failback internal S3 endpoint: %s -> %s", ep, primary)
					f.activeEndpoint = primary
					f.consecTransportErr = 0
					f.clientCache = make(map[string]cachedTenantS3, 32)
				}
				f.mu.Unlock()
			}
			return
		}
	}
	f.mu.Unlock()
}

// maybeFailover probes configured backup S3 endpoints only after N consecutive genuine backend transport errors.
// Caller-initiated cancellations / request timeouts NEVER trigger endpoint failover.
func (f *S3Factory) maybeFailover(ctx context.Context, failedEP string, err error) {
	if err == nil || len(f.cfg.S3Endpoints) <= 1 || !isTransportError(ctx, err) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.activeEndpoint != failedEP || time.Since(f.lastFailoverAt) < 3*time.Second {
		return
	}
	f.consecTransportErr++
	if f.consecTransportErr < s3FailoverThreshold {
		return
	}
	for _, ep := range f.cfg.S3Endpoints {
		if ep == failedEP {
			continue
		}
		if tcpReachable(ep, 1500*time.Millisecond) {
			log.Printf("[gateway/s3] failover internal S3 endpoint after %d transport errors: %s -> %s", f.consecTransportErr, failedEP, ep)
			f.activeEndpoint = ep
			f.consecTransportErr = 0
			f.lastFailoverAt = time.Now()
			f.clientCache = make(map[string]cachedTenantS3, 32)
			defaultMetrics.s3Failovers.Add(1)
			return
		}
	}
}

func isTransportError(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	// Never treat caller cancellation or request-scoped timeout (e.g. player seek/abort) as backend outage!
	if ctx != nil && ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) && respErr.Response != nil && respErr.HTTPStatusCode() > 0 {
		return false // received an actual HTTP response from S3
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "dial tcp")
}

func (f *S3Factory) ForCreds(_ context.Context, ak, sk string) (*TenantS3, error) {
	if strings.TrimSpace(ak) == "" || strings.TrimSpace(sk) == "" {
		return nil, fmt.Errorf("missing S3 credentials")
	}

	activeEP := f.ActiveEndpoint()
	pubEP := f.cfg.S3PublicEndpoint
	if pubEP == "" {
		pubEP = activeEP
	}

	h := sha256.Sum256([]byte(activeEP + "|" + pubEP + "|" + ak + "|" + sk))
	cacheKey := hex.EncodeToString(h[:16])
	now := time.Now()

	f.mu.RLock()
	if ent, ok := f.clientCache[cacheKey]; ok && now.Before(ent.expiresAt) {
		f.mu.RUnlock()
		return ent.client, nil
	}
	f.mu.RUnlock()

	intCli := f.buildClient(activeEP, ak, sk)
	pubCli := intCli
	if pubEP != activeEP {
		pubCli = f.buildClient(pubEP, ak, sk)
	}
	cli := &TenantS3{
		factory:        f,
		endpoint:       activeEP,
		internalS3:     intCli,
		internalSigner: s3.NewPresignClient(intCli),
		publicSigner:   s3.NewPresignClient(pubCli),
	}

	f.mu.Lock()
	if len(f.clientCache) >= s3ClientCacheMaxEntries {
		for k, v := range f.clientCache {
			if !now.Before(v.expiresAt) {
				delete(f.clientCache, k)
			}
		}
		if len(f.clientCache) >= s3ClientCacheMaxEntries {
			f.clientCache = make(map[string]cachedTenantS3, 32)
		}
	}
	f.clientCache[cacheKey] = cachedTenantS3{
		client:    cli,
		expiresAt: now.Add(s3ClientCacheTTL),
	}
	f.mu.Unlock()

	return cli, nil
}

// buildClient builds an S3 client directly in memory without reading environment variables or ~/.aws files.
func (f *S3Factory) buildClient(endpoint, ak, sk string) *s3.Client {
	region := f.cfg.S3Region
	if region == "" {
		region = "us-east-1"
	}
	awsCfg := aws.Config{
		Region:      region,
		HTTPClient:  f.httpClient,
		Credentials: credentials.NewStaticCredentialsProvider(ak, sk, ""),
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = f.cfg.S3UsePathStyle
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
}

func tcpReachable(rawURL string, timeout time.Duration) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := u.Host
	if !strings.Contains(host, ":") {
		if u.Scheme == "https" {
			host += ":443"
		} else {
			host += ":80"
		}
	}
	conn, err := net.DialTimeout("tcp", host, timeout)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func CleanETag(raw string) string {
	return strings.Trim(strings.TrimSpace(raw), `"`)
}

// ClassifyS3Error maps S3 IAM / NotFound / Range errors to clean HTTP status codes without leaking credentials.
func ClassifyS3Error(err error) (int, string) {
	if err == nil {
		return http.StatusOK, ""
	}
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		switch respErr.HTTPStatusCode() {
		case http.StatusForbidden, http.StatusUnauthorized:
			return http.StatusForbidden, "S3 access denied (invalid credentials or no bucket permission)"
		case http.StatusNotFound:
			return http.StatusNotFound, "S3 bucket or object not found"
		case http.StatusRequestedRangeNotSatisfiable:
			return http.StatusRequestedRangeNotSatisfiable, "requested range not satisfiable"
		}
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		ec := strings.ToLower(apiErr.ErrorCode())
		if strings.Contains(ec, "invalidrange") {
			return http.StatusRequestedRangeNotSatisfiable, "requested range not satisfiable"
		}
		if strings.Contains(ec, "accessdenied") || strings.Contains(ec, "invalidaccesskey") || strings.Contains(ec, "signature") {
			return http.StatusForbidden, "S3 access denied (" + apiErr.ErrorCode() + ")"
		}
		if strings.Contains(ec, "nosuch") || strings.Contains(ec, "notfound") {
			return http.StatusNotFound, "S3 resource not found (" + apiErr.ErrorCode() + ")"
		}
	}
	return http.StatusBadGateway, "S3 request failed"
}

func (c *TenantS3) recordResult(ctx context.Context, op string, err error) {
	if err == nil {
		if c.factory != nil {
			c.factory.onSuccess(c.endpoint)
		}
		return
	}
	if ctx == nil || ctx.Err() == nil {
		code, _ := ClassifyS3Error(err)
		defaultMetrics.IncS3Error(op, code)
	}
	if c.factory != nil {
		c.factory.maybeFailover(ctx, c.endpoint, err)
	}
}

func (c *TenantS3) HeadBucket(ctx context.Context, bucket string) error {
	_, err := c.internalS3.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(bucket),
	})
	c.recordResult(ctx, "head_bucket", err)
	return err
}

func (c *TenantS3) HeadObject(ctx context.Context, bucket, key string) (*ObjectInfo, error) {
	res, err := c.internalS3.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	c.recordResult(ctx, "head_object", err)
	if err != nil {
		return nil, err
	}
	return &ObjectInfo{
		Key:          key,
		ETag:         CleanETag(aws.ToString(res.ETag)),
		Size:         aws.ToInt64(res.ContentLength),
		ContentType:  aws.ToString(res.ContentType),
		LastModified: aws.ToTime(res.LastModified),
	}, nil
}

func (c *TenantS3) Exists(ctx context.Context, bucket, key string) bool {
	_, err := c.HeadObject(ctx, bucket, key)
	return err == nil
}

// CheckWritePermission verifies the caller's S3 credentials actually hold write/delete permission
// under the derived prefix before mutating DB state or enqueuing expensive transcode jobs.
func (c *TenantS3) CheckWritePermission(ctx context.Context, bucket, derivedPrefix string) error {
	probeKey := fmt.Sprintf("%s/.perm-probe-%s", strings.Trim(derivedPrefix, "/"), NewRevID())
	if _, err := c.PutObject(ctx, bucket, probeKey, "application/octet-stream", bytes.NewReader(nil), 0); err != nil {
		return err
	}
	if err := c.DeleteObject(ctx, bucket, probeKey); err != nil {
		// Put succeeded; surface delete permission denial as well
		code, _ := ClassifyS3Error(err)
		if code == http.StatusForbidden {
			return err
		}
	}
	return nil
}

func (c *TenantS3) GetObject(ctx context.Context, bucket, key, rangeHeader string) (*s3.GetObjectOutput, error) {
	in := &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}
	if rangeHeader != "" {
		in.Range = aws.String(rangeHeader)
	}
	out, err := c.internalS3.GetObject(ctx, in)
	c.recordResult(ctx, "get_object", err)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (c *TenantS3) PutObject(ctx context.Context, bucket, key, contentType string, body io.Reader, size int64) (string, error) {
	in := &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   body,
	}
	if contentType != "" {
		in.ContentType = aws.String(contentType)
	}
	if size >= 0 {
		in.ContentLength = aws.Int64(size)
	}
	res, err := c.internalS3.PutObject(ctx, in)
	c.recordResult(ctx, "put_object", err)
	if err != nil {
		return "", err
	}
	return CleanETag(aws.ToString(res.ETag)), nil
}

func (c *TenantS3) PutFile(ctx context.Context, bucket, key, contentType, filePath string) error {
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	_, err = c.PutObject(ctx, bucket, key, contentType, f, st.Size())
	return err
}

// ListSubDirs performs a single Delimiter="/" listing to discover version subdirectories without paginating thousands of segments.
func (c *TenantS3) ListSubDirs(ctx context.Context, bucket, prefix string) (subDirs []string, rootKeys []string, err error) {
	res, err := c.internalS3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket:    aws.String(bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
		MaxKeys:   aws.Int32(200),
	})
	c.recordResult(ctx, "list_subdirs", err)
	if err != nil {
		return nil, nil, err
	}
	for _, cp := range res.CommonPrefixes {
		if p := aws.ToString(cp.Prefix); p != "" {
			subDirs = append(subDirs, p)
		}
	}
	for _, obj := range res.Contents {
		if k := aws.ToString(obj.Key); k != "" {
			rootKeys = append(rootKeys, k)
		}
	}
	return subDirs, rootKeys, nil
}

func (c *TenantS3) ListObjects(ctx context.Context, bucket, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	paginator := s3.NewListObjectsV2Paginator(c.internalS3, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		c.recordResult(ctx, "list_objects", err)
		if err != nil {
			return nil, err
		}
		for _, obj := range page.Contents {
			out = append(out, ObjectInfo{
				Key:          aws.ToString(obj.Key),
				ETag:         CleanETag(aws.ToString(obj.ETag)),
				Size:         aws.ToInt64(obj.Size),
				LastModified: aws.ToTime(obj.LastModified),
			})
		}
	}
	return out, nil
}

func (c *TenantS3) DeleteObject(ctx context.Context, bucket, key string) error {
	_, err := c.internalS3.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	c.recordResult(ctx, "delete_object", err)
	return err
}

func (c *TenantS3) DeletePrefix(ctx context.Context, bucket, prefix string) (int, error) {
	objs, err := c.ListObjects(ctx, bucket, prefix)
	if err != nil {
		return 0, err
	}
	deleted := 0
	for i := 0; i < len(objs); i += 500 {
		end := i + 500
		if end > len(objs) {
			end = len(objs)
		}
		batch := make([]types.ObjectIdentifier, 0, end-i)
		for _, o := range objs[i:end] {
			batch = append(batch, types.ObjectIdentifier{Key: aws.String(o.Key)})
		}
		_, err := c.internalS3.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(bucket),
			Delete: &types.Delete{Objects: batch, Quiet: aws.Bool(true)},
		})
		if err != nil {
			c.recordResult(ctx, "delete_objects", err)
			var lastErr error
			for _, o := range objs[i:end] {
				if derr := c.DeleteObject(ctx, bucket, o.Key); derr == nil {
					deleted++
				} else {
					lastErr = derr
				}
			}
			if lastErr != nil && deleted == 0 {
				return 0, lastErr
			}
			continue
		}
		c.recordResult(ctx, "delete_objects", nil)
		deleted += len(batch)
	}
	return deleted, nil
}

func (c *TenantS3) PresignGet(ctx context.Context, bucket, key string, ttl time.Duration, public bool) (string, error) {
	signer := c.internalSigner
	if public {
		signer = c.publicSigner
	}
	req, err := signer.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}, s3.WithPresignExpires(ttl))
	if err != nil {
		return "", err
	}
	return req.URL, nil
}
