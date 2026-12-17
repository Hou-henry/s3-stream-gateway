package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

type ObjectInfo struct {
	Key          string
	ETag         string
	Size         int64
	ContentType  string
	LastModified time.Time
}

type S3Factory struct {
	cfg            *Config
	activeEndpoint string
	httpClient     *http.Client
}

type TenantS3 struct {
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
		ExpectContinueTimeout: 1 * time.Second,
	}

	active := cfg.S3Endpoints[0]
	for _, ep := range cfg.S3Endpoints {
		if tcpReachable(ep, 2*time.Second) {
			active = ep
			break
		}
		log.Printf("[gateway/s3] endpoint %s unreachable during startup probe", ep)
	}
	log.Printf("[gateway/s3] active internal S3 endpoint: %s (public presign: %s)", active, cfg.S3PublicEndpoint)

	return &S3Factory{
		cfg:            cfg,
		activeEndpoint: active,
		httpClient:     &http.Client{Transport: tr},
	}
}

func (f *S3Factory) ActiveEndpoint() string { return f.activeEndpoint }
func (f *S3Factory) Endpoints() []string    { return f.cfg.S3Endpoints }

func (f *S3Factory) ForCreds(ctx context.Context, ak, sk string) (*TenantS3, error) {
	if strings.TrimSpace(ak) == "" || strings.TrimSpace(sk) == "" {
		return nil, fmt.Errorf("missing S3 credentials")
	}
	intCli, err := f.buildClient(ctx, f.activeEndpoint, ak, sk)
	if err != nil {
		return nil, err
	}
	pubEP := f.cfg.S3PublicEndpoint
	if pubEP == "" {
		pubEP = f.activeEndpoint
	}
	pubCli := intCli
	if pubEP != f.activeEndpoint {
		pubCli, err = f.buildClient(ctx, pubEP, ak, sk)
		if err != nil {
			return nil, err
		}
	}
	return &TenantS3{
		internalS3:     intCli,
		internalSigner: s3.NewPresignClient(intCli),
		publicSigner:   s3.NewPresignClient(pubCli),
	}, nil
}

func (f *S3Factory) buildClient(ctx context.Context, endpoint, ak, sk string) (*s3.Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(
		ctx,
		awsconfig.WithRegion(f.cfg.S3Region),
		awsconfig.WithHTTPClient(f.httpClient),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(ak, sk, ""),
		),
	)
	if err != nil {
		return nil, err
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = f.cfg.S3UsePathStyle
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	}), nil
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

// ClassifyS3Error maps S3 IAM / NotFound errors to clean HTTP status codes without leaking credentials.
func ClassifyS3Error(err error) (int, string) {
	if err == nil {
		return http.StatusOK, ""
	}
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		code := respErr.HTTPStatusCode()
		switch code {
		case http.StatusForbidden, http.StatusUnauthorized:
			return http.StatusForbidden, "S3 access denied (invalid credentials or no bucket permission)"
		case http.StatusNotFound:
			return http.StatusNotFound, "S3 bucket or object not found"
		}
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		ec := strings.ToLower(apiErr.ErrorCode())
		if strings.Contains(ec, "accessdenied") || strings.Contains(ec, "invalidaccesskey") || strings.Contains(ec, "signature") {
			return http.StatusForbidden, "S3 access denied (" + apiErr.ErrorCode() + ")"
		}
		if strings.Contains(ec, "nosuch") || strings.Contains(ec, "notfound") {
			return http.StatusNotFound, "S3 resource not found (" + apiErr.ErrorCode() + ")"
		}
	}
	msg := err.Error()
	if strings.Contains(msg, "403") || strings.Contains(strings.ToLower(msg), "accessdenied") {
		return http.StatusForbidden, "S3 access denied"
	}
	if strings.Contains(msg, "404") || strings.Contains(strings.ToLower(msg), "notfound") {
		return http.StatusNotFound, "S3 object or bucket not found"
	}
	return http.StatusBadGateway, "S3 request failed"
}

func (c *TenantS3) HeadBucket(ctx context.Context, bucket string) error {
	_, err := c.internalS3.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(bucket),
	})
	return err
}

func (c *TenantS3) HeadObject(ctx context.Context, bucket, key string) (*ObjectInfo, error) {
	res, err := c.internalS3.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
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

func (c *TenantS3) GetObject(ctx context.Context, bucket, key, rangeHeader string) (*s3.GetObjectOutput, error) {
	in := &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}
	if rangeHeader != "" {
		in.Range = aws.String(rangeHeader)
	}
	return c.internalS3.GetObject(ctx, in)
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

func (c *TenantS3) ListObjects(ctx context.Context, bucket, prefix string) ([]ObjectInfo, error) {
	var out []ObjectInfo
	paginator := s3.NewListObjectsV2Paginator(c.internalS3, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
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
			for _, o := range objs[i:end] {
				if derr := c.DeleteObject(ctx, bucket, o.Key); derr == nil {
					deleted++
				}
			}
			continue
		}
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
