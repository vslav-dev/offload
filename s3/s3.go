// Package s3 is an offload.Storage on S3-compatible storage (AWS S3, Backblaze B2, ...).
//
// Every upload carries Content-MD5, so the storage itself rejects bytes that changed on the way;
// afterwards the object's size and ETag (MD5 for single-part uploads) are checked.
package s3

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	awssdk "github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/vslav-dev/offload"
	"github.com/vslav-dev/offload/internal/transfer"
)

// Config of a Client. Region, Bucket and the key pair are required.
type Config struct {
	Region          string
	Bucket          string
	Endpoint        string // empty: AWS
	ForcePathStyle  bool
	StorageClass    string // empty: the bucket default
	AccessKeyID     string
	SecretAccessKey string

	StallTimeout  time.Duration // abort an upload when no bytes went out this long; zero: 2 min
	ProgressEvery time.Duration // log the progress of an upload this often; zero: 1 min
	Logger        *slog.Logger  // nil: slog.Default()
}

type Client struct {
	bucket       string
	storageClass string
	inner        *awss3.Client
	watch        transfer.Options // Name and Size are set per upload
}

func New(cfg Config) (*Client, error) {
	if cfg.Region == "" || cfg.Bucket == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, errors.New("s3: region, bucket, access key id and secret access key are required")
	}
	options := awss3.Options{
		Region:       cfg.Region,
		UsePathStyle: cfg.ForcePathStyle,
		Credentials:  credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, ""),
	}
	if cfg.Endpoint != "" {
		options.BaseEndpoint = awssdk.String(cfg.Endpoint)
	}
	watch := transfer.Options{StallAfter: cfg.StallTimeout, ProgressEvery: cfg.ProgressEvery, Logger: cfg.Logger}
	if watch.StallAfter <= 0 {
		watch.StallAfter = 2 * time.Minute
	}
	if watch.ProgressEvery <= 0 {
		watch.ProgressEvery = time.Minute
	}
	if watch.Logger == nil {
		watch.Logger = slog.Default()
	}
	return &Client{bucket: cfg.Bucket, storageClass: cfg.StorageClass, inner: awss3.New(options), watch: watch}, nil
}

// Key turns a remote path into an object key: the folder part is a key prefix, leading slashes are dropped.
func Key(remotePath string) string {
	return strings.TrimLeft(remotePath, "/")
}

// Put uploads localPath as the object remotePath (see Key) and checks the stored object.
// An identical object already there counts as done; a different one is ErrMismatch and is left untouched.
func (c *Client) Put(ctx context.Context, localPath, remotePath string, digest offload.Digest) (bool, error) {
	key := Key(remotePath)

	existing, err := c.head(ctx, key)
	if err != nil {
		return false, err
	}
	if existing != nil {
		return false, compare(existing, digest, key)
	}

	md5Bytes, err := hex.DecodeString(digest.MD5)
	if err != nil {
		return false, fmt.Errorf("bad md5 %q: %w", digest.MD5, err)
	}
	file, err := os.Open(localPath)
	if err != nil {
		return false, err
	}
	defer file.Close()

	// A stalled upload fails the Put (the SDK does not retry a cancelled request); the caller tries again later.
	watch := c.watch
	watch.Name, watch.Size = key, digest.Size
	err = transfer.Send(ctx, file, watch, func(ctx context.Context, body io.ReadSeeker) error {
		input := &awss3.PutObjectInput{
			Bucket:        awssdk.String(c.bucket),
			Key:           awssdk.String(key),
			Body:          body,
			ContentLength: awssdk.Int64(digest.Size),
			ContentMD5:    awssdk.String(base64.StdEncoding.EncodeToString(md5Bytes)),
		}
		if c.storageClass != "" {
			input.StorageClass = types.StorageClass(c.storageClass)
		}
		_, err := c.inner.PutObject(ctx, input)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("put %s: %w", key, err)
	}

	stored, err := c.head(ctx, key)
	if err != nil {
		return true, err
	}
	if stored == nil {
		return true, fmt.Errorf("%w: %s is missing right after the upload", offload.ErrMismatch, key)
	}
	return true, compare(stored, digest, key)
}

type object struct {
	size int64
	etag string
}

// head returns the object, or nil when there is none.
func (c *Client) head(ctx context.Context, key string) (*object, error) {
	out, err := c.inner.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: awssdk.String(c.bucket), Key: awssdk.String(key)})
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("head %s: %w", key, err)
	}
	return &object{size: awssdk.ToInt64(out.ContentLength), etag: strings.Trim(awssdk.ToString(out.ETag), `"`)}, nil
}

// compare checks the size and, for single-part objects (ETag without "-"), the MD5.
func compare(o *object, d offload.Digest, key string) error {
	if o.size != d.Size || (!strings.Contains(o.etag, "-") && !strings.EqualFold(o.etag, d.MD5)) {
		return fmt.Errorf("%w: %s (remote %d bytes, etag %s; local %d bytes, md5 %s)", offload.ErrMismatch, key, o.size, o.etag, d.Size, d.MD5)
	}
	return nil
}
