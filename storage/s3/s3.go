package s3

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	s3Client "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/liweiyi88/onedump/fileutil"
	"github.com/liweiyi88/onedump/storage"
)

type rotateClient interface {
	s3Client.ListObjectsV2APIClient
	DeleteObject(ctx context.Context, params *s3Client.DeleteObjectInput, optFns ...func(*s3Client.Options)) (*s3Client.DeleteObjectOutput, error)
}

func NewS3(bucket, key, region, accessKeyId, secretAccessKey, sessionToken string) *S3 {
	s3 := &S3{
		Bucket:          bucket,
		Key:             key,
		Region:          region,
		AccessKeyId:     accessKeyId,
		SecretAccessKey: secretAccessKey,
		SessionToken:    sessionToken,
	}

	return s3
}

type S3 struct {
	Bucket          string
	Key             string
	Region          string `yaml:"region"`
	AccessKeyId     string `yaml:"access-key-id"`
	SecretAccessKey string `yaml:"secret-access-key"`
	SessionToken    string `yaml:"session-token"`
}

func (s3 *S3) createClient() *s3Client.Client {
	var cfg aws.Config
	var err error

	ctx := context.Background()
	if s3.AccessKeyId != "" {
		cfg, err = config.LoadDefaultConfig(ctx,
			config.WithRegion(s3.Region),
			config.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(s3.AccessKeyId, s3.SecretAccessKey, s3.SessionToken),
			))
	} else {
		cfg, err = config.LoadDefaultConfig(ctx, config.WithRegion(s3.Region))
	}

	if err != nil {
		panic(fmt.Sprintf("[s3] failed to load config, %v", err))
	}

	return s3Client.NewFromConfig(cfg)
}

// Download a S3 object content to a local file using streaming
func (s3 *S3) downloadObjectToDir(ctx context.Context, prefix, key, dir string) error {
	client := s3.createClient()

	slog.Debug("[s3] downloading content...", slog.Any("key", key))

	result, err := client.GetObject(ctx, &s3Client.GetObjectInput{
		Bucket: &s3.Bucket,
		Key:    aws.String(key),
	})

	if err != nil {
		return fmt.Errorf("%v unable to get s3 content", err)
	}

	defer func() {
		if err := result.Body.Close(); err != nil {
			slog.Error("[s3] fail to close result body", slog.Any("action", "DownloadContent"), slog.Any("error", err))
		}
	}()

	path := strings.TrimPrefix(key, prefix)
	path = strings.TrimLeft(path, "/")

	localPath := filepath.Join(dir, path)
	err = os.MkdirAll(filepath.Dir(localPath), os.ModePerm)

	if err != nil {
		return fmt.Errorf("[s3] fail to create local folders error: %v", err)
	}

	file, err := os.Create(localPath)
	if err != nil {
		return fmt.Errorf("[s3] fail to create local file for the download content, error: %v", err)
	}

	defer func() {
		if err := file.Close(); err != nil {
			slog.Error("[s3] fail to close file", slog.Any("filename", file.Name()), slog.Any("error", err))
		}
	}()

	_, err = io.Copy(file, result.Body)
	return err
}

func (s3 *S3) Save(reader io.Reader, pathGenerator storage.PathGeneratorFunc) error {
	uploader := manager.NewUploader(s3.createClient())

	key := pathGenerator(s3.Key)

	slog.Debug("[s3] start to upload file to s3 bucket", slog.Any("bucket", s3.Bucket), slog.Any("key", key))

	_, uploadErr := uploader.Upload(context.Background(), &s3Client.PutObjectInput{
		Bucket: aws.String(s3.Bucket),
		Key:    aws.String(key),
		Body:   reader,
	})

	if uploadErr != nil {
		return fmt.Errorf("fail to upload file to S3 bucket: %s, key: %s, error: %w", s3.Bucket, key, uploadErr)
	}

	slog.Debug("[s3] the file has been uploaded to the S3 bucket", slog.Any("bucket", s3.Bucket), slog.Any("key", key))

	return nil
}

// Discard deletes a dump object that was written by an incomplete run.
func (s3 *S3) Discard(key string) error {
	_, err := s3.createClient().DeleteObject(context.Background(), &s3Client.DeleteObjectInput{
		Bucket: aws.String(s3.Bucket),
		Key:    aws.String(key),
	})

	if err != nil {
		return fmt.Errorf("[s3] fail to delete incomplete dump, bucket: %s, key: %s, error: %w", s3.Bucket, key, err)
	}

	return nil
}

// Split the key the same way fileutil.EnsureFileName does when saving, so the listed prefix matches the keys that were written.
// The target is not cleaned, so a key that ends with a separator keeps an empty target and differs from the key without it.
func (s3 *S3) rotationPrefixAndTarget(gzip bool) (string, string) {
	dir, target := filepath.Split(fileutil.EnsureFileSuffix(s3.Key, gzip))

	sep := string(filepath.Separator)
	prefix := filepath.Clean(dir)
	switch {
	case dir == "" || prefix == ".":
		prefix = ""
	case !strings.HasSuffix(prefix, sep):
		prefix += sep
	}

	return prefix, target
}

// RetentionNamespace identifies the objects that Rotate considers for this destination.
func (s3 *S3) RetentionNamespace(gzip bool) string {
	prefix, target := s3.rotationPrefixAndTarget(gzip)

	return "s3:" + s3.Bucket + "/" + prefix + target
}

// WrittenNamespace identifies the object that a save without the unique option writes. S3 keys are opaque strings, so the key is not cleaned.
func (s3 *S3) WrittenNamespace(gzip bool) string {
	return "s3:" + s3.Bucket + "/" + fileutil.EnsureFileSuffix(s3.Key, gzip)
}

// Rotate deletes the oldest unique dump objects next to the configured key, keeping the newest `keep` objects.
func (s3 *S3) Rotate(keep int, gzip bool, written string) error {
	return s3.rotate(context.Background(), s3.createClient(), keep, gzip, filepath.Base(written))
}

func (s3 *S3) rotate(ctx context.Context, client rotateClient, keep int, gzip bool, newest string) error {
	prefix, target := s3.rotationPrefixAndTarget(gzip)
	sep := string(filepath.Separator)

	paginator := s3Client.NewListObjectsV2Paginator(client, &s3Client.ListObjectsV2Input{
		Bucket:    aws.String(s3.Bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String(sep),
	})

	isDump := storage.IsDumpName(target)

	var names []string
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("[s3] fail to list objects for rotation, error: %w", err)
		}

		for _, object := range page.Contents {
			name := strings.TrimPrefix(aws.ToString(object.Key), prefix)
			if isDump(name) {
				names = append(names, name)
			}
		}
	}

	for _, name := range storage.ExpiredDumps(names, target, keep, newest) {
		objectKey := prefix + name

		slog.Debug("[s3] deleting rotated dump object", slog.Any("bucket", s3.Bucket), slog.Any("key", objectKey))

		_, err := client.DeleteObject(ctx, &s3Client.DeleteObjectInput{
			Bucket: aws.String(s3.Bucket),
			Key:    aws.String(objectKey),
		})

		if err != nil {
			return fmt.Errorf("[s3] fail to delete old dump, bucket: %s, key: %s, error: %w", s3.Bucket, objectKey, err)
		}
	}

	return nil
}

func (s3 *S3) DownloadObjects(ctx context.Context, prefix, dir string) error {
	client := s3.createClient()

	paginator := s3Client.NewListObjectsV2Paginator(client, &s3Client.ListObjectsV2Input{
		Bucket: aws.String(s3.Bucket),
		Prefix: aws.String(prefix),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)

		if err != nil {
			return fmt.Errorf("[s3] fail to get next page while downloading, error: %v", err)
		}

		for _, object := range page.Contents {
			key := aws.ToString(object.Key)

			if key == "" || strings.HasSuffix(key, "/") {
				// skip empty keys and directory placeholders
				continue
			}

			err := s3.downloadObjectToDir(ctx, prefix, key, dir)

			if err != nil {
				return fmt.Errorf("[s3] fail to download content, file key: %s, error: %v", key, err)
			}
		}
	}

	return nil
}

// Read full S3 object content into memory
func (s3 *S3) GetContent(ctx context.Context) ([]byte, error) {
	client := s3.createClient()

	result, err := client.GetObject(ctx, &s3Client.GetObjectInput{
		Bucket: &s3.Bucket,
		Key:    &s3.Key,
	})

	if err != nil {
		return nil, fmt.Errorf("%v unable to get s3 content", err)
	}

	defer func() {
		if err := result.Body.Close(); err != nil {
			slog.Error("[s3] fail to close result body", slog.Any("action", "GetContent"), slog.Any("error", err))
		}
	}()

	return io.ReadAll(result.Body)
}
