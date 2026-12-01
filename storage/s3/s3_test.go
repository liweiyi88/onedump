package s3

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3Client "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/liweiyi88/onedump/fileutil"
	"github.com/liweiyi88/onedump/storage"
	"github.com/stretchr/testify/assert"
)

func TestNewS3(t *testing.T) {
	assert := assert.New(t)
	expectedBucket := "onedump"
	expectedKey := "/backup/dump.sql"
	expectedRegion := "ap-southeast-2"
	expectedAccessKeyId := "accessKey"
	expectedSecretKey := "secret"

	s3 := NewS3(expectedBucket, expectedKey, expectedRegion, expectedAccessKeyId, expectedSecretKey, "")

	assert.Equal(expectedBucket, s3.Bucket)
	assert.Equal(expectedKey, s3.Key)
	assert.Equal(expectedRegion, s3.Region)
	assert.Equal(expectedAccessKeyId, s3.AccessKeyId)
	assert.Equal(expectedSecretKey, s3.SecretAccessKey)
}

func TestSave(t *testing.T) {
	s3 := &S3{
		Bucket:          "onedump",
		Key:             "/backup/dump.sql",
		Region:          "ap-southeast-2",
		AccessKeyId:     "none",
		SecretAccessKey: "none",
	}

	reader := strings.NewReader("hello s3")
	err := s3.Save(reader, storage.PathGenerator(true, true))

	assert.True(t, strings.Contains(err.Error(), "InvalidAccessKeyId"))
}

func TestGetContent(t *testing.T) {
	s3 := &S3{
		Bucket:          "onedump",
		Key:             "/backup/dump.sql",
		Region:          "ap-southeast-2",
		AccessKeyId:     "none",
		SecretAccessKey: "none",
	}

	_, err := s3.GetContent(context.Background())
	assert.True(t, strings.Contains(err.Error(), "InvalidAccessKeyId"))
}

func TestCreateClient(t *testing.T) {
	s3 := NewS3("", "", "ap-southeast-2", "", "", "")
	assert.NotPanics(t, func() {
		s3.createClient()
	})

	s3 = NewS3("", "", "ap-southeast-2", "accessKey", "", "")
	assert.NotPanics(t, func() {
		s3.createClient()
	})
}

// fakeRotateClient serves keys in pages of pageSize, like S3 does, so pagination is exercised.
type fakeRotateClient struct {
	keys     []string
	pageSize int
	deleted  []string
	prefix   string
	delim    string
}

func (f *fakeRotateClient) ListObjectsV2(ctx context.Context, params *s3Client.ListObjectsV2Input, optFns ...func(*s3Client.Options)) (*s3Client.ListObjectsV2Output, error) {
	f.prefix = aws.ToString(params.Prefix)
	f.delim = aws.ToString(params.Delimiter)

	var matched []string
	for _, key := range f.keys {
		if strings.HasPrefix(key, f.prefix) && !strings.Contains(strings.TrimPrefix(key, f.prefix), f.delim) {
			matched = append(matched, key)
		}
	}

	start := 0
	if params.ContinuationToken != nil {
		start, _ = strconv.Atoi(aws.ToString(params.ContinuationToken))
	}

	end := min(start+f.pageSize, len(matched))

	var contents []types.Object
	for _, key := range matched[start:end] {
		contents = append(contents, types.Object{Key: aws.String(key)})
	}

	out := &s3Client.ListObjectsV2Output{Contents: contents, IsTruncated: aws.Bool(end < len(matched))}
	if end < len(matched) {
		out.NextContinuationToken = aws.String(strconv.Itoa(end))
	}

	return out, nil
}

func (f *fakeRotateClient) DeleteObject(ctx context.Context, params *s3Client.DeleteObjectInput, optFns ...func(*s3Client.Options)) (*s3Client.DeleteObjectOutput, error) {
	f.deleted = append(f.deleted, aws.ToString(params.Key))
	return &s3Client.DeleteObjectOutput{}, nil
}

func TestRotate(t *testing.T) {
	// Keys are built like Save does (filepath.Join), so the test also holds on Windows.
	k := func(parts ...string) string { return filepath.Join(parts...) }
	sep := string(filepath.Separator)

	keys := []string{
		k("backup", "20240101000000-dump.sql.gz"),
		k("backup", "20240103000000-dump.sql.gz"),
		k("backup", "20240102000000-dump.sql.gz"),
		k("backup", "20240101000000-other.sql.gz"),
		k("backup", "nested", "20240101000000-dump.sql.gz"),
		"20240101000000-dump.sql.gz",
	}

	tests := []struct {
		name    string
		keep    int
		deleted []string
	}{
		{"fewer dumps than the limit", 5, nil},
		{"exactly the limit", 3, nil},
		{"more dumps than the limit", 1, []string{k("backup", "20240102000000-dump.sql.gz"), k("backup", "20240101000000-dump.sql.gz")}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeRotateClient{keys: keys, pageSize: 1}
			s3 := &S3{Bucket: "onedump", Key: "backup/dump.sql"}

			assert.NoError(t, s3.rotate(context.Background(), client, tt.keep, true, "20240103000000-dump.sql.gz"))
			assert.Equal(t, "backup"+sep, client.prefix)
			assert.Equal(t, tt.deleted, client.deleted)
		})
	}

	t.Run("dumps newer than the stored one are left alone", func(t *testing.T) {
		withNewer := append([]string{k("backup", "99991231235959-dump.sql.gz")}, keys...)
		client := &fakeRotateClient{keys: withNewer, pageSize: 10}
		s3 := &S3{Bucket: "onedump", Key: "backup/dump.sql"}

		assert.NoError(t, s3.rotate(context.Background(), client, 1, true, "20240103000000-dump.sql.gz"))
		assert.Equal(t, []string{k("backup", "20240102000000-dump.sql.gz"), k("backup", "20240101000000-dump.sql.gz")}, client.deleted)
	})

	t.Run("dumps beyond the first page are rotated", func(t *testing.T) {
		var many []string
		for i := 1; i <= 25; i++ {
			many = append(many, k("backup", fmt.Sprintf("202401%02d000000-dump.sql.gz", i)))
		}

		client := &fakeRotateClient{keys: many, pageSize: 10}
		s3 := &S3{Bucket: "onedump", Key: "backup/dump.sql"}

		assert.NoError(t, s3.rotate(context.Background(), client, 20, true, "20240125000000-dump.sql.gz"))
		assert.Len(t, client.deleted, 5)
		assert.Equal(t, k("backup", "20240105000000-dump.sql.gz"), client.deleted[0])
		assert.Equal(t, k("backup", "20240101000000-dump.sql.gz"), client.deleted[4])
	})

	t.Run("prefix matches the keys Save writes", func(t *testing.T) {
		for _, key := range []string{"dump.sql", "./dump.sql", "backup//dump.sql", "/backup/dump.sql", "/dump.sql"} {
			saved := fileutil.EnsureFileName(key, true, true)
			dir, _ := filepath.Split(saved)

			client := &fakeRotateClient{keys: []string{saved}, pageSize: 10}
			s3 := &S3{Bucket: "onedump", Key: key}

			assert.NoError(t, s3.rotate(context.Background(), client, 1, true, filepath.Base(saved)))
			assert.Equal(t, dir, client.prefix, key)
			assert.Empty(t, client.deleted, key)
		}
	})

	t.Run("key ending with a separator and no gzip", func(t *testing.T) {
		old := k("backup", "20240101000000-")
		newest := k("backup", "20240102000000-")

		client := &fakeRotateClient{keys: []string{old, newest}, pageSize: 10}
		s3 := &S3{Bucket: "onedump", Key: "backup" + sep}

		assert.NoError(t, s3.rotate(context.Background(), client, 1, false, "20240102000000-"))
		assert.Equal(t, []string{old}, client.deleted)
	})
}

func TestRetentionNamespace(t *testing.T) {
	base := &S3{Bucket: "bucket", Key: "backup/db.sql"}

	assert.Equal(t, base.RetentionNamespace(true), (&S3{Bucket: "bucket", Key: "backup//db.sql.gz"}).RetentionNamespace(false))
	assert.NotEqual(t, (&S3{Bucket: "bucket", Key: "backup"}).RetentionNamespace(false), (&S3{Bucket: "bucket", Key: "backup/"}).RetentionNamespace(false), "a key with a trailing separator writes into a different prefix")
	assert.NotEqual(t, base.RetentionNamespace(false), (&S3{Bucket: "other", Key: "backup/db.sql"}).RetentionNamespace(false))
	assert.NotEqual(t, base.RetentionNamespace(false), (&S3{Bucket: "bucket", Key: "backup/other.sql"}).RetentionNamespace(false))
}
