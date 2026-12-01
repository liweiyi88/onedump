package s3

import (
	"context"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3Client "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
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

type fakeRotateClient struct {
	keys    []string
	deleted []string
	prefix  string
}

func (f *fakeRotateClient) ListObjectsV2(ctx context.Context, params *s3Client.ListObjectsV2Input, optFns ...func(*s3Client.Options)) (*s3Client.ListObjectsV2Output, error) {
	f.prefix = aws.ToString(params.Prefix)

	var contents []types.Object
	for _, key := range f.keys {
		if strings.HasPrefix(key, f.prefix) && !strings.Contains(strings.TrimPrefix(key, f.prefix), "/") {
			contents = append(contents, types.Object{Key: aws.String(key)})
		}
	}

	return &s3Client.ListObjectsV2Output{Contents: contents}, nil
}

func (f *fakeRotateClient) DeleteObject(ctx context.Context, params *s3Client.DeleteObjectInput, optFns ...func(*s3Client.Options)) (*s3Client.DeleteObjectOutput, error) {
	f.deleted = append(f.deleted, aws.ToString(params.Key))
	return &s3Client.DeleteObjectOutput{}, nil
}

func TestRotate(t *testing.T) {
	keys := []string{
		"backup/20240101000000-dump.sql.gz",
		"backup/20240103000000-dump.sql.gz",
		"backup/20240102000000-dump.sql.gz",
		"backup/20240101000000-other.sql.gz",
		"backup/nested/20240101000000-dump.sql.gz",
		"20240101000000-dump.sql.gz",
	}

	tests := []struct {
		name    string
		keep    int
		deleted []string
	}{
		{"fewer dumps than the limit", 5, nil},
		{"exactly the limit", 3, nil},
		{"more dumps than the limit", 1, []string{"backup/20240102000000-dump.sql.gz", "backup/20240101000000-dump.sql.gz"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &fakeRotateClient{keys: keys}
			s3 := &S3{Bucket: "onedump", Key: "backup/dump.sql"}

			assert.NoError(t, s3.rotate(context.Background(), client, tt.keep, true))
			assert.Equal(t, "backup/", client.prefix)
			assert.Equal(t, tt.deleted, client.deleted)
		})
	}

	t.Run("key without a directory", func(t *testing.T) {
		client := &fakeRotateClient{keys: keys}
		s3 := &S3{Bucket: "onedump", Key: "dump.sql"}

		assert.NoError(t, s3.rotate(context.Background(), client, 1, true))
		assert.Equal(t, "", client.prefix)
		assert.Empty(t, client.deleted)
	})
}
