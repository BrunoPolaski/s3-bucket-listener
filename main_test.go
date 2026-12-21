package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func newTestClient(t *testing.T) *s3.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("a,b"))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("S3_BUCKET", "bucket")

	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(old) })

	return s3.New(s3.Options{
		Region:                     "sa-east-1",
		BaseEndpoint:               aws.String(srv.URL),
		UsePathStyle:               true,
		Credentials:                credentials.NewStaticCredentialsProvider("k", "s", ""),
		ResponseChecksumValidation: aws.ResponseChecksumValidationUnset,
		HTTPClient:                 srv.Client(),
	})
}

func TestFolderMarkerCreatesDirectory(t *testing.T) {
	client := newTestClient(t)

	if err := downloadFile(client, "reports/"); err != nil {
		t.Fatal(err)
	}

	if info, err := os.Stat("reports"); err != nil || !info.IsDir() {
		t.Fatalf("directory missing: %v", err)
	}
}

func TestFileInsideFolderIsDownloaded(t *testing.T) {
	client := newTestClient(t)

	if err := downloadFile(client, "reports/"); err != nil {
		t.Fatal(err)
	}
	if err := downloadFile(client, "reports/a.csv"); err != nil {
		t.Fatal(err)
	}

	if b, err := os.ReadFile("reports/a.csv"); err != nil || string(b) != "a,b" {
		t.Fatalf("got %q %v", b, err)
	}
}

func TestCreateErrorIsReturnedNotFatal(t *testing.T) {
	client := newTestClient(t)
	if err := os.Mkdir("readonly", 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod("readonly", 0o700) })

	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}

	if err := downloadFile(client, "readonly/a.csv"); err == nil {
		t.Fatal("expected an error")
	}
	if err := downloadFile(client, "b.csv"); err != nil {
		t.Fatal(err)
	}
}
