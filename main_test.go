package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func newTestClient(t *testing.T, handler http.HandlerFunc) *s3.Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	t.Setenv("S3_BUCKET", "bucket")
	chdirTemp(t)

	return s3.New(s3.Options{
		Region:                     "sa-east-1",
		BaseEndpoint:               aws.String(srv.URL),
		UsePathStyle:               true,
		Credentials:                credentials.NewStaticCredentialsProvider("k", "s", ""),
		ResponseChecksumValidation: aws.ResponseChecksumValidationUnset,
		HTTPClient:                 srv.Client(),
	})
}

func chdirTemp(t *testing.T) {
	t.Helper()
	old, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chdir(old) })
}

func keys(ks ...string) []types.Object {
	var out []types.Object
	for _, k := range ks {
		out = append(out, types.Object{Key: aws.String(k)})
	}
	return out
}

func TestFailedDownloadLeavesNoFileAndIsRetried(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	var gets atomic.Int32
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		if fail.Load() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Write([]byte("hello"))
	})
	done := map[string]bool{}

	downloadNew(client, keys("a.txt"), done)

	if _, err := os.Stat("a.txt"); !os.IsNotExist(err) {
		t.Fatalf("partial file left: %v", err)
	}
	if done["a.txt"] {
		t.Fatal("failed key marked as done")
	}

	fail.Store(false)
	downloadNew(client, keys("a.txt"), done)

	if b, err := os.ReadFile("a.txt"); err != nil || string(b) != "hello" {
		t.Fatalf("got %q %v", b, err)
	}
	if !done["a.txt"] {
		t.Fatal("successful key not marked as done")
	}
}

func TestSuccessfulDownloadIsNotRepeated(t *testing.T) {
	var gets atomic.Int32
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		w.Write([]byte("hello"))
	})
	done := map[string]bool{}

	downloadNew(client, keys("a.txt"), done)
	after := gets.Load()
	downloadNew(client, keys("a.txt"), done)

	if after == 0 || gets.Load() != after {
		t.Fatalf("requests: first=%d total=%d", after, gets.Load())
	}
}

func csvHandler(w http.ResponseWriter, r *http.Request) {
	w.Write([]byte("a,b"))
}

func TestFolderMarkerCreatesDirectory(t *testing.T) {
	client := newTestClient(t, csvHandler)

	if err := downloadFile(client, "reports/"); err != nil {
		t.Fatal(err)
	}

	if info, err := os.Stat("reports"); err != nil || !info.IsDir() {
		t.Fatalf("directory missing: %v", err)
	}
}

func TestFileInsideFolderIsDownloaded(t *testing.T) {
	client := newTestClient(t, csvHandler)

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
	client := newTestClient(t, csvHandler)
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

func TestStalePartFileIsReplacedAndFinalPathAppearsOnlyWhenComplete(t *testing.T) {
	var sawFinal atomic.Bool
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if _, err := os.Stat("a.txt"); err == nil {
			sawFinal.Store(true)
		}
		w.Write([]byte("hello"))
	})
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tmpDir+"/a.txt", []byte("tru"), 0o644); err != nil {
		t.Fatal(err)
	}

	downloadNew(client, keys("a.txt"), map[string]bool{})

	if sawFinal.Load() {
		t.Fatal("final path existed during download")
	}
	if b, err := os.ReadFile("a.txt"); err != nil || string(b) != "hello" {
		t.Fatalf("got %q %v", b, err)
	}
	if _, err := os.Stat(tmpDir + "/a.txt"); !os.IsNotExist(err) {
		t.Fatalf("part file left: %v", err)
	}
}

func TestPartKeyIsKeptWhenBaseKeyAppearsLater(t *testing.T) {
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(strings.TrimPrefix(r.URL.Path, "/")))
	})
	downloaded := map[string]bool{}

	downloadNew(client, keys("a.txt.part"), downloaded)
	downloadNew(client, keys("a.txt", "a.txt.part"), downloaded)

	for _, name := range []string{"a.txt", "a.txt.part"} {
		if _, err := os.Stat(name); err != nil {
			t.Fatalf("%s missing: %v", name, err)
		}
	}
}

func TestKeyOutsideDownloadDirectoryIsRefused(t *testing.T) {
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("bad"))
	})
	if err := os.WriteFile("a.txt", []byte("good"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir("sub", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir("sub"); err != nil {
		t.Fatal(err)
	}

	for _, key := range []string{"../a.txt", "/abs/a.txt"} {
		if err := downloadFile(client, key); err == nil {
			t.Fatalf("expected error for key %s", key)
		}
	}

	if b, err := os.ReadFile("../a.txt"); err != nil || string(b) != "good" {
		t.Fatalf("a.txt changed: %q %v", b, err)
	}
}

func TestKeyChangedByCleaningIsRefused(t *testing.T) {
	client := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("bad"))
	})
	if err := os.WriteFile("a.txt", []byte("good"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := downloadFile(client, "x/../a.txt"); err == nil {
		t.Fatal("expected error for key x/../a.txt")
	}

	if b, err := os.ReadFile("a.txt"); err != nil || string(b) != "good" {
		t.Fatalf("a.txt changed: %q %v", b, err)
	}
}
