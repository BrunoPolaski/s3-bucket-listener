package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/joho/godotenv"
)

const tmpDir = ".s3-listener-tmp"

func main() {
	if err := godotenv.Load(); err != nil {
		log.Fatal(err)
	}

	cfg, err := config.LoadDefaultConfig(context.TODO(), config.WithRegion("sa-east-1"))
	if err != nil {
		log.Fatal(err)
	}

	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(os.Getenv("S3_URL"))
		o.UsePathStyle = true
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationUnset
	})

	var output *s3.ListObjectsV2Output
	var objects []types.Object
	var downloadedFiles = make(map[string]bool)

	fmt.Printf("Listening bucket %s...\n", os.Getenv("S3_BUCKET"))
	for {
		objectPaginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
			Bucket: aws.String(os.Getenv("S3_BUCKET")),
		})

		for objectPaginator.HasMorePages() {
			output, err = objectPaginator.NextPage(context.TODO())
			if err != nil {
				var noBucket *types.NoSuchBucket
				if errors.As(err, &noBucket) {
					log.Printf("Bucket %s does not exist.\n", os.Getenv("S3_BUCKET"))
					err = noBucket
				}
				break
			} else {
				objects = append(objects, output.Contents...)
			}
		}

		downloadNew(client, objects, downloadedFiles)

		objects = nil

		time.Sleep(5 * time.Second)
	}
}

func downloadNew(client *s3.Client, objects []types.Object, downloaded map[string]bool) {
	for _, object := range objects {
		if downloaded[*object.Key] || strings.HasPrefix(*object.Key, tmpDir+"/") {
			continue
		}

		if err := downloadFile(client, *object.Key); err != nil {
			log.Printf("Error downloading file %s: %v", *object.Key, err)
			continue
		}

		downloaded[*object.Key] = true
	}
}

func downloadFile(client *s3.Client, key string) error {
	if !filepath.IsLocal(key) || filepath.Clean(key) != strings.TrimSuffix(key, "/") {
		return fmt.Errorf("refusing key outside the download directory: %s", key)
	}

	//check if the file already exists
	if _, err := os.Stat(key); err == nil {
		return nil
	}

	if strings.HasSuffix(key, "/") {
		if err := os.MkdirAll(key, os.ModePerm); err != nil {
			return fmt.Errorf("failed to create directory %s: %w", key, err)
		}

		return nil
	}

	if getParentDir(key) != "" {
		if err := os.MkdirAll(getParentDir(key), os.ModePerm); err != nil {
			return fmt.Errorf("failed to create directories for %s: %w", key, err)
		}
	}

	partPath := filepath.Join(tmpDir, key)
	if err := os.MkdirAll(filepath.Dir(partPath), os.ModePerm); err != nil {
		return fmt.Errorf("failed to create temp directory for %s: %w", key, err)
	}

	file, err := os.Create(partPath)
	if err != nil {
		return fmt.Errorf("failed to create file %s: %w", partPath, err)
	}

	fmt.Printf("Downloading file %s...\n", key)
	downloader := manager.NewDownloader(client)
	_, err = downloader.Download(context.TODO(), file, &s3.GetObjectInput{
		Bucket: aws.String(os.Getenv("S3_BUCKET")),
		Key:    aws.String(key),
	})
	if err != nil {
		file.Close()
		os.Remove(partPath)
		return fmt.Errorf("failed to download file %s: %w", key, err)
	}

	if err := file.Close(); err != nil {
		os.Remove(partPath)
		return fmt.Errorf("failed to write file %s: %w", key, err)
	}

	if err := os.Rename(partPath, key); err != nil {
		os.Remove(partPath)
		return fmt.Errorf("failed to finalize file %s: %w", key, err)
	}

	fmt.Printf("Download succeeded.\n\n")

	return nil
}

func getParentDir(key string) string {
	lastSlash := len(key) - len(key[strings.LastIndex(key, "/")+1:])
	if lastSlash > 0 {
		return key[:lastSlash]
	}
	return ""
}
