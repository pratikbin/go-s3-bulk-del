package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// WorkerParams holds configuration for the deletion worker
type WorkerParams struct {
	Client     *s3.Client
	Bucket     string
	BufferSize int
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if value, ok := os.LookupEnv(key); ok {
		if i, err := strconv.Atoi(value); err == nil {
			return i
		}
	}
	return fallback
}

func main() {
	// --- CONFIGURATION ---
	// Security Best Practice: Credentials loaded from Environment Variables
	bucketName := getEnv("S3_BUCKET", "argus")
	region := getEnv("S3_REGION", "fsn1")
	endpoint := getEnv("S3_ENDPOINT", "https://fsn1.your-objectstorage.com")
	accessKey := getEnv("S3_ACCESS_KEY", "")
	secretKey := getEnv("S3_SECRET_KEY", "")

	if accessKey == "" || secretKey == "" {
		log.Fatal("Error: S3_ACCESS_KEY and S3_SECRET_KEY environment variables are required.")
	}

	concurrency := getEnvInt("WORKER_COUNT", 20) // Optimized concurrency

	ctx := context.Background()

	// --- HTTP CLIENT OPTIMIZATION ---
	// Create a custom transport to reuse connections effectively across workers
	transport := &http.Transport{
		MaxIdleConns:        concurrency,
		MaxIdleConnsPerHost: concurrency,
	}
	httpClient := &http.Client{Transport: transport}

	cfg := s3.Options{
		Region:       region,
		BaseEndpoint: aws.String(endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		HTTPClient:   httpClient,
	}
	client := s3.New(cfg)

	// --- PIPELINE SETUP ---
	// Channel to transport object IDs from the Listers to the Deleters
	// Buffer size helps decouple listing speed from deletion speed
	deleteQueue := make(chan types.ObjectIdentifier, 2000)
	var totalDeleted atomic.Int64
	var totalErrors atomic.Int64
	var wg sync.WaitGroup

	log.Printf("Starting scan of bucket '%s' (%s) for *.jpg files...", bucketName, region)
	log.Printf("Using %d concurrent workers.", concurrency)

	// --- CONSUMERS: START THE DELETION WORKERS ---
	// We spawn multiple workers to delete chunks in parallel for maximum speed
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			buffer := make([]types.ObjectIdentifier, 0, 1000)

			// Helper to flush buffer
			flush := func() {
				if len(buffer) == 0 {
					return
				}
				out, err := client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
					Bucket: aws.String(bucketName),
					Delete: &types.Delete{
						Objects: buffer,
						Quiet:   aws.Bool(true),
					},
				})

				if err != nil {
					// Transport or Service error (e.g., network down)
					log.Printf("[Worker %d] Critical error deleting batch: %v", workerID, err)
					totalErrors.Add(int64(len(buffer)))
				} else {
					// Check for partial errors (individual objects failing)
					failedCount := int64(len(out.Errors))
					if failedCount > 0 {
						for _, e := range out.Errors {
							log.Printf("[Worker %d] Failed to delete %s: %s - %s", workerID, *e.Key, *e.Code, *e.Message)
						}
						totalErrors.Add(failedCount)
					}

					successCount := int64(len(buffer)) - failedCount
					total := totalDeleted.Add(successCount)

					// Log progress roughly every 5000 deletions
					if total > 0 && total%5000 < 1000 && successCount > 0 {
						log.Printf("Progress: %d files deleted...", total)
					}
				}
				// Clear buffer while keeping capacity
				buffer = buffer[:0]
			}

			for key := range deleteQueue {
				buffer = append(buffer, key)
				if len(buffer) >= 1000 {
					flush()
				}
			}
			// Flush remaining items after channel closes
			flush()
		}(i)
	}

	// --- PRODUCER: LIST OBJECTS ---
	paginator := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
		Bucket:  aws.String(bucketName),
		MaxKeys: aws.Int32(1000), // Request maximum page size
	})

	log.Println("Listing objects...")
	count := 0

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			log.Fatalf("Fatal list error: %v", err)
		}

		for _, obj := range page.Contents {
			if strings.HasSuffix(strings.ToLower(*obj.Key), ".jpg") {
				// Send to workers. If workers are slow, this blocks safely.
				deleteQueue <- types.ObjectIdentifier{Key: obj.Key}
				count++
			}
		}
	}

	// Close channel to signal workers to finish
	close(deleteQueue)

	// Wait for all deletions to complete
	wg.Wait()

	log.Printf("Complete. Total .jpg files found: %d", count)
	log.Printf("Successfully deleted: %d", totalDeleted.Load())
	if errs := totalErrors.Load(); errs > 0 {
		log.Printf("WARNING: %d files failed to delete.", errs)
	}
}
