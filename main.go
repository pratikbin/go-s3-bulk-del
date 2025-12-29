package main

import (
	"context"
	"log"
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

func main() {
	// --- CONFIGURATION ---
	bucketName := "argus"
	region := "fsn1"                                  // e.g., fsn1 (Falkenstein), nbg1 (Nuremberg), or hel1 (Helsinki)
	endpoint := "https://fsn1.your-objectstorage.com" // Match the region above
	accessKey := "LH8QTI0PA41FT89TFI5V"
	secretKey := "LvraGG7GVNlrO1O937GpnSEH0NmlHbcmNeKI9i0P"
	concurrency := 100 // Number of parallel delete requests (Hetzner handles parallel requests well)

	ctx := context.Background()

	cfg := s3.Options{
		Region:       region,
		BaseEndpoint: aws.String(endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
	}
	client := s3.New(cfg)

	// --- PIPELINE SETUP ---
	// Channel to transport object IDs from the Listers to the Deleters
	// Buffer size helps decouple listing speed from deletion speed
	deleteQueue := make(chan types.ObjectIdentifier, 2000)
	var totalDeleted atomic.Int64
	var wg sync.WaitGroup

	log.Printf("Starting scan of %s for *.jpg files...", bucketName)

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
				_, err := client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
					Bucket: aws.String(bucketName),
					Delete: &types.Delete{
						Objects: buffer,
						Quiet:   aws.Bool(true),
					},
				})
				if err != nil {
					log.Printf("[Worker %d] Error deleting batch: %v", workerID, err)
				} else {
					count := int64(len(buffer))
					total := totalDeleted.Add(count)
					if total%5000 < 1000 { // Log roughly every 5k deletions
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
		Bucket: aws.String(bucketName),
	})

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			log.Fatalf("Fatal list error: %v", err)
		}

		for _, obj := range page.Contents {
			if strings.HasSuffix(strings.ToLower(*obj.Key), ".jpg") {
				// Send to workers. If workers are slow, this blocks safely.
				deleteQueue <- types.ObjectIdentifier{Key: obj.Key}
			}
		}
	}

	// Close channel to signal workers to finish
	close(deleteQueue)

	// Wait for all deletions to complete
	wg.Wait()

	log.Printf("Complete. Total .jpg files deleted: %d", totalDeleted.Load())
}
