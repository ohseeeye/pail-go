package pail_test

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/ohseeeye/pail-go"
	"github.com/ohseeeye/pail-go/auth"
)

func ExampleNew() {
	// AWS S3 using standard runtime role chain (Env -> ECS/Pod Identity -> IRSA -> IMDSv2).
	client, err := pail.New(&pail.Options{
		Endpoint: "https://s3.us-east-1.amazonaws.com",
		Auth:     auth.NewSigV4(auth.DefaultAWS("us-east-1"), "us-east-1", nil),
	})
	if err != nil {
		panic(err)
	}
	b := client.Bucket("my-registry-blobs")
	fmt.Println(b.Name())
	// Output: my-registry-blobs
}

func ExampleBucket_OpenWriter() {
	ctx := context.Background()
	client, _ := pail.New(&pail.Options{
		Endpoint:  "http://127.0.0.1:9000",
		PathStyle: true,
		Auth:      auth.NoAuth(),
	})
	b := client.Bucket("blobs")

	w, err := b.OpenWriter(ctx, "sha256/deadbeef", &pail.WriterOptions{
		ContentType: "application/octet-stream",
		Concurrency: 4,
	})
	if err != nil {
		return
	}
	defer func() { _ = w.Cancel() }()

	_, _ = io.Copy(w, strings.NewReader("layer bytes"))
	_, _ = w.Commit()
}

func ExampleBucket_List() {
	ctx := context.Background()
	client, _ := pail.New(&pail.Options{
		Endpoint: "https://storage.googleapis.com",
		Auth:     auth.Bearer(auth.GCEMetadata(nil)),
	})
	b := client.Bucket("my-gcs-bucket")

	for entry, err := range b.List(ctx, &pail.ListOptions{Prefix: "v2/", Delimiter: "/"}) {
		if err != nil {
			return
		}
		fmt.Println(entry.Key, entry.IsPrefix)
	}
}
