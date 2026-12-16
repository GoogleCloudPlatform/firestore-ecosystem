module github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/e2e

go 1.26.0

require (
	github.com/GoogleCloudPlatform/firestore-ecosystem/firesync v0.0.0
	github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra v0.0.0
	github.com/google/go-cmp v0.7.0
	go.mongodb.org/mongo-driver v1.17.10
)

require (
	github.com/golang/snappy v0.0.4 // indirect
	github.com/klauspost/compress v1.20.3 // indirect
	github.com/montanaflynn/stats v0.7.1 // indirect
	github.com/sirupsen/logrus v1.10.2 // indirect
	github.com/xdg-go/scram v1.4.0 // indirect
	github.com/xdg-go/stringprep v1.0.4 // indirect
	github.com/youmark/pkcs8 v0.0.0-20240726163527-a2c0da244d78 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/crypto v0.54.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	golang.org/x/time v0.16.0 // indirect
)

replace (
	github.com/GoogleCloudPlatform/firestore-ecosystem/firesync => ..
	github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra => ../../test-infra
)
