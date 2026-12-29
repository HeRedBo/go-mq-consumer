.PHONY: fmt vet test build run

fmt:
	gofmt -w .

vet:
	go vet ./...

test:
	go test ./...

build:
	go build ./...

run:
	go run ./cmd/consumer -config configs/config.yaml
