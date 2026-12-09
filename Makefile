VERSION=$(shell git describe --tags --dirty --always)

.PHONY: build
build:
	go build -ldflags "-X 'github.com/conduitio/conduit-connector-azure-blob.version=${VERSION}'" -o conduit-connector-azure-blob cmd/connector/main.go

# The emulator tests (destination, test/chaos) need Azurite:
#   docker run -d -p 10000:10000 mcr.microsoft.com/azure-storage/azurite:3.35.0 azurite-blob --blobHost 0.0.0.0 --skipApiVersionCheck --loose
#   export OBJECTSTORE_AZURITE_ENDPOINT=http://127.0.0.1:10000
.PHONY: test
test:
	go test $(GOTEST_FLAGS) -race ./...

.PHONY: lint
lint:
	golangci-lint run

.PHONY: generate
generate:
	go generate ./...

.PHONY: guardmut
guardmut:
	$(GUARDMUT) -root . -dirs destination -baseline .github/guardmut-baseline.txt \
		-guards .github/guardmut-guards.txt -parallel 2 -timeout 10m
