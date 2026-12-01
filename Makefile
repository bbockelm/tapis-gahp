GO ?= go
GOARCH ?= $(shell $(GO) env GOARCH)
VERSION ?= $(shell git describe --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)

.PHONY: all build linux test race vet app e2e clean

all: build

build:
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/tapis_gahp ./cmd/tapis_gahp
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/tapis-token ./cmd/tapis-token
	$(GO) build -o bin/minitapis ./cmd/minitapis

# Static Linux binaries for the e2e containers.
linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) $(GO) build -ldflags "$(LDFLAGS)" -o bin/linux/tapis_gahp ./cmd/tapis_gahp
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) $(GO) build -o bin/linux/minitapis ./cmd/minitapis

# The app archive registered as the htcondor-runner app's containerImage.
app:
	mkdir -p bin
	COPYFILE_DISABLE=1 tar -C deploy/app -czf bin/htcondor-runner-1.0.tgz tapisjob_app.sh

vet:
	$(GO) vet ./...

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

# Real HTCondor (htcondor/mini) -> gridmanager -> tapis_gahp -> minitapis.
e2e: linux app
	./test/e2e/run.sh

clean:
	rm -rf bin
