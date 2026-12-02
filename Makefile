GO ?= go
GOARCH ?= $(shell $(GO) env GOARCH)
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X main.version=$(VERSION)

.PHONY: all build build-release linux test race vet e2e e2e-glideinwms rpm deb packages annex-bundle clean

all: build

build:
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/tapis_gahp ./cmd/tapis_gahp
	$(GO) build -ldflags "$(LDFLAGS)" -o bin/htcondor-tapis ./cmd/htcondor-tapis
	$(GO) build -o bin/minitapis ./cmd/minitapis

# Static Linux binaries for the e2e containers.
linux:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) $(GO) build -ldflags "$(LDFLAGS)" -o bin/linux/tapis_gahp ./cmd/tapis_gahp
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) $(GO) build -ldflags "$(LDFLAGS)" -o bin/linux/htcondor-tapis ./cmd/htcondor-tapis
	CGO_ENABLED=0 GOOS=linux GOARCH=$(GOARCH) $(GO) build -o bin/linux/minitapis ./cmd/minitapis

vet:
	$(GO) vet ./...

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

# Real HTCondor (htcondor/mini) -> gridmanager -> tapis_gahp -> minitapis.
e2e: linux
	./test/e2e/run.sh

# GlideinWMS factory and frontend -> HTCondor-CE -> tapis_gahp -> minitapis.
# Slow (OSG packages, a real glidein); opt-in.
e2e-glideinwms: linux
	./test/glideinwms/run.sh

# Static linux binaries for packaging: PKG_ARCH=amd64|arm64.
PKG_ARCH ?= $(shell $(GO) env GOARCH)
build-release:
	mkdir -p dist
	CGO_ENABLED=0 GOOS=linux GOARCH=$(PKG_ARCH) $(GO) build -trimpath \
		-ldflags "-s -w $(LDFLAGS)" -o dist/tapis_gahp-linux-$(PKG_ARCH) ./cmd/tapis_gahp
	CGO_ENABLED=0 GOOS=linux GOARCH=$(PKG_ARCH) $(GO) build -trimpath \
		-ldflags "-s -w $(LDFLAGS)" -o dist/htcondor-tapis-linux-$(PKG_ARCH) ./cmd/htcondor-tapis

# `make rpm`/`make deb` package the build-release binaries. nfpm is the
# version pinned in .github/tools:
#   (cd .github/tools && GOWORK=off go build -o "$HOME/go/bin/nfpm" github.com/goreleaser/nfpm/v2/cmd/nfpm)
NFPM ?= nfpm
PKG_DIR ?= dist
# nfpm globs contents.src literally; this path is spelled out in
# packaging/nfpm.yaml too, and the two must agree.
PKG_STAGE := packaging/staging
PKG_MAINTAINER ?= Brian Bockelman <bbockelman@morgridge.org>
PKG_VENDOR ?= HTCondor / PATh

define package
	@command -v $(NFPM) >/dev/null || { echo "nfpm not found; see the comment above the rpm target"; exit 1; }
	@test -f dist/tapis_gahp-linux-$(PKG_ARCH) || { echo "no dist/tapis_gahp-linux-$(PKG_ARCH); run make build-release PKG_ARCH=$(PKG_ARCH)"; exit 1; }
	@rm -rf $(PKG_STAGE) && mkdir -p $(PKG_STAGE) $(PKG_DIR)
	@cp dist/tapis_gahp-linux-$(PKG_ARCH) $(PKG_STAGE)/tapis_gahp
	@cp dist/htcondor-tapis-linux-$(PKG_ARCH) $(PKG_STAGE)/htcondor-tapis
	set -- $$(packaging/rpm-version.sh "$(VERSION)"); \
	PKG_VERSION=$$1 PKG_RELEASE=$$2 PKG_ARCH=$(PKG_ARCH) \
	PKG_MAINTAINER="$(PKG_MAINTAINER)" PKG_VENDOR="$(PKG_VENDOR)" \
		$(NFPM) package --config packaging/nfpm.yaml --packager $(1) --target $(PKG_DIR)
endef

rpm:
	$(call package,rpm)

deb:
	$(call package,deb)

packages: build-release
	$(MAKE) rpm deb

# The Stampede3 Annex site app: dist/tapis-annex.zip and its .sha256
# (docs/annex.md). REVISION defaults to the commit.
REVISION ?= $(shell git rev-parse --short HEAD 2>/dev/null)
annex-bundle:
	$(GO) run ./cmd/annex-bundle -o dist -version "$(VERSION)" -revision "$(REVISION)"

clean:
	rm -rf bin dist $(PKG_STAGE)
