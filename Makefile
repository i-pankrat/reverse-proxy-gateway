.PHONY: test test-unit test-integration race race-unit race-integration vet build android docker-build up down clean

BUILD_DIR       := build
AAR_OUT         := $(BUILD_DIR)/agentsdk.aar
# Default "android" builds arm64 (aarch64), arm (arm32), amd64 (x86_64), 386 (x86).
# Override e.g.: make android ANDROID_TARGETS=android/arm64,android/arm
ANDROID_TARGETS ?= android

UNIT_PKGS        := ./cmd/... ./internal/... ./pkg/...
INTEGRATION_PKGS := ./integration/...

vet:
	go vet ./...

test:
	go test -v ./...

test-unit:
	go test -v $(UNIT_PKGS)

test-integration:
	go test -v $(INTEGRATION_PKGS)

race:
	go test -race -count=1 ./...

race-unit:
	go test -race -count=1 $(UNIT_PKGS)

race-integration:
	go test -race -count=1 $(INTEGRATION_PKGS)

build:
	mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/gateway ./cmd/gateway
	go build -o $(BUILD_DIR)/agent ./cmd/agent

# Requires gomobile + gobind + Android SDK/NDK installed locally:
#   go install golang.org/x/mobile/cmd/gomobile@latest
#   go install golang.org/x/mobile/cmd/gobind@latest
#   gomobile init
# (golang.org/x/mobile/bind is pinned in go.mod via the `tool` directive.)
android:
	mkdir -p $(BUILD_DIR)
	gomobile bind -target=$(ANDROID_TARGETS) -androidapi 21 -ldflags="-s -w" -o $(AAR_OUT) ./pkg/agentsdk

docker-build:
	docker build --target gateway -t reverse-proxy-gateway:local .
	docker build --target agent -t reverse-proxy-agent:local .

up:
	docker compose up --build

down:
	docker compose down

clean:
	rm -rf $(BUILD_DIR)
