export GOMAXPROCS := 2
GO := go
FLAGS := -p 1
.PHONY: build fixtures test lint check-test-doubles fmt run e2e

build:
	$(GO) build $(FLAGS) -o bin/manager ./cmd/manager
	$(GO) build $(FLAGS) -o bin/secret-rotator-report ./cmd/secret-rotator-report

fixtures:
	$(GO) build $(FLAGS) -tags=integration -o bin/demo ./examples/demo
	$(GO) test $(FLAGS) -c -tags=integration -o bin/drill.test ./examples

test:
	$(GO) test $(FLAGS) -race -count=1 -v ./...

lint: check-test-doubles
	test -z "$$(gofmt -l api cmd internal examples)"
	$(GO) vet $(FLAGS) -tags=integration ./...
	golangci-lint run --concurrency=2 ./...

# Include the demo even though it requires the integration build tag.
check-test-doubles:
	@if grep -rnE --include='*.go' --exclude='*_test.go' \
		'"(testing|net/http/httptest|github.com/stretchr/testify|[^"]+/(fake|mock|testing))(/|")|\.NewFakeRecorder\(' \
		api cmd internal examples; then \
		echo 'Keep test doubles in *_test.go files.' >&2; exit 1; \
	else test $$? -eq 1; fi

fmt:
	gofmt -w api cmd internal examples
	$(GO) mod edit -fmt

run:
	$(GO) run $(FLAGS) ./cmd/manager

e2e:
	$(GO) test $(FLAGS) -tags=integration -timeout=15m -count=1 -v ./examples
