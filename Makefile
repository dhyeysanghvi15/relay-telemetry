.PHONY: test check bench demo traces console stack faults stop
test:
	go test -race ./...

check:
	go mod verify
	test -z "$$(gofmt -l cmd internal)"
	go vet ./...
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out | tail -1
	go run ./cmd/relay | cmp - web/traces.json
	bash -n scripts/stack-smoke.sh
	bash -n scripts/storage-faults.sh

bench:
	go test -run '^$$' -bench=. -benchmem -count=3 ./internal/event ./internal/lab

demo:
	python3 -m http.server 8080 --bind 127.0.0.1 --directory web

traces:
	@set -eu; tmp=$$(mktemp); trap 'rm -f "$$tmp"' EXIT; \
	  go run ./cmd/relay > "$$tmp"; install -m 644 "$$tmp" web/traces.json

console:
	python3 scripts/test_console.py

stack:
	bash scripts/stack-smoke.sh

faults:
	bash scripts/storage-faults.sh

stop:
	docker compose down
