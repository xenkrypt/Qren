.PHONY: run vet test bench docker-up docker-down

run:
	go run ./cmd/server

vet:
	go vet ./...

test: vet
	go test -race ./...

bench:
	go run ./cmd/bench $(ARGS)

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down
