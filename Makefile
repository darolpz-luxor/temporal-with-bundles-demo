.PHONY: up down worker start build

up:
	docker compose up -d

down:
	docker compose down

build:
	go build ./...

worker:
	go run cmd/worker/main.go

start:
	go run cmd/starter/main.go
