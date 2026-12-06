.PHONY: test race vet build verify demo-packages demo-environment demo-verify demo-new browser

test:
	go test ./...
race:
	go test -race ./...
vet:
	go vet ./...
build:
	go build -o bin/ticketpulse ./cmd/ticketpulse
	go build -o bin/ticketpulse-sync ./cmd/ticketpulse-sync
	go build -o bin/ticketpulse-rebuild ./cmd/ticketpulse-rebuild
	go build -o bin/ticketpulse-control ./cmd/ticketpulse-control
	go build -o bin/ticketpulse-auto ./cmd/ticketpulse-auto
verify:
	python3 -B scripts/verify.py business
	python3 -B scripts/verify.py regression
	python3 -B scripts/verify.py cdc
	python3 -B scripts/verify.py redis
demo-packages:
	python3 -B scripts/demo_environment.py packages
	python3 -B scripts/m6_redis.py packages
demo-environment:
	python3 -B scripts/m6_environment.py start
	python3 -B scripts/m6_redis.py start
demo-verify:
	python3 -B scripts/m6_environment.py verify
	python3 -B scripts/m6_redis.py verify
demo-new:
	python3 -B scripts/m6_project.py new
browser:
	npx playwright test -c tests/browser/m6-final.config.js
