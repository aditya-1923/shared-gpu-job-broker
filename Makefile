.PHONY: up down logs test replay
up:
	docker compose up --build

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

test:
	cd backend && pytest -q

replay:
	cd backend && python -c "from app.replay import replay_trace; import json; print(json.dumps(replay_trace('../data/01a_trace.csv'), indent=2))"
