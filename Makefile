.PHONY: up down health logs test demo-failure

up:
	docker compose up -d --build

down:
	docker compose down -v

health:
	docker exec etcd1 etcdctl --endpoints=http://172.28.0.11:2379,http://172.28.0.12:2379,http://172.28.0.13:2379 endpoint status --write-out=table

logs:
	docker compose logs -f

test:
	uv run pytest tests/test_split_brain.py

demo-failure:
	uv run pytest tests/test_negative.py -s