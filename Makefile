# FitClub. `make verify` - static checks and tests, then the Compose stand with smoke tests.
COMPOSE ?= docker compose
ALL_PROFILES := --profile core --profile rt --profile ray --profile spark --profile stream --profile coord
EVERY_PROFILE := $(ALL_PROFILES) --profile obs --profile extras
UV_REPORTS := uv run --no-project --python 3.14 --with 'typst>=0.14' --with 'markdown-it-py>=3' --with 'pyyaml>=6'

.PHONY: up up-min migrate seed down verify verify-static verify-stack lint test frontend contracts compose-config \
        experiments reports

up:
	$(COMPOSE) $(ALL_PROFILES) up -d --build

up-min:
	$(COMPOSE) --profile core up -d --build

migrate:
	$(COMPOSE) --profile core run --rm migrate

# Demo data is a numbered migration (migrations/003_seed_demo.sql): applied once, with the schema.
seed: migrate
	$(COMPOSE) --profile core exec -T postgres psql -U app -c "SELECT login, role FROM app_user ORDER BY login"

# Kafka keeps no volume, so after `down` its topics are empty again; the checkpoint of the stream job (volume `data`)
# would still remember the old offsets and the old watermark, and the next start would drop new events as late.
down:
	$(COMPOSE) $(EVERY_PROFILE) down
	-$(COMPOSE) --profile stream run --rm --no-deps --entrypoint rm stream -rf /data/checkpoints/stream
	-$(COMPOSE) --profile stream down --remove-orphans

verify: verify-static verify-stack
	@echo "verify: ok"

verify-static: lint test contracts frontend compose-config

lint:
	cd backend && uv run --frozen ruff check . && uv run --frozen ruff format --check .

test:
	cd backend && uv run --frozen pytest -q -m "not stack"

contracts:
	cd tools/lint && pnpm install --frozen-lockfile && pnpm run lint

frontend:
	cd frontend && pnpm install --frozen-lockfile && pnpm run lint && pnpm run typecheck && pnpm test && pnpm run build

compose-config:
	$(COMPOSE) $(EVERY_PROFILE) config -q

# The daemon check has a time limit: a hung Docker Desktop must fail the run, not freeze it.
verify-stack:
	@perl -e '$$p = fork; exec @ARGV unless $$p; $$SIG{ALRM} = sub { kill "KILL", $$p; exit 124 }; alarm 15; waitpid $$p, 0; exit($$? >> 8)' \
	  docker version -f '{{.Server.Version}}' >/dev/null 2>&1 \
	  || { echo "verify-stack: Docker daemon does not answer; the stand was NOT checked"; exit 1; }
	$(COMPOSE) --profile core --profile rt --profile ray up -d --build
	cd backend && uv run --frozen pytest -v -m "stack and not ray and not analytics and not seats"
	@# DPC lab 3: the same stand with the passes processed in Ray, then back to the default execution
	EXECUTION=ray $(COMPOSE) --profile core --profile rt --profile ray up -d compute
	@until curl -sf http://localhost:8000/health >/dev/null; do sleep 1; done
	@# the first connection to a cold Ray cluster takes longer than a test waits: let the compute connect first
	@until $(COMPOSE) logs compute 2>&1 | grep -q ray.connected; do sleep 2; done
	cd backend && uv run --frozen pytest -v -m "stack and ray"; status=$$?; \
	  $(COMPOSE) --profile core --profile rt --profile ray up -d compute; exit $$status
	@# DPC labs 4 and 5: Spark and the stream job; the Ray nodes are stopped first, the machine has no room for both
	$(COMPOSE) --profile ray stop
	$(COMPOSE) --profile core --profile spark --profile stream up -d --build
	@until curl -sf http://localhost:8000/health >/dev/null; do sleep 1; done
	@# the stream job reads only events that arrive after its first batch: wait until the query is up and idle
	@until $(COMPOSE) --profile stream logs stream 2>&1 | grep -q "has been idle"; do sleep 2; done
	cd backend && uv run --frozen pytest -v -m analytics
	@# DPC lab 6 and the seat contract: the allocator (profile coord) decides, Web only applies; Spark is stopped first
	$(COMPOSE) --profile spark --profile stream stop
	SEAT_ALLOCATOR=dpc $(COMPOSE) --profile core --profile coord up -d --build
	@until curl -sf http://localhost:8000/health >/dev/null && curl -sf http://localhost:8080/health >/dev/null; do sleep 1; done
	cd backend && SEAT_ALLOCATOR=dpc uv run --frozen pytest -v -m seats; status=$$?; \
	  $(COMPOSE) --profile core --profile coord up -d; exit $$status

experiments:
	@test -f experiments/run_all.py || { echo "there are no experiments yet (they start at stage 2)"; exit 1; }
	uv run --project backend python experiments/run_all.py

# make reports            - every lab that has content
# make reports LAB=web-3  - the two PDFs of one lab
reports:
	$(UV_REPORTS) python tools/reports/build.py $(LAB)
