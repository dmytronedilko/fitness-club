# Матриця відповідності

Пункт → модуль/файл → як перевірити → результат. Виконавці всіх пунктів обох курсів —
Неділько Д.С. і Касатонов З.К.

Статуси: **перевірено** — реалізовано, запущено, результат наведено; **не перевірено** — код є,
потрібного запуску ще не було; **не розпочато**.

## Етап 0. Фундамент

Усі запуски стенда — 2026-12-17, Docker Desktop на macOS (arm64, VM 10 CPU / 8 ГБ), версії образів із `compose.yaml`.
Профілі поза `core` перевірено вручну командами Compose; автоматично `make verify` піднімає `core`.

| Пункт | Де | Як перевірити | Результат |
|---|---|---|---|
| Web О1.6: `/health` на кожному екземплярі | `backend/fitclub/platform/service.py` | `make verify` | **перевірено**: `app-a`, `app-b`, `compute` і `/health` через nginx — 200; за зупиненого `app-a` відповідає `app-b` |
| Web О1.6: `X-Request-ID`, журнал JSON, без токенів у журналі | `backend/fitclub/platform/middleware.py`, `deploy/nginx/nginx.conf` | `make verify` | **перевірено**: юніт-тести; smoke через nginx, включно з 502 самого nginx на `/v1/ws` і `/v1/sse`; токен із query та `Authorization` у журналах відсутній |
| Web О1.6: одна команда запускає nginx, `app-a`, `app-b`, `postgres` | `compose.yaml` | `docker compose --profile core up -d --build` | **перевірено** |
| DPC службові маршрути `/health`, `/metrics`, `/metrics/prom` | `backend/fitclub/compute/app.py` | `make verify` | **перевірено**: юніт-тести, стенд; Prometheus читає `/metrics/prom` |
| Керовані відмови, механізм | `backend/fitclub/platform/faults.py` | `make test` (`test_faults.py`) | **перевірено** юніт-тестами; місця відмов у предметному коді з'являться на етапах 3, 6, 7 |
| Міграції й сиди, два лічильники абонемента | `migrations/`, `docs/adr/0001-membership-two-counters.md` | `make verify` (`test_stack.py`) | **перевірено** на Postgres 17.11: 3 файли застосовано на порожній базі, у кожного відвідувача є обидва лічильники |
| Kafka з аліасом `broker`, 5 тем | `compose.yaml`, `deploy/kafka/topics.sh` | `make verify` | **перевірено** на Kafka 4.3.1 |
| Профіль `rt` | `compose.yaml` | `docker compose --profile rt up -d` | **перевірено**: повідомлення з `notifications` отримали обидва шлюзи (окремі consumer groups), `router` стартує |
| Профіль `coord` | `compose.yaml` | `docker compose --profile coord up -d` | **перевірено**: etcd 3.7.2, обидва координатори дочекалися його |
| Профіль `ray` | `compose.yaml`, `backend/Dockerfile` | `docker compose --profile core --profile ray up -d` | **перевірено**: Ray 2.59.0, Python 3.14.8, задачі з `compute` через `ray://` виконались на 3 вузлах та імпортували `fitclub`. Перше підключення одразу після старту `ray-head` може не вдатися, повторне проходить |
| Профіль `spark` | `analytics/` | `docker compose --profile spark up -d --build` | **перевірено**: Spark 4.2.0, Python 3.14.11, 2 воркери, пробна задача виконалась на обох (сума 499500 = еталон), history server відповідає |
| Профіль `stream` | `analytics/jobs/stream.py` | `docker compose --profile stream up -d --build` | **перевірено**: подія з теми `entries` потрапила в мікропакет Structured Streaming |
| Профіль `obs` | `deploy/` | `OTEL_ENABLED=on docker compose --profile core --profile obs up -d` | **перевірено**: Prometheus читає `app-a`, `app-b`, `compute`; дашборд FitClub у Grafana; трейси `app-a`, `app-b` у Jaeger |
| Профіль `extras` | `compose.yaml` | `docker compose --profile core --profile ray --profile extras up -d` | **перевірено**: Redis, realm Keycloak імпортовано, flagd відповідає по OFREP, Kafka UI, `app-canary`; задача з ресурсом `extra` виконалась на `ray-worker-extra` |
| Клієнт Next.js, макет розділів, типи з OpenAPI | `frontend/` | `make frontend` | **перевірено**: eslint, tsc, `next build`; 6 маршрутів віддають 200 |
| Контракти | `contracts/` | `make contracts` | **перевірено**: Redocly lint і `@asyncapi/parser` без помилок |
| Збирач звітів | `reports/template.typ`, `tools/reports/build.py` | `make reports` | **перевірено** пробною збіркою на тимчасовому змісті; справжні звіти — після відповідних етапів |
| CI | `.github/workflows/ci.yml` | пуш у GitHub | **не перевірено** (репозиторій не пушився) |

## Пункти ЛР

| Курс | ЛР | Пункти | Етап | Статус |
|---|---|---|---|---|
| Web | 1 | О1.1–О1.7, Д1.1–Д1.5 | 0–1 | О1.6 — див. вище; решта не розпочато |
| Web | 2 | О2.1–О2.4, Д2.1–Д2.7 | 3 | не розпочато |
| Web | 3 | О3.1–О3.4, Д3.1–Д3.3 | 4 | не розпочато |
| Web | 4 | О4.1–О4.5, Д4.1–Д4.4 | 7 | не розпочато |
| Web | 5 | О5.1–О5.4, Д5.1–Д5.8 | 8 | не розпочато |
| Web | 6 | О6.1–О6.4, Д6.1–Д6.4 | 11–12 | не розпочато |
| DPC | 1 | О1.1–О1.5, Д1.1–Д1.4 | 2 | не розпочато |
| DPC | 2 | О2.1–О2.4, Д2.1–Д2.6 | 5 | не розпочато |
| DPC | 3 | О3.1–О3.4, Д3.1–Д3.4 | 6 | не розпочато |
| DPC | 4 | О4.1–О4.5, Д4.1–Д4.4 | 9 | не розпочато |
| DPC | 5 | О5.1–О5.5, Д5.1–Д5.2 | 9 | не розпочато |
| DPC | 6 | О6.1–О6.3, Д6.1–Д6.4 | 10, 12 | не розпочато |
