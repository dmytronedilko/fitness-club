# FitClub — фітнес-клуб (C06)

Спільний курсовий проєкт курсів «Обмін даними у Web-застосунках» і «Розподілені та паралельні обчислення».

## 1. Курс і тема

Тема C06 «Фітнес-клуб». ХНУРЕ, група ІТІНФ-23-2: Неділько Д.С., Касатонов З.К. Викладач — Ковтуненко А.Р.

## 2. Проєкт

Відвідувач записується на групове тренування або стає в чергу; звільнене місце пропонується першому в
черзі на 15 хвилин. Вхід через турнікет списує відвідування клубу й оновлює заповненість залу.
Адміністратор бачить прогнози, звіти та потокову панель.

Поточний стан: **етап 0 (фундамент)**. Предметних маршрутів ще немає; є процеси, службові маршрути,
схема бази з демоданими, стенд і макет клієнта. Що саме перевірено — у [docs/traceability.md](docs/traceability.md).

## 3. Архітектура

Один Python-пакет `fitclub` і один образ; процес обирає змінна `ROLE`.

```text
браузер ── Next.js :8081
   │
   └── nginx :8080 ── app-a / app-b          ROLE=api          Web API
                  └── gateway-a / gateway-b  ROLE=gateway      WebSocket
Next.js (сервер) ── compute :8000            ROLE=compute      DPC API

publisher, worker, router   ROLE=publisher | worker | router
coordinator-a / -b + etcd   ROLE=coordinator
ray-head, ray-worker ×2     ROLE=ray
Spark master, workers, runner, stream        образ analytics/

спільні: PostgreSQL 17, Kafka 4.3 (аліас broker)
```

### Спільний проєкт

Одна база, один брокер, один клієнт. Кожен стан змінює лише одна частина.
Абонемент має два незалежні лічильники: `membership.class_credits` пише Web-частина,
`club_pass.entries_left` — DPC-частина; обґрунтування — [ADR 0001](docs/adr/0001-membership-two-counters.md).

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| `backend/` | пакет `fitclub`, Dockerfile, тести |
| `analytics/` | образ Spark, пакетна й потокова задачі |
| `frontend/` | клієнт Next.js (App Router, TypeScript) |
| `contracts/` | OpenAPI обох API, AsyncAPI |
| `migrations/` | схема й демодані спільного Postgres |
| `sim/membership/` | симулятор «системи абонементів» |
| `deploy/` | nginx, Kafka, Prometheus, Grafana, Keycloak, flagd, OTel, Spark, Swarm |
| `tools/` | навантаження, генератори, лінтер контрактів, збирач звітів |
| `docs/` | матриця відповідності, ADR, керовані відмови |
| `reports/` | зміст і шаблон звітів з ЛР |

## 5. Збирання й запуск

Потрібні Docker із Compose v2, [uv](https://docs.astral.sh/uv/) (Python 3.14), Node.js 24 і pnpm.
Команди — з кореня репозиторію.

```bash
cp .env.example .env
```

```bash
docker compose --profile core up -d --build
```

```bash
curl -i http://localhost:8080/health
```

```bash
curl -i http://localhost:8000/health
```

Клієнт (поза Compose):

```bash
cd frontend && pnpm install && pnpm dev
```

| Профіль | Що піднімає |
|---|---|
| `core` | nginx, `app-a`, `app-b`, `compute`, `publisher`, `worker`, симулятор, Postgres, Kafka, міграції |
| `rt` | `gateway-a`, `gateway-b`, `router` |
| `ray` | `ray-head`, `ray-worker` ×2 |
| `spark` | master, 2 workers, runner, history server |
| `stream` | потокова задача разом зі Spark master і workers |
| `coord` | etcd, `coordinator-a`, `coordinator-b` |
| `obs` | OTel Collector, Jaeger, Prometheus, Grafana |
| `extras` | Redis, Keycloak, flagd, `app-canary`, `ray-worker-extra`, Kafka UI |

`make up-min` — профіль `core`; `make up` — усі робочі профілі без `obs` і `extras`; `make down` — зупинка.

| Що | Адреса |
|---|---|
| Web API (nginx); `app-a`, `app-b` напряму | http://localhost:8080; :8001, :8002 |
| DPC API | http://localhost:8000 |
| клієнт | http://localhost:8081 |
| `gateway-a`, `gateway-b` | :8091, :8092 |
| симулятор абонементів | http://localhost:8090 |
| PostgreSQL (`app` / `app`, база `app`); Kafka з хоста | localhost:5432; localhost:9094 |

Демологіни: `visitor1` / `visitor-pass`, `visitor2` / `visitor-pass`, `trainer1` / `trainer-pass`.

Версії образів і залежностей Python — як у каркасах: `backend/uv.lock` отримано зі збереженням версій обох
`uv.lock` каркасів. Ray винесено в групу залежностей `ray`: вона ставиться в образ, але не потрібна для
лінтера й юніт-тестів на хості.

## 6. Лабораторні роботи

Зіставлення пунктів обох курсів із кодом, командами перевірки та результатами —
[docs/traceability.md](docs/traceability.md).

## 7. Досліди

Перевірки проєкту:

```bash
make verify
```

`verify` = `verify-static` (ruff, pytest, лінтери контрактів, eslint, tsc, збирання клієнта,
`docker compose config`) + `verify-stack` (стенд `core` і smoke-тести на ньому; потрібен працюючий Docker).
Досліди з вимірюваннями починаються з етапу 2; їх ще немає.

## 8. Межі гарантій і керовані відмови

Механізм керованих відмов спільний для всіх процесів і описаний у [docs/faults.md](docs/faults.md).
Місця відмов у предметному коді та межі гарантій додаються разом із відповідними етапами.

## 9. Внесок учасників

| Учасник | Реалізовані пункти й виконані досліди |
|---|---|
| Неділько Д.С. | усі етапи та всі пункти обох курсів |
| Касатонов З.К. | усі етапи та всі пункти обох курсів |

Походження інфраструктурного коду — у [NOTICE](NOTICE).

## Звіти з лабораторних робіт

```bash
make reports
```

```bash
make reports LAB=web-3
```

Зміст — `reports/content/<web|dpc>/lab<N>.md`, PDF для обох виконавців — у `reports/out/`.
