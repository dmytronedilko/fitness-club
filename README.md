# FitClub — фітнес-клуб (C06)

Спільний курсовий проєкт курсів «Обмін даними у Web-застосунках» і «Розподілені та паралельні обчислення».

## 1. Курс і тема

Тема C06 «Фітнес-клуб». ХНУРЕ, група ІТІНФ-23-2: Неділько Д.С., Касатонов З.К. Викладач — Ковтуненко А.Р.

## 2. Проєкт

Відвідувач записується на групове тренування або стає в чергу; звільнене місце пропонується першому в
черзі на 15 хвилин. Вхід через турнікет списує відвідування клубу й оновлює заповненість залу.
Адміністратор бачить прогнози, звіти та потокову панель.

Поточний стан: **етап 1 (запис на тренування)**, Web ЛР1. Працюють розклад, запис або черга очікування,
список своїх записів і клієнт. Що саме перевірено — у [docs/traceability.md](docs/traceability.md).

**Головна операція** — `POST /v1/enrollments`: в одній транзакції перевіряє тренування, займає місце й
створює запис; якщо місця немає, ставить у чергу (`on_full: waitlist`) або відповідає 409.

**Ролі:** відвідувач записується; тренер (з ЛР3) скасовує тренування.

**Інваріанти:** записаних не більше, ніж місць; звільнене місце пропонується рівно одному першому в черзі;
у користувача один активний запис на тренування.

![Стани запису на тренування](docs/diagrams/enrollment-states.svg)

Сутності, таблиця переходів, інваріанти та числові параметри моделі — у [docs/model.md](docs/model.md).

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

Шлях головної операції:

![Шлях запиту на запис](docs/diagrams/lab1-architecture.svg)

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

Клієнт (поза Compose), відкривається на http://localhost:8081:

```bash
cd frontend && pnpm install && pnpm dev
```

До ЛР3 входу немає: демокористувача вибирають у шапці клієнта, а запити до API надсилають із заголовком
`X-User-Id` (`u-visitor1` або `u-visitor2`):

```bash
curl -i http://localhost:8080/v1/enrollments -H 'X-User-Id: u-visitor1'
```

Повернути демодані до початкового стану (видаляє томи цього проєкту):

```bash
docker compose --profile core down -v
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

Докладне зіставлення пунктів обох курсів із кодом, командами перевірки та результатами —
[docs/traceability.md](docs/traceability.md).

### Web ЛР1. Контракт, модель і перша операція

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О1.1 модель | [docs/model.md](docs/model.md), `backend/fitclub/domain/` | `make test` |
| О1.2 схема бази | `migrations/001_web_core.sql`, `migrations/004_web_enrollment.sql` | `make verify-stack` |
| О1.3 контракт | [contracts/web.openapi.yaml](contracts/web.openapi.yaml) | `make contracts` |
| О1.4 головна операція | `backend/fitclub/web/enrollments.py` | `make verify-stack` |
| О1.5 список із курсором | `backend/fitclub/web/cursor.py` | `make verify-stack` |
| О1.6 система, `/health`, журнал | `compose.yaml`, `backend/fitclub/platform/` | `make verify-stack` |
| О1.7 клієнт | `frontend/` | `make frontend`, далі вручну на :8081 |
| Д1.1 правила за часом | `backend/fitclub/domain/time_rules.py` | `make test` |
| Д1.2 клієнт іншою мовою | `frontend/`, TypeScript | `make frontend` |
| Д1.3 правило RFC 9110 | `backend/tests/test_rfc9110.py` | `make test` |
| Д1.4 `traceparent` | `backend/fitclub/platform/middleware.py` | `make test` |
| Д1.5 гроші й час | `backend/fitclub/domain/`, `frontend/src/lib/format.ts` | `make test`, `make frontend` |

## 7. Досліди

Перевірки проєкту:

```bash
make verify
```

`verify` = `verify-static` (ruff, pytest, лінтери контрактів, eslint, tsc, збирання клієнта,
`docker compose config`) + `verify-stack` (стенд `core` і smoke-тести на ньому; потрібен працюючий Docker).
| Дослід | Команда | Що видно |
|---|---|---|
| Головна операція, помилки, список (ЛР1) | `uv run --project backend python results/web-lab1/session.py` на піднятому `core` | справжні запити й відповіді; записаний прогін — [results/web-lab1/session.txt](results/web-lab1/session.txt) |

Досліди з вимірюваннями починаються з етапу 2; їх ще немає.

## 8. Межі гарантій і керовані відмови

Механізм керованих відмов спільний для всіх процесів і описаний у [docs/faults.md](docs/faults.md).
Місця відмов у предметному коді додаються разом із відповідними етапами.

Межі гарантій після ЛР1:

- `X-User-Id` не є автентифікацією: будь-хто може назватися будь-яким користувачем. Вхід з'являється в ЛР3.
- Місце займається під `SELECT … FOR UPDATE` рядка тренування, але дослід з одночасними запитами ще не
  проводився: це О2.1.
- Ключа ідемпотентності ще немає: якщо відповідь 201 загубилася, повтор поверне 409 `already-enrolled`,
  а не збережений результат. Це О2.2 і О2.3.
- Прийняття пропозиції, скасування та видача місця з черги ще не реалізовані (етапи 3 і 10); списання
  заняття з абонемента — етап 7.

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
