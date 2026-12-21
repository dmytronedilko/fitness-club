# FitClub — фітнес-клуб (C06)

Спільний курсовий проєкт курсів «Обмін даними у Web-застосунках» і «Розподілені та паралельні обчислення».

## 1. Курс і тема

Тема C06 «Фітнес-клуб». ХНУРЕ, група ІТІНФ-23-2: Неділько Д.С., Касатонов З.К. Викладач — Ковтуненко А.Р.

## 2. Проєкт

Відвідувач записується на групове тренування або стає в чергу; звільнене місце пропонується першому в
черзі на 15 хвилин. Вхід через турнікет списує відвідування клубу й оновлює заповненість залу.
Адміністратор бачить прогнози, звіти та потокову панель.

Поточний стан: **етап 7 (довгі операції й події)**, Web ЛР4. Працюють вхід відвідувача й тренера, розклад, запис або черга
очікування, скасування з пропозицією місця першому в черзі, прийняття пропозиції, скасування тренування тренером,
вхід і вихід через турнікет, заповненість залів, паралельний розрахунок прогнозу відвідувань, гістограма
тривалості перебування й прогноз неявок, списання заняття з абонемента як довга операція (202, події в Kafka, симулятор). Що саме перевірено — у [docs/traceability.md](docs/traceability.md).

**Головна операція** — `POST /v1/enrollments`: в одній транзакції перевіряє тренування, займає місце й
створює запис; якщо місця немає, ставить у чергу (`on_full: waitlist`) або відповідає 409. Запит має заголовок
`Idempotency-Key`: повтор із тим самим ключем повертає збережену відповідь і другого запису не створює.

![Повтор запису після втраченої відповіді](docs/diagrams/enrollment-idempotency.svg)

**Прохід через турнікет** — `POST /v1/entries` на API обчислювальної частини: запит отримує 202 і стає в обмежену
чергу; виконавець перевіряє абонемент (100–400 мс) і в короткій транзакції списує відвідування та змінює
заповненість залу. Немає місця в черзі — 429 з `Retry-After`.

**Ролі:** відвідувач записується й проходить через турнікет; тренер (з ЛР3) скасовує тренування; адміністратор
бачить заповненість.

**Спільні ресурси та інваріанти:** записаних не більше, ніж місць на тренуванні; звільнене місце пропонується рівно
одному першому в черзі; у користувача один активний запис на тренування; у залі `0 ≤ inside ≤ capacity`, а
лічильник `inside` дорівнює входам мінус виходи за журналом проходів.

![Стани проходу через турнікет](docs/diagrams/turnstile-states.svg)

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

Шлях проходу через турнікет:

![Шлях проходу через турнікет](docs/diagrams/turnstile-architecture.svg)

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

Клієнт відкривайте саме як `http://localhost:8081`: сервер приймає зміни лише з цього походження. Увійти можна під
`visitor1`, `visitor2` (відвідувачі) або `trainer1` (тренер). Паролі демокористувачів — у коментарі на початку
[migrations/003_seed_demo.sql](migrations/003_seed_demo.sql) і в прикладах `POST /v1/auth/login` у контракті.

З термінала — увійти, зберегти cookie сесії й записатися:

```bash
curl -c /tmp/fitclub.cookies http://localhost:8080/v1/auth/login -H 'Content-Type: application/json' -d '{"login": "visitor1", "password": "visitor-pass"}'
```

```bash
curl -i -b /tmp/fitclub.cookies http://localhost:8080/v1/enrollments -H "Idempotency-Key: $(uuidgen)" -H 'Content-Type: application/json' -d '{"class_id": "class-yoga"}'
```

Параметри Web API (типові значення в `.env.example`): `POOL_SIZE` 10, `POOL_TIMEOUT_S` 2, `STATEMENT_TIMEOUT_MS` 2000,
`REQUEST_BUDGET_S` 5, `RATE_LIMIT_PER_MIN` 120, `IDEMPOTENCY_TTL_S` 86400, `INVARIANT_MODE` `protected`,
`SESSION_TTL_S` 28800, `JWT_TTL_S` 900, `JWT_REVOCATION` `on`, `LOGIN_MAX_FAILURES` 5, `LOGIN_WINDOW_S` 300.

Повернути демодані до початкового стану (видаляє томи цього проєкту):

```bash
docker compose --profile core down -v
```

| Профіль | Що піднімає |
|---|---|
| `core` | nginx, `app-a`, `app-b`, `compute`, `publisher`, `worker`, симулятор, Postgres, Kafka, Redis, flagd (прапорці), міграції |
| `rt` | `gateway-a`, `gateway-b`, `router` |
| `ray` | `ray-head`, `ray-worker` ×2 |
| `spark` | master, 2 workers, runner, history server |
| `stream` | потокова задача `stream` разом зі Spark master і workers (читає `entries`, пише `panel_window`) |
| `coord` | etcd, `coordinator-a`, `coordinator-b` |
| `obs` | OTel Collector, Jaeger, Prometheus, Grafana |
| `extras` | Redis, Keycloak, `app-canary`, `ray-worker-extra`, Kafka UI |

`make up-min` — профіль `core`; `make up` — усі робочі профілі без `obs` і `extras`; `make down` — зупинка.

| Що | Адреса |
|---|---|
| Web API (nginx); `app-a`, `app-b` напряму | http://localhost:8080; :8001, :8002 |
| DPC API | http://localhost:8000 |
| клієнт | http://localhost:8081 |
| `gateway-a`, `gateway-b` | :8091, :8092 |
| симулятор абонементів | http://localhost:8090 |
| PostgreSQL (`app` / `app`, база `app`); Kafka з хоста | localhost:5432; localhost:9094 |

Прохід через турнікет з командного рядка (у клієнті це сторінка `/kiosk`); стан читають за адресою з `Location`:

```bash
curl -i http://localhost:8000/v1/entries -H 'Authorization: Bearer dev-token' -H 'Content-Type: application/json' -d '{"entry_id":"demo-1","member_id":"u-visitor1","club_id":"club-center","direction":"in","event_time":"2026-12-17T09:15:00.000Z"}'
```

```bash
curl -s http://localhost:8000/v1/entries/demo-1 -H 'Authorization: Bearer dev-token'
```

Параметри турнікета (змінні середовища сервісу `compute`, типові значення в `.env.example`):

| Змінна | Типово | Що задає |
|---|---|---|
| `QUEUE_CAPACITY` | 50 | місткість черги |
| `WORKERS` | 4 | кількість виконавців |
| `WORKER_MODEL` | `threads` | модель виконання: `threads` або `async` |
| `SLOW_MIN_MS`, `SLOW_MAX_MS` | 100, 400 | тривалість перевірки абонемента |
| `RESOURCE_MODE` | `locked` | `unprotected` — дослід О1.4; діє лише на тестові зали з `guarded = false` |
| `RACE_WINDOW_MS` | 20 | пауза між перевіркою і записом у режимі `unprotected` |

Паралельний розрахунок (змінні сервісу `compute`, типові значення в `.env.example`):

| Змінна | Типово | Що задає |
|---|---|---|
| `COMPUTE_START_METHOD` | `forkserver` | як запускати процеси частин: `forkserver`, `spawn` або `fork` |
| `COMPUTE_MAX_JOBS` | 2 | скільки розрахунків одночасно; понад це — 429 `compute-busy` з `Retry-After: 1` |
| `COMPUTE_MAX_N` | 400 000 000 | найбільше n в одному запиті, інакше 422 `n-too-large` |
| `COMPUTE_JOB_HISTORY` | 200 | скільки завершених асинхронних розрахунків пам'ятати |
| `FORECAST_BASE`, `FORECAST_PEAK` | 30, 90 | A і B у λ(t) = A + B·sin²(πt/16) відвідувачів на годину |

Обробка проходів у Ray (змінні сервісу `compute`; Ray-вузли потребують профілю `ray`: `docker compose --profile core --profile ray up -d`):

| Змінна | Типово | Що задає |
|---|---|---|
| `EXECUTION` | `local` | `local` — виконавці ЛР1 у процесі; `ray` — кожен прохід є задачею Ray, ефект змінює приймач |
| `IN_FLIGHT_LIMIT` | 8 | скільки задач Ray подано й не завершено; решта чекає в черзі ЛР1 (О3.2) |
| `RECEIVER_DELAY_MS` | 0 | штучна затримка приймача ефектів перед транзакцією (Д3.4) |
| `RAY_MODE`, `RAY_ACTORS` | `tasks`, 0 | задачі чи актори (Д3.1); 0 акторів означає `IN_FLIGHT_LIMIT` |
| `RAY_MAX_RETRIES` | 3 | скільки разів Ray повторює задачу після втрати виконавця |

Запуск із Ray: `EXECUTION=ray docker compose --profile core --profile ray up -d compute`. Ключ повтору `Idempotency-Key`
(8–128 видимих символів ASCII) діє в обох режимах.

Розрахунок з командного рядка (відвідувань за добу, 4 процеси; відповідь містить значення, еталон, похибку й фази часу):

```bash
curl -s http://localhost:8000/v1/compute -H 'Authorization: Bearer dev-token' -H 'Content-Type: application/json' -d '{"a":0,"b":16,"n":20000000,"workers":4,"method":"midpoint","order":"pairwise"}'
```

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

### Web ЛР2. Конкуренція та повторення запитів

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О2.1 інваріант за одночасних запитів | `backend/fitclub/web/seats.py` | `make verify-stack`; дослід `web-lab2/invariant` |
| О2.2 `Idempotency-Key` | `backend/fitclub/platform/idempotency.py`, `migrations/006_web_reliability.sql` | `make test`, `make verify-stack` |
| О2.3 втрачена відповідь | `backend/fitclub/web/enrollments.py` (місце відмови) | дослід `web-lab2/lost-response` |
| О2.4 повтори в клієнті | `frontend/src/lib/retry.ts` | `make frontend`; вручну на :8081 |
| Д2.1 спільний ліміт | `backend/fitclub/platform/ratelimit.py` (Redis) | `make verify-stack`; дослід `web-lab2/rate-limit` |
| Д2.2 два способи | `backend/fitclub/web/seats.py`, `INVARIANT_MODE` | дослід `web-lab2/compare` |
| Д2.3 місце першому в черзі | `backend/fitclub/web/seats.py` (`offer_free_seats`) | `make verify-stack`; дослід `web-lab2/offers` |
| Д2.4 `If-Match` | `backend/fitclub/web/conditional.py` | `make test`, `make verify-stack` |
| Д2.5 повторне скасування | `backend/fitclub/web/seats.py` (`cancel`) | `make verify-stack`; дослід `web-lab2/offers` |
| Д2.6 межі ресурсів | `backend/fitclub/web/budget.py` | `make verify-stack`; дослід `web-lab2/resources` |
| Д2.7 план запиту | `migrations/004_web_enrollment.sql` (індекс `enrollment_of_user`) | дослід `web-lab2/explain` |

**Як забезпечено інваріант (О2.1).** Типовий спосіб — блокування рядка тренування (`SELECT … FOR UPDATE`) на час
транзакції: одна й та сама транзакція перевіряє місця, чергу й абонемент і створює запис, тож усі рішення приймаються
за одним станом. Блокування живе в PostgreSQL, тому працює для обох екземплярів; м'ютекс у процесі цього не дав би.
Серіалізовну транзакцію не обрано, бо за напливу на одне тренування більшість транзакцій довелося б повторювати.
Умовний `UPDATE` реалізований як другий режим, порівняння — у досліді `web-lab2/compare`. Додатково межу тримає
`CHECK (enrolled + offered <= capacity)` у базі.

**Межі ресурсів (Д2.6).** Найбільша кількість з'єднань із PostgreSQL (`max_connections` = 100):

| Процес | Пулів × розмір | З'єднань |
|---|---|---|
| `app-a`, `app-b` | 2 × `POOL_SIZE` 10 | 20 |
| `compute` | `POOL_SIZE` 10 + `WORKERS` 4, окремо пул виконавців `WORKERS` 4 | 18 |
| разом у профілі `core` | | **38** |
| `gateway-a`, `gateway-b` (профіль `rt`) | 2 × 4 | 8 |
| `app-canary` (профіль `extras`) | 1 × 10 | 10 |
| разом з усіма | | **56 < 100** |

Очікування з'єднання обмежене 2 с, одна інструкція — 2 с, увесь запит — 5 с. Вичерпання будь-якої межі — 503
з `Retry-After: 1`.

### Web ЛР3. Вхід і доступ

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О3.1 вхід, вихід, строк дії | `backend/fitclub/web/auth.py`, `sessions.py`, `identity.py`, `migrations/007_web_auth.sql` | `make verify-stack`; дослід `web-lab3/access` |
| О3.2 чужі об'єкти, функція персоналу | `backend/fitclub/web/enrollments.py`, `seats.py`, `classes.py` | `make verify-stack`; дослід `web-lab3/access` |
| О3.3 CORS і CSRF | `backend/fitclub/web/csrf.py`, `app.py`, `tools/evil-origin/` | `make test`, `make verify-stack`; дослід `web-lab3/csrf`; вручну, див. нижче |
| О3.4 сценарії в клієнті | `frontend/src/app/{login,staff,access}/`, `frontend/src/components/user.tsx` | `make frontend`; вручну на :8081 |
| Д3.1 відкликання JWT | `backend/fitclub/web/tokens.py` | `make verify-stack`; дослід `web-lab3/jwt-revocation` |
| Д3.2 OpenID Connect | `backend/fitclub/web/oidc.py`, `deploy/keycloak/` | дослід `web-lab3/oidc` |
| Д3.3 ліміт спроб входу | `backend/fitclub/web/login_limit.py` | `make verify-stack`; дослід `web-lab3/login-limit` |

![Вхід на одному екземплярі та захищена зміна на іншому](docs/diagrams/session-access.svg)

**Як влаштований доступ.** Браузер отримує випадковий токен у cookie `session` (`HttpOnly`, `SameSite=Lax`), у базі
лежить лише його SHA-256. Сесію знають обидва екземпляри, вихід видаляє її для обох. Клієнт без cookie бере JWT на
15 хвилин у `POST /v1/auth/token`; вихід записує ідентифікатор токена в таблицю відкликаних. Роль читається з бази на
кожному запиті, власник — умова SQL-запиту.

**Показати захист від стороннього сайту (О3.3).** Увійдіть у клієнт, подайте сторінку «чужого сайту»:

```bash
python3 -m http.server 8082 --bind 127.0.0.1 --directory tools/evil-origin
```

Відкрийте `http://localhost:8082/?url=http://localhost:8080/v1/enrollments/<id вашого запису>/cancel` і натисніть
«HTML-форма»: у рамці буде 403 `cross-origin-request`, запис лишиться активним. Кнопку `fetch` браузер зупинить ще на preflight.

**Вхід через Keycloak (Д3.2).** Keycloak входить у профіль `extras` і піднімається окремо; тестові користувачі — у
[deploy/keycloak/realm-project.json](deploy/keycloak/realm-project.json):

```bash
docker compose --profile core --profile extras up -d keycloak
```

Далі — «Увійти через Keycloak» на сторінці `http://localhost:8081/login`.

### Web ЛР4. Довгі операції, події й зовнішня система

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О4.1 довга операція, 202 | `backend/fitclub/web/operations.py`, `migrations/009_web_events.sql` | `make verify-stack` (`test_stack_events.py`); дослід `web-lab4/polling` |
| О4.2 transactional outbox, публікатор | `backend/fitclub/platform/outbox.py`, `jobs/publisher.py`, події в `web/seats.py` | `make verify-stack`; досліди `web-lab4/publisher-fault`, `web-lab4/skip-locked` |
| О4.3 обробник і симулятор | `backend/fitclub/jobs/worker.py`, `sim/membership/` | `make verify-stack`; досліди `web-lab4/worker-fault`, `web-lab4/duplicates` |
| О4.4 керовані відмови | `publisher_before_send` у `jobs/publisher.py`, `after_external_before_commit` у `jobs/worker.py` | досліди `web-lab4/publisher-fault`, `web-lab4/worker-fault`; вручну, див. розділ 8 |
| О4.5 опитування стану в клієнті | `frontend/src/lib/operations.ts`, `frontend/src/app/me/page.tsx` | `make frontend`; дослід `web-lab4/polling`; вручну на :8081 |
| Д4.1 CloudEvents 1.0 | `backend/fitclub/platform/outbox.py` (`envelope`) | `make test` (`test_asyncapi.py`) |
| Д4.2 AsyncAPI 3.0 | `contracts/asyncapi.yaml` | `make contracts`; `make test` (`test_asyncapi.py`) |
| Д4.3 наскрізна траса | `platform/telemetry.py` (`span`), `traceparent` у рядку outbox і заголовку Kafka | дослід `web-lab4/trace`; Jaeger на :16686 |
| Д4.4 карантин | `jobs/worker.py` (`quarantine`), `jobs/replay.py`, таблиця `quarantine`, тема `domain-events.dlq` | `make verify-stack`; дослід `web-lab4/outage` |

![Ланцюг: запит, outbox, publisher, Kafka, worker, симулятор](docs/diagrams/outbox-chain.svg)

**Як влаштовано.** `POST /v1/enrollments/{id}/visits` (потрібен `Idempotency-Key`) лише записує намір: рядок у `operations`
і подію `visit.requested` у `outbox` в одній транзакції, відповідь — 202, `Location: /v1/operations/{id}`, `Retry-After`.
`publisher` вибирає з `outbox` пакети через `FOR UPDATE SKIP LOCKED`, надсилає в Kafka (`acks=all`) і лише тоді ставить
`published_at`; id події при повторній публікації той самий. `worker` читає `domain-events`, викликає симулятор з ключем,
що дорівнює id операції, і однією транзакцією фіксує стан операції, зменшення `membership.class_credits`, позначку
«обробник, подія», сповіщення та подію `visit.charged`; підтвердження брокеру — після коміту. Усі події — CloudEvents 1.0
(`id`, `type`, `subject`, `time`, `entityversion`, `traceparent`); теми й повідомлення описано в `contracts/asyncapi.yaml`.

Події, що пише Web-частина: `enrollment.created`, `seat.offered`, `visit.requested`, `visit.charged`, `class.cancelled`
(тема `domain-events`) і `seat.released` (тема `seat-events`, ключ `class_id`); `seat.assigned` пише розподільник DPC (ЛР6). Сповіщення в таблицю `notifications` кладе `worker`;
у браузер їх доставляють шлюзи Web ЛР5.

**Показати довгу операцію з командного рядка** (демо-користувач `visitor1`, пароль із коментаря в `migrations/003_seed_demo.sql`):

```bash
curl -s -c /tmp/fitclub.cookies http://localhost:8080/v1/auth/login -H 'Content-Type: application/json' -d '{"login": "visitor1", "password": "visitor-pass"}'
```

Далі запишіться на тренування з абонементом (`POST /v1/enrollments`), візьміть `id` запису й запустіть списання; адреса операції буде в `Location`:

```bash
curl -si -b /tmp/fitclub.cookies -X POST http://localhost:8080/v1/enrollments/<id запису>/visits -H "Idempotency-Key: $(uuidgen)"
```

```bash
curl -s -b /tmp/fitclub.cookies http://localhost:8080/v1/operations/<id операції>
```

Стан іде `pending → running → succeeded | failed`. Кожне списання відбувається після 1–4 с затримки симулятора; 10 % списань
симулятор відхиляє причиною «абонемент вичерпано» (стан `failed`, абонемент не змінено). Подивитися ефект у симуляторі:
`curl -s "localhost:8090/effects?key=<id операції>"`. У клієнті те саме — кнопка «Списати заняття» на сторінці `/me`.

**Карантин.** Подія, яку `worker` не зміг обробити за `WORKER_ATTEMPTS` (3) спроб із паузою `WORKER_PAUSE_S` (2 с), потрапляє в таблицю
`quarantine` і в тему `domain-events.dlq` з причиною. Повторити оброблення (id події не змінюється):

```bash
docker compose --profile core exec worker python -m fitclub.jobs.replay <id події>
```

**Трасування (Д4.3).** З `OTEL_ENABLED=on` і профілем `obs` (Jaeger на :16686) запит, рядок `outbox`, `publisher`, `worker` і виклик
симулятора — одна траса:

```bash
OTEL_ENABLED=on docker compose --profile core --profile obs up -d --build
```

### Web ЛР5. Сповіщення через WebSocket

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О5.1 квиток, `Origin`, вихід | `backend/fitclub/web/notifications.py` (`POST /v1/ws-tickets`), `realtime/gateway.py`, `web/auth.py` (`session.ended`), `migrations/010_web_realtime.sql` | `make verify-stack` (`test_stack_live.py`); досліди `web-lab5/logout` |
| О5.2 два шлюзи, кожен у своїй групі | `realtime/gateway.py`, `realtime/hub.py`, `compose.yaml` (`gateway-a`, `gateway-b`) | `make verify-stack`; досліди `web-lab5/delivery`, `web-lab5/gateway-fault` |
| О5.3 стрічка з позиціями, підписка → буфер → історія | `realtime/feed.py`, `web/notifications.py` (`head`, історія), `realtime/reference_client.py`, `frontend/src/lib/live.ts` | `make verify-stack`; `make frontend` (11 тестів `live.test.ts`); досліди `web-lab5/positions`, `web-lab5/gateway-fault` |
| О5.4 таймер пропозиції, «тренування скасовано», «запис підтверджено» | `frontend/src/components/notifications.tsx`, `frontend/src/lib/messages.ts` | `make frontend`; вручну на :8081, сторінка «Мої записи» |
| Д5.1 реєстр «користувач — шлюз» із lease | `realtime/routes.py`, `realtime/router.py`, таблиця `gateway_route` | `make verify-stack`; дослід `web-lab5/routing` |
| Д5.2 присутність | `GET /v1/presence` (`web/notifications.py`) | `make verify-stack`; дослід `web-lab5/routing` |
| Д5.3 SSE | `realtime/gateway.py` (`/v1/sse`, `Last-Event-ID`) | `make verify-stack`; дослід `web-lab5/delivery` |
| Д5.4 100 і більше з'єднань, пам'ять | метрики шлюзу `gateway_connections` | дослід `web-lab5/connections` |
| Д5.5 heartbeat і `proxy_read_timeout` | `realtime/gateway.py` (`_pump`), `main.py`, `deploy/nginx/` | дослід `web-lab5/heartbeat` |
| Д5.6 повільний клієнт | `realtime/hub.py` (`Connection.push`, код 1013) | `make verify-stack`; дослід `web-lab5/slow-client` |
| Д5.7 `least_conn` і перезапуск шлюзу | `deploy/nginx/` (upstream `gateways`) | дослід `web-lab5/connections` |
| Д5.8 застарілий курсор → 410 | `realtime/feed.py` (`purge`), `web/maintenance.py` | `make verify-stack`; дослід `web-lab5/retention` |

![Ланцюг сповіщення: транзакція, outbox, Kafka, шлюзи, клієнт](docs/diagrams/live-chain.svg)

**Як влаштовано.** `worker` пише сповіщення через `feed.append`: рядок у `notifications` з позицією `pos` (лічильник користувача в
`notification_feed`, рядок заблоковано до коміту, тому дірок і перестановок немає) і подію `notification.created` в `outbox` — однією
транзакцією. `publisher` публікує її в тему `notifications` (ключ — id користувача), кожен шлюз читає тему у власній групі споживачів
(`GROUP_ID` = ім'я екземпляра) і кладе кадр у обмежену чергу з'єднань цього користувача. Клієнт: квиток (`POST /v1/ws-tickets`, одноразовий,
30 с, прив'язаний до сесії) → підключення з `Origin` клієнта → підписка й буфер → `GET /v1/me/notifications/head` → історія до `head` →
буфер без повторів → живі кадри лише з `pos` = застосований + 1 (більше — прогалина, її читають з історії). Вихід з системи пише `session.ended`
в `outbox` тією ж транзакцією, шлюзи закривають з'єднання цієї сесії кодом 1008 (і лише його); раз на `WS_HEARTBEAT_S` шлюз ще й сам
перевіряє сесію. Повна черга з'єднання — код 1013. Курсор, старший за те, що зберігає сервер (`NOTIFICATION_RETENTION_S`, 7 діб) — 410
`cursor-expired`; клієнт завантажує актуальний стан і продовжує з `head`.

Налаштування, що стосуються WebSocket (змінні — у `.env.example`): `WS_TICKET_TTL_S` 30, `WS_BUFFER` 64, `WS_HEARTBEAT_S` 15 (0 — вимкнено),
`WS_PING_TIMEOUT_S` 10, `DELIVERY` `fanout|routed`, `ROUTE_LEASE_S` 6, `ROUTE_REMOVAL` `lease|immediate`, `NOTIFICATION_RETENTION_S`.

**Параметри nginx для WebSocket і SSE (Д5.5)**, `deploy/nginx/`:

- `location = /v1/ws`: `proxy_http_version 1.1`, `proxy_set_header Upgrade $http_upgrade`, `proxy_set_header Connection $connection_upgrade`
  (`map $http_upgrade $connection_upgrade { default upgrade; '' close; }`), `proxy_read_timeout 60s`, `proxy_send_timeout 60s`,
  `proxy_connect_timeout 1s`; знак `=`, щоб префікс не перехоплював `POST /v1/ws-tickets` — це маршрут `app-a`/`app-b`;
- `location = /v1/sse`: `proxy_buffering off`, `proxy_read_timeout 1h`, `Connection ''`;
- upstream `gateways` — `least_conn`; інтервал heartbeat (15 с) менший за `proxy_read_timeout` (60 с) учетверо, тому з'єднання без
  сповіщень живе скільки завгодно; без heartbeat nginx закриває його рівно на 60-й секунді (дослід `web-lab5/heartbeat`).

**Показати з командного рядка.** Квиток і SSE (потік читається `curl -N`; WebSocket — у клієнті на :8081 і в еталонному клієнті
`backend/fitclub/realtime/reference_client.py`). Спочатку вхід, як у Web ЛР4:

```bash
curl -s -c /tmp/fitclub.cookies http://localhost:8080/v1/auth/login -H 'Content-Type: application/json' -d '{"login": "visitor1", "password": "visitor-pass"}'
```

```bash
TICKET=$(curl -s -b /tmp/fitclub.cookies -X POST http://localhost:8080/v1/ws-tickets -H 'Origin: http://localhost:8081' | python3 -c 'import sys, json; print(json.load(sys.stdin)["ticket"])'); curl -sN -H 'Origin: http://localhost:8081' "http://localhost:8080/v1/sse?ticket=$TICKET"
```

У другому вікні — подія, що породжує сповіщення, наприклад запис на тренування й закриття тренування персоналом (`POST /v1/classes/{id}/close`); у потоці з'явиться `event: notification` з `id: <pos>`. Те саме в браузері: сторінка «Мої записи» показує стрічку
(«Канал: наживо»), таймер пропозиції місця й повідомлення «Тренування скасовано», «Запис підтверджено».

**Присутність** (лише персонал): `GET /v1/presence` — користувачі, які зараз мають з'єднання; маршрут зникає не пізніше, ніж за `ROUTE_LEASE_S`
після загибелі шлюзу.

**Режим `routed` (Д5.1).** За замовчуванням `DELIVERY=fanout`: кожен шлюз читає всю тему. З `DELIVERY=routed` `router` читає тему `notifications`
й копіює подію лише в `notifications.<шлюз>` тих шлюзів, де в користувача є дійсний маршрут (таблиця `gateway_route`, lease поновлюється раз на
`ROUTE_LEASE_S / 3`):

```bash
DELIVERY=routed docker compose --profile core --profile rt up -d --force-recreate gateway-a gateway-b router
```

Не забудьте повернути типовий режим: `docker compose --profile core --profile rt up -d --force-recreate gateway-a gateway-b router`.

### Web ЛР6. Парні тренування й оновлення без простою (етап 11)

Картка C06 змінює правило: **парне тренування займає два місця**; запит клієнта попередньої версії без партнера, як і раніше, займає одне. Змінене обмеження й рішення — ADR [0003](docs/adr/0003-paired-enrollment-rollout.md).

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О6.1 expand → backfill порціями → прапорець → contract; межа відкату | `migrations/014_web_paired_expand.sql`, `migrations/pre/015.sh`, `migrations/015_web_paired_contract.sql`, `deploy/migrate/migrate.sh`, `web/seats.py` | `make verify-stack` (`test_stack_paired.py`); досліди `web-lab6/rollout`, `web-lab6/rollback` |
| О6.2 запити попередньої версії клієнта й подія старої схеми, таблиця сумісності | `backend/tests/compat/v0.4.0_requests.json`, `test_stack_paired.py`, нижче таблиця | `make verify-stack` |
| О6.3 `SIGTERM`: `/ready` 503, початі запити завершуються, закриття з'єднань 1012 | `platform/draining.py`, `main.py` (`_serve_api`, `_serve_gateway`), `jobs/worker.py`, `platform/kafka.py` (`consume(..., stop)`), `realtime/hub.py` (`close_gradually`) | `make test` (`test_draining.py`, `test_hub_close.py`); дослід `web-lab6/drain` |
| О6.4 rolling update `app-a` → `app-b` під навантаженням | `tools/rolling-update.sh`, `experiments/web_lab6/common.py` (`Load`) | дослід `web-lab6/rollout` |
| Д6.1 ADR змінених вимог | `docs/adr/0003-paired-enrollment-rollout.md` | прочитати |
| Д6.2 канарка на частину трафіку | `compose.yaml` (`app-canary`), `deploy/nginx/start.sh` (`CANARY_WEIGHT`), заголовки `X-App-Version`, `X-Pool` | дослід `web-lab6/canary` |
| Д6.3 прапорці окремою службою | `platform/flags.py` (OFREP), `compose.yaml` (`flags`, flagd), `deploy/flags/flags.json` | `make test` (`test_flags.py`); досліди `web-lab6/rollout`, `web-lab6/canary` |
| Д6.4 кілька вузлів | `deploy/swarm/stack.yaml`, `tools/swarm.sh`, `deploy/swarm/README.md` | `uv run --project backend python experiments/multinode/swarm.py` (після `tools/swarm.sh up`); числа — `results/multinode/` |

**Порядок оновлення.** (1) `014` expand — додає `seats` і `partner_user_id`, нічого не вимагає: попередня версія працює, її рядки мають `seats = NULL` (читаються як 1 місце). (2) Розгортання нової версії `app-a`, потім `app-b`
(`tools/rolling-update.sh`), прапорець `paired-enrollment` ще вимкнений. (3) Перевірка даних і backfill: `migrations/pre/015.sh` ставить `seats = 1` порціями по 1000 (кожна порція — окрема транзакція, `FOR UPDATE SKIP LOCKED`); у `migrate.sh` він
запускається перед `015`. (4) `015` contract — відмовляє, поки є `NULL`, потім `DEFAULT 1` і `NOT NULL`. (5) Прапорець вмикають зміною `deploy/flags/flags.json` (`defaultVariant`: `on`): служба flagd підхоплює зміну сама, екземпляри бачать її
за `FLAGS_CACHE_S` (2 с) без перезапуску. Команди: `docker compose --profile core run --rm --no-deps migrate` (всі міграції) або `MIGRATE_TO=014 docker compose --profile core run --rm --no-deps migrate` (лише expand).

**Межа відкату.** Попередню версію сервера можна повернути без жодних дій з даними, **доки немає жодного парного запису**, і навіть після `015` — її `INSERT` не називає `seats`, тому `DEFAULT 1` заповнює стовпець (дослід `rollback`: запис попередньою версією після `015` — 201, `seats = 1`).
Після ввімкнення прапорця й першого парного запису попередня версія читає його як одне місце: скасувавши пару, вона звільняє одне місце замість двох (у досліді лічильник 2, рядки дають 1). Тому порядок відкату: (1) вимкнути прапорець, (2) **новою версією** скасувати парні записи
(або дочекатися їх), (3) за потреби крок назад `015 → 014` (`ALTER … DROP NOT NULL`, `DROP DEFAULT`, індекс `enrollment_seats_unset`, видалити рядок `015` з `schema_migrations`; дані не змінюються), (4) повернути попередню версію (`APP_TAG=v0.4 docker compose --profile core up -d --no-deps --force-recreate --no-build app-a app-b`). Дослід перевіряє
обидва шляхи: без процедури лічильник розходиться з рядками, за процедурою лишається точним. Знищення нових даних відкатом не вважається.

**Таблиця сумісності версій** (N — попередня версія, 0.4.0; N+1 — нова, 0.5.0). Під час розгортання поєднання «N+1 → N» трапляється лише для парного запису, тому прапорець вмикають після оновлення всіх екземплярів.

| Хто \ кого | N (сервер, обробник) | N+1 (сервер, обробник) |
|---|---|---|
| Клієнт N | так: те саме | так: запит без партнера займає одне місце, відповідь містить усі поля контракту 0.4.0 плюс `seats: 1` і `partner_user_id: null`, які старий клієнт пропускає. Тест `test_stored_requests_of_the_previous_client…` повторює збережені запити з `tests/compat/v0.4.0_requests.json` |
| Клієнт N+1 | ні для парного запису: сервер N відхиляє невідоме поле (422, `additionalProperties: false`) — тому прапорець вмикають після оновлення всіх екземплярів; без партнера так | так |
| Рядок БД без `seats` (записала N) | так: читається як 1 місце, `coalesce(seats, 1)`. Тест `test_rows_written_by_the_previous_version…` | так, до `015` |
| Подія N (без `seats`, без `schema_version`) | так | так: тест `test_events_of_the_previous_schema_are_handled…` |
| Подія N+1 (`enrollment.created` з `seats: 2`) | так: обробник читає лише `enrollment_id`, `class_id`, `user_id`, `status`; поле зайве (окремого тесту із запущеним старим `worker` немає, перевірено читанням обробника) | так |

**`SIGTERM` (О6.3).** Перший `SIGTERM` не закриває сокет: `/ready` відповідає 503 (екземпляр виходить з пулу), протягом `DRAIN_LINGER_S` (2 с) сервер ще приймає запити, поки балансувальник помітить, відповіді мають `Connection: close`; потім чекає
завершення початих запитів (`metrics.in_flight_count() == 0`, не довше `SHUTDOWN_TIMEOUT_S` = 20 с) і закриває слухаючий сокет — нові з'єднання відхиляються, nginx бере інший екземпляр. Лише прапорця готовності для цього недостатньо: його бачить балансувальник, а сам процес без другої частини
далі приймав би запити. `worker` завершує повідомлення, що обробляється (зсув фіксується після коміту), і виходить; `publisher` дописує поточну порцію. Шлюз закриває з'єднання кодом 1012 порціями за `DRAIN_CLOSE_S` (3 с), а нові з'єднання під час зливу отримують 1012 одразу.
Другий `SIGTERM` — звичайна зупинка. `stop_grace_period` контейнерів — 30 с.

**Рахунок помилок (О6.4).** Одиниця роботи: список занять → запис на тренування → скасування. Запит «успішний» (2xx), «очікуваний» (409, 422, 429: домен відмовив, сервер зробив що мав — рахується окремо) або «технічна помилка» (5xx, скинуте чи відхилене з'єднання, таймаут).
Межа прийняття — технічні помилки ≤ 0,5 % від усіх запитів.

### DPC ЛР1. Сервіс із чергою та модель виконання

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О1.1 приймання й стани | `backend/fitclub/compute/entries.py`, `migrations/005_dpc_turnstile.sql` | `make verify-stack` |
| О1.2 обмежена черга, 429 | `backend/fitclub/compute/bounded_queue.py` | `make verify-stack`; дослід `overload` |
| О1.3 пул виконавців | `backend/fitclub/compute/engine.py` | `make verify-stack` |
| О1.4 критична секція | `backend/fitclub/compute/store.py` | `make verify-stack`; дослід `race` |
| О1.5 час і метрики | `backend/fitclub/compute/timings.py` | `make test`, `make verify-stack` |
| Д1.1 потоки й asyncio | `backend/fitclub/compute/engine.py` | дослід `models` |
| Д1.2 закон Літтла | `experiments/dpc_lab1/little.py` | дослід `little` |
| Д1.3 черга на mutex і condvar | `backend/fitclub/compute/bounded_queue.py` | `make test` |
| Д1.4 завершення за SIGTERM | `backend/fitclub/compute/server.py` | `make test`; дослід `shutdown` |

### DPC ЛР2. Паралельний чисельний розрахунок

Інтенсивність відвідувачів протягом доби (16 робочих годин, від 07:00) λ(t) = A + B·sin²(πt/16), A = 30, B = 90.
Відвідувань за проміжок [a; b] — інтеграл λ; еталон — первісна F(t) = (A + B/2)·t − (4B/π)·sin(πt/8), за добу 1200.

![Схема паралельного розрахунку і її послідовна частина](docs/diagrams/parallel-compute.svg)

Послідовна частина: перевірка запиту, поділ [a; b] на p частин, запуск процесів, збирання сум і об'єднання в порядку
номерів частин. Паралельна частина — обчислення доданків і їх складання всередині кожного процесу; процеси між собою
не спілкуються. Послідовна частина займає ≈ 4 мс запуску та ≈ 0,4 мс збирання на 2 с роботи (дослід `speedup`).

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О2.1 поділ, локальні суми, 1/2/4 процеси | `backend/fitclub/compute/{integral,parallel,integrate,forecast}.py`, `POST /v1/compute` | `make test`, `make verify-stack`; дослід `accuracy` |
| О2.2 точність: n проти 2n, межі похибок | `integral.py` (`method_error_bound`, `rounding_error_bound`) | дослід `accuracy` |
| О2.3 прискорення, профіль, гіпотеза | `experiments/dpc_lab2/speedup.py` | дослід `speedup` |
| О2.4 спільна сума без захисту, з блокуванням, локальна | `parallel.py`, параметр `mode` | дослід `shared-sum` |
| Д2.1 Монте-Карло неявок на справжньому розкладі | `noshow.py`, `POST /v1/forecasts/no-shows` | дослід `monte-carlo` |
| Д2.2 екстраполяція Річардсона | `integrate.py` (`extrapolate`), параметр `richardson` | дослід `richardson` |
| Д2.3 статичний і динамічний поділ | `parallel.py`, параметр `distribution` | дослід `distribution` |
| Д2.4 порядок складання | `integral.py` (`naive`, `pairwise`, `kahan`), параметр `order` | дослід `summation` |
| Д2.5 паралельна гістограма | `histogram.py`, `GET /v1/histogram` | дослід `histogram`, `make verify-stack` |
| Д2.6 асинхронний розрахунок і скасування | `forecast.py`, `parallel.py` (`Event`), `DELETE /v1/compute/{id}` | дослід `cancel`, `make verify-stack` |

Вибір реалізації: чистий Python без numpy, щоб час вузла був помітним і ділився між процесами (на `numpy` n = 2·10⁷ — це
соті частки секунди). Процеси запускає `multiprocessing` у режимі `forkserver` з прогрітим модулем. Клієнт: `/admin`
(лише тренер) — прогноз відвідувань, гістограма, неявки.

### DPC ЛР3. Надійне списання на вході (Ray)

![Прохід через Ray: задача, приймач ефекту й відмова після ефекту](docs/diagrams/ray-effect.svg)

Прохід у режимі `EXECUTION=ray` обробляє задача Ray: вона робить повільну перевірку абонемента (100–400 мс) і передає
ефект приймачу `PUT /v1/effects/{entry_id}` з ключем `entry_id`. Приймач — єдине місце, що змінює `club_load`,
`club_pass` і `visit_ledger`. В одній транзакції він займає ключ у `entry_effect`, змінює ресурс і записує рішення;
повторна доставка отримує збережене рішення. Виконавець ресурс не змінює, тож повтор задачі після втрати виконавця
безпечний.

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О3.1 обробка в Ray з повтором, ефект змінює приймач | `compute/ray_tasks.py`, `compute/raycluster.py`, `compute/ray_engine.py`, `compute/effects.py` | `make test`, `make verify-stack`; дослід `effects` |
| О3.2 `IN_FLIGHT_LIMIT` | `compute/ray_engine.py` | `make test` (`test_ray_engine.py`), `make verify-stack`; дослід `in-flight` |
| О3.3 таблиця ефектів, одна транзакція | `migrations/008_dpc_effects.sql`, `compute/effects.py` | `make verify-stack`; дослід `effects` |
| О3.4 відмова `after_effect_before_ack` | `compute/ray_tasks.py` (`deliver`), `platform/faults.py` | `make verify-stack`; дослід `after-effect` |
| Д3.1 актори й задачі | `compute/raycluster.py` (`ActorExecutor`), `RAY_MODE` | дослід `actors-vs-tasks` |
| Д3.2 інтеграл ЛР2 у Ray на кількох вузлах | `compute/ray_parallel.py`, параметр `backend` запиту `/v1/compute` | дослід `ray-integral`, `make verify-stack` |
| Д3.3 `Idempotency-Key` на `/v1/entries` | `compute/entries.py`, таблиця `entry_idempotency` | дослід `idempotency`, `make verify-stack` |
| Д3.4 повільний приймач і зворотний тиск | `RECEIVER_DELAY_MS` у `compute/effects.py` | дослід `backpressure` |

Вибір реалізації: Ray працює в режимі клієнта (`ray://ray-head:10001`) з контейнера `compute`; усі вузли використовують
один образ. Об'єм сховища об'єктів Ray обмежено 128 МБ на вузол: стандартна резервація (≈ 6,7 ГБ) не вміщається
у віртуальну машину Docker. Без Ray (`EXECUTION=local`) усе працює, як у ЛР1.

### DPC ЛР4. Пакетний звіт у Spark

![Пакетний звіт: від кнопки в /admin до атомарної публікації](docs/diagrams/batch-report.svg)

Звіт «відвідування за тренерами й годинами» рахує Spark: історія відвідувань (Parquet) з'єднується з довідником тренерів
(`trainers`), групується за `trainer_id` і годиною початку, а `visits` і `total_minutes` — цілі числа; середнє
`avg_minutes` = `total_minutes / visits` (середнє від середніх не береться). Задачу запускає `POST /v1/reports/main/refresh`
(202, `Location: /v1/reports/main`; повторний запуск, поки йде попередній, — 409 `report-running`) через `spark-runner`;
у браузері це кнопка «Оновити звіт» на сторінці `/admin` (маршрути Next `/api/ops/reports*`, токен DPC у браузер не потрапляє).

Набори даних лежать у томі `data`: `small` (120 000 візитів, 1,8 МБ) для звичайної роботи й тестів, `big` (20 000 000, 274 МБ, 98 файлів)
для дослідів. Їх створює генератор курсу за специфікацією [analytics/gen/history.json](analytics/gen/history.json) (зерно 20261217,
30 % візитів — у тренера `t-star`):

```bash
docker compose --profile spark exec spark-runner sh -c 'cd /generator && python generate_history.py /spec/history.json --out /data/small --extend /spec/club_columns.py --rows 120000 --jobs 2'
```

```bash
uv run --project backend python experiments/run_all.py dpc-lab4/dataset
```

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О4.1 Parquet ≥ 10⁵ рядків, гаряча частка 30 %, зерно | `analytics/gen/history.json`, `analytics/gen/club_columns.py` | дослід `dataset` (повторна генерація дає ті самі md5) |
| О4.2 з'єднання з довідником і групування, запуск із `/admin` | `analytics/jobs/report.py`, `compute/reports.py`, `frontend/src/components/analytics.tsx`, `frontend/src/app/api/ops/reports/` | `make verify-stack` (`test_stack_analytics.py`), `make frontend`, дослід `report` |
| О4.3 еталон DuckDB, порівняння за ключами | `compute/reports.py` (`reference_rows`, `GET /v1/reports/main/reference`) | `make test` (`test_reports.py`), стенд, дослід `report` |
| О4.4 план, Exchange, перекіс, соління, AQE; прогноз до запуску | `report.py` (`--join`, `--skew`, `--aqe`, `--conf`), `experiments/dpc_lab4/skew.py` | дослід `skew`; плани — `results/dpc-lab4/skew/plan-*.txt` |
| О4.5 загибель виконавця | `experiments/dpc_lab4/executor_kill.py` | дослід `executor-kill` |
| Д4.1 два засоби проти перекосу | `report.py` (`--skew salt`, AQE із розщепленням) | дослід `skew` |
| Д4.2 broadcast проти shuffle | `report.py` (`--join broadcast\|shuffle`) | дослід `broadcast` |
| Д4.3 атомарна публікація | `report.py` (каталог `.staging-<run>` → `reports/<run>`, `current.json` через `os.replace`) | дослід `publish` |
| Д4.4 дослідження одного чинника | `--partitions` (`spark.sql.shuffle.partitions`) | дослід `partitions` |

Вибір реалізації: кластер — `spark-master` і два `spark-worker` по 2 ядра й 2 ГБ; драйвер працює в `spark-runner` (клієнтський режим),
журнал подій пишеться в `/data/spark-events`, його читає `spark-history` (http://localhost:18080) — з нього досліди беруть
стадії, завдання й плани. Якщо в запиті немає `join` і `skew`, Spark вирішує сам; параметри `join`, `skew`, `partitions`, `conf`
і `publish` потрібні лише дослідам, а Spark-налаштування `conf` проходять перевірку за шаблоном `spark.<ім'я>=<значення>`.
Для `publish=in-place` покажчик переписується на місці — це режим лише для досліду О4.5/Д4.3, його не вмикає ні кнопка, ні типовий запит.

### DPC ЛР5. Потокова обробка подій проходів

![Потік: Kafka → дедуплікація → вікна за водяним знаком → upsert у PostgreSQL](docs/diagrams/stream-panel.svg)

Потокова задача `analytics/jobs/stream.py` (сервіс `stream`, профіль `stream`) читає тему `entries`, бере час із тіла події
(`event_time`, а не з Kafka), відкидає повтори `event_id` у межах водяного знака (`dropDuplicatesWithinWatermark`), рахує за
15-хвилинними вікнами окремо `in` і `out` для кожного `club_id` і в режимі `append` видає лише фіналізовані вікна. Пакет
записується в таблицю `panel_window` через `INSERT … ON CONFLICT (club_id, window_start) DO UPDATE` у `foreachBatch`,
тож повторна доставка пакета після відновлення з контрольної точки нічого не подвоює; `panel_batch_log` зберігає кількість спроб
доставки пакета. Панель віддає `GET /v1/panel`, а `GET /v1/panel/batch` рахує те саме з усієї теми без Spark — для порівняння О5.5.
У браузері вікна показує картка «Навантаження за 15-хвилинними вікнами» на `/admin`.

**Яка подія фіналізує останнє вікно (О5.2).** Водяний знак — це найбільший час події мінус `WATERMARK_MINUTES` (5 хв) і рухається
він лише подіями. Вікно виходить, коли знак доходить до його кінця, тож останнє вікно ніколи не закриється само: потрібна ще
одна подія з часом принаймні `кінець вікна + 5 хв`. У наборі курсу це службова подія `tick` в кінці файлу (клуб `tick`,
`direction: tick`; у панель не потрапляє, бо не `in` і не `out`). Без неї панель показує на одне-два вікна менше (дослід `windows`: два вікна до `tick`, чотири після).

Події в тему кладе генератор курсу (`tools/dpc_jsonl_to_kafka.py`), турнікет `POST /v1/entries` у Kafka не пише. Параметри
(змінні сервісу `stream`): `WATERMARK_MINUTES` (5), `WINDOW_MINUTES` (15); дослідам доступні також `--slide-minutes`, `--dedup`,
`--sink naive`, `--max-offsets-per-trigger`, `--crash-after-write`.

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О5.1 дедуплікація за `event_id` | `analytics/jobs/stream.py` (`dropDuplicatesWithinWatermark`) | дослід `dedup` |
| О5.2 вікна 15 хв, `in` і `out`, водяний знак, лише фіналізовані; контрольний набір курсу | `stream.py`, `migrations/011_dpc_panel.sql`, `compute/panel.py` | `make test` (`test_panel.py`), `make verify-stack`, дослід `windows` |
| О5.3 два значення затримки водяного знака на одному `late.jsonl` | `experiments/dpc_lab5/watermark.py` | дослід `watermark` |
| О5.4 відновлення з контрольної точки, ідемпотентний upsert | `stream.py` (`Sink`, `--crash-after-write`), `panel_batch_log` | дослід `recovery` |
| О5.5 `/v1/panel/batch` дорівнює потоку | `compute/panel.py` (`build_panel`) | `make verify-stack`, дослід `panel-batch` |
| Д5.1 ковзне вікно | `stream.py` (`--slide-minutes 5`), параметр `slide_minutes` панелі | дослід `sliding` |
| Д5.2 власний стан із тайм-аутом сесії (час перебування) | `analytics/jobs/dwell.py`, `migrations/012_dpc_dwell.sql` | дослід `sessions` |

Дослід запускає власний екземпляр задачі з окремою таблицею `panel_x_<назва>` і контрольною точкою `/data/checkpoints/lab5-<назва>`;
тема й дані — з `data/lab5/` (не в git). Запуск потоку для роботи:

```bash
docker compose --profile core --profile stream up -d --build
```

### DPC ЛР6. Розподільник місць і координація (етап 10)

![Розподільник місць: оренда в etcd, покоління на ресурсі, обмін подіями з Web](docs/diagrams/seat-allocator.svg)

Звільнене місце розподіляє не Web, а **розподільник** DPC-частини: два процеси `coordinator-a` і `coordinator-b` (`ROLE=coordinator`, профіль `coord`)
змагаються за роль `/roles/assigner` в etcd. Власник — той, хто першим створив ключ (`txn`: «ключа ще немає») з орендою TTL 5 с; оренду
продовжує окремий потік кожні TTL/3, другий координатор раз на 0,5 с пробує знову. **Покоління — ревізія etcd**, на якій створено ключ
(`create_revision`), тож воно лише зростає. Новий власник реєструє покоління в таблиці `seat_generation` на ресурсі (приймається лише більше за всі наявні)
і читає `seat-events` із зсувів, які прийняв ресурс (`seat_progress`). Для кожного `seat.released` власник бере першу людину черги без чинного призначення
(вигляд `assignable_queue`, лише читання) і пише в ресурс. Запис — **одна транзакція**: перевірка, що покоління дорівнює найбільшому зареєстрованому →
`seat_assignment` → подія `seat.assigned` в `outbox` (тема `seat-events`, ключ `class_id`) → зсув читання → рядок `seat_history`. Застаріле чи
незареєстроване покоління відхиляється, а відмова теж лишається в історії. Лише оренди й перевірки в координаторі недостатньо: заморожений процес не бачить, що оренда спливла,
тому перевірку виконує ресурс (ADR [0002](docs/adr/0002-seat-allocator-coordination.md)).

Web у режимі `SEAT_ALLOCATOR=dpc` лише пише `seat.released`; `worker` читає `seat.assigned` (друга група `worker-seats`) і застосовує призначення **один раз
за `assignment_id`** (таблиця `applied_assignment`): людина стає `offered`, `offer_expires_at = зараз + 15 хв`, далі йде звичайний `seat.offered` → сповіщення → шлюзи.
Місткість Web ще раз перевіряє сам під замком заняття, тож призначення, що вже не підходить, пропускається з причиною (`not-waiting`, `no-free-seat`, `class-closed`).
У типовому режимі `SEAT_ALLOCATOR=local` усе працює, як до етапу 10 (місце пропонує сам Web у транзакції скасування); `make verify-stack` перевіряє обидва режими.
Запуск: `SEAT_ALLOCATOR=dpc docker compose --profile core --profile coord up -d --build`.

DPC API: `GET /v1/coordinator` (власник, покоління, чинне зареєстроване покоління), `GET /v1/history` (історія ресурсу), `GET /v1/history/check?after=<seq>`
(інваріанти історії); та сама перевірка з командного рядка — `docker compose --profile core --profile coord exec -T compute python -m fitclub.coordination.check [--after N]`
(код виходу 0, якщо порушень немає). Інваріанти: І1 — зареєстровані покоління зростають; І2 — після реєстрації покоління G немає прийнятих записів меншого;
І3 — одне звільнене місце має не більше одного прийнятого призначення; І4 — мітки Лемпорта ресурсу зростають; І5 — покоління прийнятого запису зареєстрував саме його власник.

| Пункт | Де реалізовано | Як перевірити |
|---|---|---|
| О6.1 оренда etcd TTL ≤ 5 с із продовженням, `GET /v1/coordinator`, вимір перемикання | `coordination/lease.py`, `allocator.py`, `compute/coordinator.py` | `make verify-stack` (`test_stack_seats.py`), дослід `transition` |
| О6.2 покоління на ресурсі, перевірка в транзакції запису, історія | `coordination/resource.py`, `migrations/013_dpc_coordination.sql` | `make verify-stack`, дослід `fencing` |
| О6.3 пауза власника довше за оренду, відхилення застарілого запису, `GET /v1/history`, одна команда перевірки, повтор без захисту | `allocator.py` (`slow_allocator`), `coordination/check.py` | `make verify-stack` (`test_a_coordinator_paused…`), дослід `fencing` |
| Д6.1 лінеаризовність історії одного регістра | `coordination/linearizability.py` | `make test` (`test_coordination.py`), дослід `linearizability` |
| Д6.2 годинники Лемпорта в журналах | `coordination/lamport.py`, журнали `coordinator.*` і `worker.seat_assigned`, `seat_history.lamport` | `make test`, дослід `lamport` |
| Д6.3 ADR координації | `docs/adr/0002-seat-allocator-coordination.md` | прочитати |
| Д6.4 кілька вузлів | `deploy/swarm/stack.yaml`, `tools/swarm.sh`, `deploy/swarm/README.md` | `uv run --project backend python experiments/multinode/swarm.py` (після `tools/swarm.sh up`); числа — `results/multinode/` |
| Контракт `seat.released` / `seat.assigned` | `contracts/asyncapi.yaml`, `web/seats.py` (`apply_assignment`), `jobs/worker.py` | `make contracts`, `make verify-stack`, дослід `integration` |

**Контракт подій** (тема `seat-events`, 3 партиції, ключ `class_id`, формат CloudEvents, `schema_version` 1). `seat.released`: `enrollment_id`, `class_id`, `user_id`,
`reason` (`cancelled` або `expired`). `seat.assigned`: `assignment_id`, `release_id` (id події `seat.released`), `class_id`, `enrollment_id`, `generation`, `lamport`.
Дублі `seat.released` розпізнає координатор за `release_id` в історії; дублі `seat.assigned` — Web за `assignment_id`. Порядок гарантовано лише в межах заняття (один ключ);
призначення, що прийшло раніше за звільнення чи запізнилося, не ламає стан (місткість і статус перевіряються наново). Недоступність частини: коли розподільник зупинений,
Web скасовує як звичайно, подія чекає в Kafka, а чергу розподіл просуває після повернення; коли зупинений `worker` Web, `seat.assigned` чекає в Kafka й застосовується після повернення.

## 7. Досліди

Перевірки проєкту:

```bash
make verify
```

`verify` = `verify-static` (ruff, pytest, лінтери контрактів, eslint, tsc, збирання клієнта,
`docker compose config`) + `verify-stack` (стенд `core` і smoke-тести на ньому; потрібен працюючий Docker). Частина `verify-stack` з `test_stack_analytics.py` (ЛР4 і ЛР5 DPC) зупиняє вузли Ray і піднімає профілі `spark` і `stream`; остання частина (`test_stack_seats.py`, ЛР6 DPC) зупиняє Spark і піднімає профіль `coord` зі `SEAT_ALLOCATOR=dpc`, а потім повертає типовий режим.
| Дослід | Команда | Що видно |
|---|---|---|
| Головна операція, помилки, список (ЛР1) | записано на етапі 1, до появи входу (коміт `d73fba3`, заголовок `X-User-Id`) | справжні запити й відповіді — [results/web-lab1/session.txt](results/web-lab1/session.txt) |

Досліди Web ЛР2 запускаються на піднятому `core`: `uv run --project backend python experiments/run_all.py <назва>`.
Вони працюють з тимчасовими користувачами й тренуваннями (префікс `x-`) і видаляють їх; параметри та числа —
у `results/web-lab2/<дослід>/`.

| Дослід | Режим і дані | Очікування | Результат |
|---|---|---|---|
| `web-lab2/invariant`, О2.1 | 20 запитів на 1 місце і 200 на 10 місць через обидва екземпляри, по 5 прогонів | записано рівно стільки, скільки місць | 1 і 10 у всіх 10 прогонах, решта — 409 |
| `web-lab2/lost-response`, О2.3 | `app-a` завершується після коміту, повтор через `app-b`, 5 разів | збережена 201, один запис | 5 з 5: той самий `id`, один рядок у базі |
| `web-lab2/offers`, Д2.3, Д2.5 | 10 скасувань, кожне двічі, одночасно на обидва екземпляри; 30 у черзі | рівно 10 пропозицій першим десятьом | 5 з 5 прогонів |
| `web-lab2/rate-limit`, Д2.1 | 200 запитів одного користувача, по черзі на два екземпляри | пройде 120 | 120 пройшло (60 + 60), 80 × 429 |
| `web-lab2/resources`, Д2.6 | рядок тренування заблоковано ззовні | 503 за 2 с або за 5 с | `database-timeout` 2,1 с; 40 запитів: 10 × `database-timeout` + 30 × `pool-exhausted`; `request-timeout` 5,0 с |
| `web-lab2/explain`, Д2.7 | 100 000 записів, запит списку, 15 повторів | з індексом без сортування всієї вибірки | медіана 3,02 мс → 0,15 мс, буферів 1660 → 29 |
| `web-lab2/compare`, Д2.2 | 40 одночасних запитів; три форми навантаження; по 5 прогонів | обидва способи тримають інваріант | без захисту 67–69 записів на 50 місць (5/5), обидва способи — рівно 50. Медіани, запитів/с, блокування / умовний `UPDATE`: 807 / 335 (50 місць, 600 запитів), 551 / 699 (600 місць), 494 / 410 (50 місць, 6000 запитів) |

Режим без захисту: `INVARIANT_MODE=unprotected`. Він діє лише на тренування, створені з `guarded = false`
(їх робить дослід `compare`); на демоданих лишається блокування.

Графіки для звіту: `uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab2/plots.py`.

Досліди Web ЛР3 запускаються так само; виміри — у `results/web-lab3/<дослід>/`.

| Дослід | Режим і дані | Очікування | Результат |
|---|---|---|---|
| `web-lab3/access`, О3.1, О3.2 | анонім, власник, інший відвідувач, тренер; 15 запитів і 8 кроків життя сесії | чужий об'єкт — 404, не та роль — 403, відмова нічого не змінює | усі відповіді очікувані, жодна відмова не змінила базу |
| `web-lab3/csrf`, О3.3 | запис із дійсним cookie, 10 поєднань `Origin` і `Sec-Fetch-Site` | проходять лише наш клієнт і клієнт без браузера | 2 × 201, 8 × 403 без жодного рядка в базі |
| `web-lab3/jwt-revocation`, Д3.1 | токен на 30 с, вихід на 5-й секунді, опитування обох екземплярів щосекунди | без відкликання токен живе до 30 с, із ним — до 5 с | без відкликання 50 успішних запитів після виходу, із ним 0 |
| `web-lab3/login-limit`, Д3.3 | 12 хибних паролів поспіль через два екземпляри; 100 хибних одночасно | перевірено буде лише 5 | 5 × 401 і 7 × 429; у залпі 5 × 401 і 95 × 429 |
| `web-lab3/oidc`, Д3.2 | справжній Keycloak 26.8.1, користувачі `user1` і `staff1` | сесія з правильною роллю; чуже або повторне повернення — 400 | 10 перевірок із 10 |

Графік для звіту: `uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab3/plots.py`.

Досліди DPC ЛР1 запускаються на піднятому `core`. Кожен сам перезапускає `compute` з потрібними параметрами,
створює тестові зали й абонементи з префіксом `x-`, наприкінці видаляє їх і повертає типові параметри. Числа,
параметри та умови запуску записуються в `results/dpc-lab1/<дослід>/`.

| Дослід | Команда | Дані | Очікування | Результат |
|---|---|---|---|---|
| `overload`, О1.2 | `uv run --project backend python experiments/run_all.py overload` | черга 50, 4 виконавці, 64 клієнти, 60 с | черга стоїть повною, p95 `/health` ≤ 100 мс | черга 42–50, 995 × 202, 7232 × 429, p95 `/health` 5,4 мс |
| `race`, О1.4 | `uv run --project backend python experiments/run_all.py race` | зал на 10 місць, 200 входів, 16 виконавців, по 5 прогонів | без секції людей більше 10, із секцією рівно 10 | без секції 15–16, із секцією 10 у всіх прогонах |
| `shutdown`, Д1.4 | `uv run --project backend python experiments/run_all.py shutdown` | SIGTERM за повної черги | прийняті дообробляються, нові отримують 503 | 54 з 54 `done`, 17 відповідей 503, код виходу 0 |
| `little`, Д1.2 | `uv run --project backend python experiments/run_all.py little` | пуассонівський потік 4, 8, 12 запитів/с по 120 с | L відрізняється від λW не більш ніж на 10% | −2,3%, −0,4%, −0,8% |
| `models`, Д1.1 | `uv run --project backend python experiments/run_all.py models` | 4 і 32 виконавці, по 3 прогони кожної моделі | близько 16 і 128 запитів/с для обох моделей | 15,6 і 15,8 за 4 виконавців; 124,7 і 122,9 за 32 (потоки й asyncio) |

Числа отримано 2026-12-17 на Apple Silicon (10 ядер), Docker 29.8.2 (VM 10 CPU / 7,7 ГіБ), без інших запущених
контейнерів. Досліди з затримками чутливі до стороннього навантаження на машину: запускайте їх, коли вона вільна.

Досліди DPC ЛР2 запускаються на піднятому `core`: `uv run --project backend python experiments/run_all.py dpc-lab2/<назва>`;
результати — `results/dpc-lab2/<назва>/` (CSV, `summary.json` з умовами запуску). Прискорення на цьому комп'ютері
вимірювалось на Apple M4 з 10 фізичними ядрами (4 продуктивні й 6 енергоефективних), у VM Docker — 10 CPU.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `accuracy`, О2.1, О2.2 | основна задача, n = 2·10⁷, 1/2/4 процеси; [0; 5], n = 20·2ᵏ; e^x на [0; 1] | похибка в допуску; порядки 2 і 4 | відносна похибка 0 або 1,9·10⁻¹⁶; порядки 2,0 і 4,0; межа методу покриває похибку |
| `speedup`, О2.3 | n = 2·10⁷, по 7 прогонів 1/2/4 процеси, py-spy, керуючий дослід | T₁ ≥ 1 с, пояснення втрати Ep | T₁ = 1,95 с; Sp = 1,83 і 3,06, Ep = 0,92 і 0,77; 4 окремі запити по 1 процесу — також 0,77 |
| `shared-sum`, О2.4 | 4 процеси, n = 10⁶, пакети 1/16/256/4096, по 5 прогонів | без захисту сума губиться | губиться 1,7 % (пакет 1) і 3,7 % (16); блокування й локальні суми — у допуску |
| `summation`, Д2.4 | n і 2n до 4·10⁷, три порядки | Кахан ≤ попарний ≤ послідовний | 3,2·10⁻¹² / 2,3·10⁻¹³ / 0 на 2·10⁷ |
| `distribution`, Д2.3 | n = 4·10⁶, 4 процеси, рівні й нерівні частини | динамічний виграє на нерівних | 0,56 с проти 0,41 с (`skew` 8); рівні — 0,136 с обидва |
| `richardson`, Д2.2 | [0; 5], n = 20…640 | порядок 4 (6 для Сімпсона) | 4,0 і 6,0; трапеції з екстраполяцією = Сімпсон 2n |
| `monte-carlo`, Д2.1 | розклад на 60 днів, 10²…10⁶ вибірок | збіжність N^−½, однаково для 1/2/4 процесів | N^−0,54; відповіді однакові; середніх — N^−2,00 |
| `histogram`, Д2.5 | 2·10⁶ візитів, по 5 прогонів 1/2/4 | рівно як послідовно | 15 із 15; T₁ = 1,99 с, Sp₄ = 3,08 |
| `cancel`, Д2.6 | n = 3·10⁸, 4 процеси, скасування через 0…2 с, 20 разів | активних частин 0 за ≤ 1 с | максимум 17 мс, результату немає |

Графіки DPC ЛР2: `uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab2/plots.py`.

Досліди DPC ЛР3 запускаються на піднятих `core` і `ray` (кожен сам перезапускає `compute` з потрібними змінними й
повертає типовий режим): `uv run --project backend python experiments/run_all.py dpc-lab3/<назва>`; результати — `results/dpc-lab3/<назва>/`.
Ray-вузли ділять 10 CPU віртуальної машини з рештою стенда; на цій машині кластер має 5 CPU на 3 вузлах.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `effects`, О3.1, О3.3 | 60 проходів через Ray, потім 3 повторні доставки кожного ефекту й по 8 одночасних для 10 ефектів | ефект один | 60 з 60 `done`; лічильники (`inside`, `visit_ledger`, списано, `entry_effect`) = 60 до й після 260 повторних доставок, усі відповіді `replayed` |
| `after-effect`, О3.4 | 5 разів прохід із відмовою; 10 проходів при одному маркері | один рядок журналу, одне списання, інваріант | 5 з 5: `done`, 1 рядок, 1 списання, `fault.hit` рівно 1; 10 проходів — 10 `done`, 10 рядків, 1 влучання |
| `in-flight`, О3.2 | ліміти 2, 8, 32; 160 проходів, виклик 300 мс, 3 прогони | у польоті ≤ ліміту; ≈ 6, 23, 80 проходів/с | у польоті рівно 2, 8, 32; 6,2, 17,5 і 46,0 проходів/с (прогноз збувся лише для 2) |
| `actors-vs-tasks`, Д3.1 | 160 проходів, ліміт 8, 3 прогони по черзі | різниця < 10 % | задачі 17,6 проходів/с (17,4–17,6), актори 18,5 (18,4–23,5); перший прохід 2,08 і 2,02 с |
| `ray-integral`, Д3.2 | n = 2·10⁷, 1/2/4 частини, процеси проти Ray, 3 прогони | те саме значення; Ray не швидше | 1,95 / 0,98 / 0,62 с проти 1,95 / 1,01 / 0,61 с; частини на 1, 2, 3 вузлах |
| `idempotency`, Д3.3 | 50 ключів ×4 повтори; той самий ключ з іншим тілом; 20 ключів ×8 одночасно; без ключа | один прийом на ключ | 71 запис, 71 рядок журналу, 71 списання; 409 `idempotency-key-reuse` у 50 з 50; без ключа 202 і 409 |
| `backpressure`, Д3.4 | затримка 0 і 300 мс, 18 проходів/с по 30 с, 3 прогони | з затримкою ≈ 12,7 проходів/с, 429 з'являються | 17,8 проти 12,4 проходів/с; p95 0,60 проти 3,77 с; 429 — 0 і 23 % |

Графіки DPC ЛР3: `uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab3/plots.py`.

Досліди DPC ЛР4 запускаються на піднятих `core` і `spark` (`uv run --project backend python experiments/run_all.py dpc-lab4/<назва>`).
Для них потрібен набір `big` (20 млн візитів): `dataset` створює його сам. Задачі йдуть через API, а числа стадій і плани беруться з
`spark-history`; на кожну пару «варіант × повтор» припадає один запуск Spark. Результати й умови — `results/dpc-lab4/<назва>/`;
повторювані варіанти чергуються, щоб повільне тло не лягло на один з них.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `dataset`, О4.1 | 120 000 і 20 000 000 візитів, зерно 20261217 | гаряча частка 30 %, однакові md5 при повторі | 0,2979 і 0,3001; md5 `d0769524…` повторився |
| `report`, О4.2, О4.3 | `small` і `big`, звіт Spark проти DuckDB | 3000 груп збігаються за ключами; сума візитів = рядків історії | 0 відмінностей в обох; 120 000 і 20 000 000; середнє від середніх помиляється на 1,55 і 0,08 хв |
| `skew`, О4.4, Д4.1 | `big`, 5 повторів: без засобу, соління, AQE, AQE з розщепленням, broadcast | перекіс видно в стадії з'єднання; засоби його зменшують | записів у найбільшому завданні 6,00 млн (без засобу) → 0,49 (соління), 6,00 (AQE із зниженими порогами: завдання лише об'єднано, розщеплення немає), 3,50 (AQE з розщепленням); задача цілком 11,9 / 16,1 / 11,6 / 10,8 / 8,2 с |
| `broadcast`, Д4.2 | `big`, 5 повторів | broadcast без перемішування великого боку | 7,6 проти 11,6 с; Exchange 1 проти 2; після перемішування прочитано 0,6 проти 175,5 МіБ |
| `partitions`, Д4.4 | `shuffle.partitions` 4 / 16 / 200 / 1000, 3 повтори | мінімум посередині | 11,2 / 10,3 / 11,6 / 18,2 с; найдовше завдання з'єднання 6,4 / 3,9 / 2,3 / 1,9 с |
| `publish`, Д4.3 | чотири читачі опитують звіт без перерви, поки публікується новий | жодного розірваного читання | атомарно 830 відповідей, 0 розірваних; на місці 925, з них 35 без звіту (покажчик на мить порожній) |
| `executor-kill`, О4.5 | `kill -9` виконавця через 1,5 / 3,5 / 5,5 с після його появи | звіт готовий і правильний | завжди `done` і збіг з еталоном: 9,1 (без відмови) / 9,5 / 11,1 / 12,7 с; 0 / 2 / 6 невдалих завдань |

Графіки: `uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab4/plots.py`.

Досліди DPC ЛР5 запускаються на піднятих `core` і `spark` (потокова задача експерименту — власний екземпляр, сервіс `stream` не потрібен):
`uv run --project backend python experiments/run_all.py dpc-lab5/<назва>`. Події — сценарії генератора курсу (`normal`, `duplicates`,
`late`, `mixed`), 2400 розрізнених подій у двох клубах за дві години, одна партиція теми, мікропакети по 50–100 подій.
Результати — `results/dpc-lab5/<назва>/`; повні журнали Spark (27 МБ) лежать у `results/dpc-lab5/logs/` і в git не потрапляють.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `dedup`, О5.1 | `normal`, `duplicates` (341 повтор), `duplicates` без дедуплікації | з дедуплікацією збіг з еталоном; без — завищення | 2400 і 2400 (збіг); без неї 2741; стан дедуплікації ≤ 329 рядків при 2400 різних подіях |
| `windows`, О5.2 | контрольний набір курсу з 6 подій + `tick`; перемішаний порядок надходження | до `tick` лише закриті вікна, після — усі чотири | 2 вікна до `tick`, 4 після (= очікуваному); перемішаний порядок дає ті самі 4 |
| `watermark`, О5.3 | `late.jsonl` (20 % запізнілих), затримка 1 і 8 хв, одна партиція | менша затримка — менше чекання, більше втрат | 1 хв: пораховано 2121, відкинуто 279 (11,6 %), чекання вікна 5,2 хв (медіана); 8 хв: 2400, 0, 11,2 хв; без дедуплікації при 1 хв відкинуто 45 |
| `recovery`, О5.4 | аварія після запису пакета 5, перезапуск із тієї ж контрольної точки; upsert і наївний запис; `kill -9` драйвера | вікна збігаються з прогоном без аварії | див. таблицю результатів у `results/dpc-lab5/recovery/` |
| `panel-batch`, О5.5 | `mixed` (затримка 5 хв) і `late` (затримка 1 хв) | перший збігається, другий — ні | `mixed`: 16 вікон збіглися, 2414 подій; `late`: 16 вікон відрізняються (2121 проти 2400, відкинуто 279) |
| `sliding`, Д5.1 | `mixed`, вікно 15 хв, крок 5 хв | сума `in + out` у 3 рази більша | 52 вікна збіглися з пакетним розрахунком; 7242 = 3 × 2414 |
| `sessions`, Д5.2 | 6 учасників, тайм-аут 180 хв | 6 сесій, одну закриває тайм-аут | до другого `tick` 5 сесій, після нього 6; усі збігаються з очікуваними |

Графіки: `uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab5/plots.py`.

Досліди DPC ЛР6 запускаються на піднятих `core` і `coord` зі `SEAT_ALLOCATOR=dpc` (`uv run --project backend python experiments/run_all.py dpc-lab6/<назва>`);
вони працюють із власними користувачами й заняттями `x6-…`, у кінці їх видаляють, а координатори повертають на типові налаштування. Результати — `results/dpc-lab6/<назва>/`.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `transition`, О6.1 | 8 разів `docker kill` власника і 8 разів `docker stop`; час від повернення команди до появи нового власника, зареєстрованого на ресурсі | аварія: ≈ TTL (5 с); коректна зупинка: частки секунди | `kill`: ключ зник через 3,7–5,0 с (медіана 4,7), нове покоління зареєстровано через 4,2–5,1 с (медіана 5,1); `stop`: 0,02–0,38 с (медіана 0,16); з моменту видачі команди 4,4–5,3 і 0,31–0,70 с |
| `fencing`, О6.2, О6.3 | клас на одне місце, власник і двоє в черзі; власника заморожено (`docker pause`) після того, як він узяв `seat.released`, поки не став власником інший; потім розморожено; 3 прогони із захистом і 3 без | із захистом застарілий запис відхилено, інваріанти цілі; без — порушено | із захистом у всіх 3: 1 прийняте призначення (нове покоління), 1 відхилене (`stale-generation`), прийнятих записів старого покоління після нової реєстрації 0, перевірка історії без порушень, у Web 1 пропозиція; без захисту в усіх 3: 2 прийняті призначення одного місця (двом людям), 1 прийнятий запис старого покоління, перевірка знаходить І2 й І3; Web другу пропозицію не дав (`no-free-seat`: місткість перевіряється ще раз). Новий власник після паузи — через 4,1–5,7 с |
| `linearizability`, Д6.1 | 4 клієнти, по 12 операцій (запис, читання, compare-and-swap) над одним ключем etcd, 20 історій; контроль — читання з копії на 30 мс | etcd лінеаризований, контроль — ні | etcd 20 з 20 лінеаризовані; контроль 0 з 20; перевірка однієї історії до 2,1 мс |
| `lamport`, Д6.2 | 5 звичайних звільнень місця, журнали координаторів, ресурсу й `worker` | причина менша за наслідок, у процесі мітки зростають | 5 з 5 ланцюжків «рішення → ресурс → застосування» зростають (наприклад 374 → 375 → 376); у кожному процесі мітки зростають; у `fencing/lamport_story.csv` видно, що мітка не дорівнює реальному порядку: рішення призупиненого координатора має меншу мітку, ніж нового власника, хоч сталося пізніше |
| `integration` | 10 звільнень; дублі, перестановка, запізніле, зупинка розподільника й `worker` Web на 10 с | один ефект на кожну подію, жодна частина не вимагає іншу | звільнення → пропозиція 124–408 мс (медіана 348); дубль `seat.released` — 1 призначення; дубль `seat.assigned` — 1 пропозиція; призначення раніше звільнення — `no-free-seat`; запізніле — `not-waiting`; розподільник зупинено — скасування 12 мс, черга чекає, рух через 8,7 с після команди запуску; `worker` зупинено — призначення в Kafka, застосовано через 11,6 с після запуску |

Досліди Web ЛР4 запускаються на піднятому `core` (`uv run --project backend python experiments/run_all.py web-lab4/<назва>`); вони
перезапускають `external-sim`, `publisher`, а `trace` — ще й `app-a`, `app-b`, `worker` і підіймає `obs`, а потім повертають
типові налаштування. Результати — `results/web-lab4/<назва>/`.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `publisher-fault`, О4.4 | 5 разів скасування з відмовою `publisher_before_send` | події опубліковано по одній копії з тими самими `id` | 5 з 5: по 1 копії `seat.released` і `seat.offered`, те саме `id`, 1 сповіщення; затримка 0,55–1,93 с |
| `worker-fault`, О4.4 | 5 списань, які симулятор приймає, і 4, які відмовляє; відмова `after_external_before_commit` | 1 ефект або жодного, одне списання, ≈ 5 с | 9 з 9: симулятор обчислив 1 раз, повторив 1 раз; ефект 1/0, абонемент −1/0; час 10,0–12,6 с (прогноз за часом не справдився) |
| `duplicates`, О4.2, О4.3 | по 5 копій оброблених `visit.requested` і `seat.offered` | жодної дії від копій | 0 викликів симулятора, 0 змін абонемента, 0 нових сповіщень |
| `outage`, Д4.4 | симулятор недоступний 3 с і 60 с, потім повторення з карантину | 3 спроби, пауза 2 с, карантин ≈ 4–5 с, той самий `id` | спроби з паузою 2,01 с; карантин через 4,71 с; повторення — `succeeded`, ефект 1, абонемент −1 |
| `skip-locked`, О4.2 | 30 000 рядків, 1/2/3 `publisher` | кожен рядок один раз; ×1,5–2,5 для трьох | 5 529 / 10 754 / 11 567 рядків/с (×1,95 і ×2,09); 30 000 різних `id` у кожному прогоні |
| `polling`, О4.5 | 8 списань на клієнт: за `Retry-After` проти кожних 100 мс | менше запитів, запізнення ≤ `Retry-After` | 1,9 проти 18,2 запиту на операцію; запізнення до 1,48 проти 0,12 с |
| `trace`, Д4.3 | одне списання з `OTEL_ENABLED=on`, Jaeger | одна траса через `app`, `publisher`, `worker` | 25 відрізків, ланцюг батьківських відрізків збігається з очікуваним |

Графіки Web ЛР4: `uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab4/plots.py`.

Досліди Web ЛР5 запускаються на піднятих `core` і `rt` (`uv run --project backend python experiments/run_all.py web-lab5/<назва>`): вони
перезапускають `gateway-a`, `gateway-b`, `router`, а `retention` — ще й `app-a`, `app-b`; після кожного повертають типові налаштування.
Користувачі й дані — тимчасові (префікс `x-`). Результати й умови запуску — `results/web-lab5/<назва>/`. Вся серія — близько 12 хвилин.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `delivery`, О5.2, Д5.3 | 30 користувачів: 10 на кожен шлюз і 10 з двома з'єднаннями; ще 5 SSE; по 10 сповіщень, 5/с | кожен клієнт має позиції 1…10 по разу | 35 із 35 клієнтів; p50 129–136 мс, p95 194–201 мс, максимум 217 мс; шлюзи прочитали по 300 подій |
| `logout`, О5.1 | 20 з'єднань за cookie й 20 за JWT; вихід у різні моменти; ще 10 з зупиненим `publisher` | усі закриті кодом 1008 | 40 із 40; медіана 0,10 і 0,12 с, максимум 0,21 с; без `publisher` — 10,2…14,8 с (перевірка сесії шлюзом); 20 із 20 квитків після виходу відхилено |
| `positions`, О5.3 | 16 записувачів × 50 рядків одного користувача; читач із курсором | жодного пропущеного рядка | з `bigserial` читач не побачив 496 із 800; з лічильником — 0, але 82 запису/с проти 1 275 |
| `gateway-fault`, О5.3 | `docker kill gateway-a` на 4-й секунді; 20 користувачів × 40 сповіщень | позиції 1…40 по разу, клієнти повертаються | 20 із 20; найдовша пауза 1,26 с (на живому шлюзі 0,62 с), 10 перепідключень, 5 повторів відкинуто |
| `routing`, Д5.1, Д5.2 | `fanout` і `routed`; маршрут `lease` і `immediate`; присутність після `kill` з lease 3/6/12 с і після `stop` | `routed` вдвічі менше прочитаних подій; присутність гасне ≤ lease | 400 → 200 подій; дарма надіслано 100 → 0; присутність 3,2 / 5,1 / 12,1 с і 0,5 с після `stop` |
| `heartbeat`, Д5.5 | 100 с простою через nginx з heartbeat і 90 с без нього; клієнт, що не відповідає на ping | 60 с без heartbeat; ≈ 25 с до виявлення | відкрито 100 с (6 heartbeat); без — закрито на 60,0 с (1006); шлюз звільнив з'єднання через 25,3 с |
| `slow-client`, Д5.6 | `WS_BUFFER` 16, 64, 256; клієнт, що не читає; сповіщення по 60 000 байт | черга ≤ межі, код 1013, клієнт доганяє | закрито після 82 / 138 / 321 сповіщень; черга 16 / 64 / 256; після повернення 83 / 139 / 322 позицій без дірок |
| `connections`, Д5.4, Д5.7 | 100…400 з'єднань; 20 з'єднань до й після перезапуску `gateway-b`, ще 10 нових | рівномірно; існуючі не переносяться | 50/50 … 200/200; 0,073…0,081 МіБ на з'єднання; 10 з'єднань `gateway-a` лишилися, 10 з `gateway-b` закрито кодом 1012 і повернулися; нові 5/5 |
| `retention`, Д5.8 | `NOTIFICATION_RETENTION_S` 10, 20, 40; курсор 5 | 200 до очищення, потім 410 | 410 через 15,2 / 30,4 / 45,5 с; курсор з майбутнього — 400; клієнт 1 скидання, позиції 11…13 |

Досліди Web ЛР6 запускаються на піднятому `core` (`uv run --project backend python experiments/run_all.py web-lab6/<назва>`). Для «попередньої версії» вони самі збирають образ `fitclub:v0.4` з коміту `77f8fe4` (`git archive`), тож потрібен git-репозиторій із цією історією (`PREVIOUS_REV`). Користувачі й дані — тимчасові (`x-`); у кінці `app-a`/`app-b` повертаються на образ `dev`,
схема — на `015`, прапорець — на `on`. Результати — `results/web-lab6/<назва>/`.

| Дослід | Дані | Очікування | Результат |
|---|---|---|---|
| `rollout`, О6.1, О6.4, Д6.3 | 015 знято (стан expand), `app-a`/`app-b` — v0.4, прапорець `off`; 8 користувачів × ~8 одиниць/с через nginx; rolling update `app-a` → `app-b` | ≤ 0,5 % технічних помилок; 015 відмовляє, поки є `NULL`; після backfill і `015` прапорець вмикається без перезапуску | 3386 запитів за 26,3 с (rolling update 12,2 с), **0 технічних помилок (0,000 %)**, 973 очікуваних відмов (409), p50 5,5 мс, p99 17,4 мс; відповіді з `X-App-Version`: 1942 без заголовка (v0.4) і 1444 від нової; 480 рядків без `seats` після v0.4, `015` відмовила з `NULL`, backfill 480 рядків за 0,6 с, потім `015`; запит із партнером за `off` — 409, після `on` — 201 через 2,3 с після зміни файлу |
| `rollback`, О6.1 | нова версія з `015`; попередня версія в `app-b`; пара + одиночний запис у класі на 10 місць | межа відкату визначає дані, не схема | попередня версія після `015`: 201, `seats = 1` (за `DEFAULT`); після кроку назад і скасування пари попередньою версією лічильник 2, рядки дають 1 (розбіжність); за процедурою (прапорець `off`, нова версія скасовує пари, крок назад) лічильник = рядки = 0 |
| `drain`, О6.3 | `app-a` із запитом, що чекає на замок рядка (1,3 с), `SIGTERM` на 0,7 с; `worker` посеред потоку з 60 подій; `gateway-a` з 10 з'єднаннями й 20 клієнтами з 30 сповіщеннями | початий запит завершується 201 і закомічений; нове — не втрачається; 1012 | `/ready` 503 через 0,14 с; початий запит — 201 за 1,3 с, рядок закомічено; запит під час зливу — 201 (`Connection: close`); процес вийшов за 2,5 с, код 0, сокет після виходу відхиляє з'єднання; `worker` вийшов за 0,8 с, код 0, 60 подій — 60 записів `processed_messages`; шлюз: 10 з 10 з'єднань отримали 1012 з інтервалом 0,22–2,47 с, 20 з 20 клієнтів застосували позиції 1…30 по разу |
| `canary`, Д6.2, Д6.3 | `app-a`/`app-b` — v0.4, `app-canary` — нова версія; `CANARY_WEIGHT` 20, 0, 100; 200 клієнтів (JWT) × 5 запитів; потім flagd зупинено, перезапущено, прапорець змінено | частка клієнтів ≈ 20 %, клієнт на одній версії, відкат вагою 0; прапорець без перезапуску | вага 20: 22,0 % клієнтів на канарці (220 з 1000 запитів), жоден клієнт не бачив обидві версії, 0 помилок 5xx; вага 0: 0 на канарці; вага 100: усі на канарці. Прапорець: службу зупинено — той самий екземпляр відповідає за останнім значенням (201), новий екземпляр — за типовим `off` (409); служба повернулася — 201 через 0,27 с; зміна файлу `off` діє через 2,0 с |

Графіки Web ЛР5: `uv run --no-project --python 3.14 --with matplotlib python experiments/web_lab5/plots.py`.

Усі досліди готових робіт поспіль (близько 40 хвилин): `make experiments`. Графіки DPC ЛР1:

```bash
uv run --no-project --python 3.14 --with matplotlib python experiments/dpc_lab1/plots.py
```

## 8. Межі гарантій і керовані відмови

Механізм керованих відмов спільний для всіх процесів і описаний у [docs/faults.md](docs/faults.md).
Місця відмов у предметному коді додаються разом із відповідними етапами.

**`after_commit_before_response`** (О2.3) — головну операцію зафіксовано, відповідь клієнту ще не надіслано. Увімкнути:

```bash
docker compose --profile core exec app-a touch /faults/after_commit_before_response
```

Наступний успішний `POST /v1/enrollments` завершить процес, який його обробив: у журналі з'явиться
`"event": "fault.hit", "place": "after_commit_before_response"`, Docker перезапустить екземпляр. Прапорець одноразовий.
Вимкнути відмову, яка ще не спрацювала:

```bash
docker compose --profile core exec app-a rm -f /faults/after_commit_before_response
```

Межі гарантій після ЛР1:

- Списання заняття з абонемента з'явилося на етапі 7 (Web ЛР4).

Межі гарантій після Web ЛР2:

- Ключ ідемпотентності діє 24 години й лише для `POST /v1/enrollments`. Скасування безпечне для повтору саме по собі;
  повтор прийняття після втраченої відповіді отримає 412, і клієнт має перечитати запис.
- Зберігаються успішні відповіді та предметні відмови 404 і 409: повтор із тим самим ключем поверне `class-full`
  навіть тоді, коли місце вже звільнилося. Для нової спроби потрібен новий ключ.
- Після 503 або обірваного з'єднання клієнт не знає, чи виконано операцію. Дізнатися це можна лише повтором із тим
  самим ключем; клієнт, який згенерував новий, може дістати 409 `already-enrolled`.
- Ліміт частоти захищає потужність, а не інваріант: якщо Redis недоступний, запити пропускаються без ліміту.
- Місце пропонується в транзакції скасування. Прострочену пропозицію закриває фонове завдання раз на 15 с, тож
  наступний у черзі отримує місце із затримкою до 15 с; прийняти прострочену пропозицію не можна й до цього.
- Досліди проведено на одному PostgreSQL; відмова самої бази посеред коміту окремо не відтворювалася.

Межі гарантій після Web ЛР3:

- Стенд працює по HTTP, тому cookie без прапорця `Secure` (`COOKIE_SECURE=off`). Поза локальною машиною потрібні TLS,
  `COOKIE_SECURE=on` і власні `JWT_SECRET` та `OIDC_CLIENT_SECRET`: типові значення відкриті.
- Ліміт спроб рахується за логіном, тож сторонній може навмисно заблокувати чужий логін на 5 хвилин. Лічильник за
  адресою довіряє `X-Forwarded-For` від nginx; на прямих портах 8001 і 8002 цей заголовок можна підробити.
- Без Redis вхід за паролем відповідає 503. Уже відкриті сесії продовжують працювати.
- Зміна пароля й «вийти на всіх пристроях» не реалізовані. JWT відкликається по одному.
- Вихід після входу через Keycloak завершує сесію FitClub, але не сесію в самому Keycloak.
- Скасування тренування пише подію `class.cancelled` і рядки в `notifications` (етап 7); у браузер їх доставить `router` на етапі 8.

Межі гарантій після DPC ЛР1:

- Черга живе в пам'яті процесу `compute`. За SIGTERM прийняті запити дообробляються; після аварійного завершення
  вони не відновлюються: новий процес переводить їх у `failed` із причиною `service-restarted`.
- Через те саме `compute` працює в одному екземплярі: два процеси мали б дві черги, а стартовий прохід одного
  позначив би запити іншого як `failed`.
- Позначки часу О1.5 теж у пам'яті: для запитів, прийнятих попереднім процесом, `timings` дорівнює `null`.
- Захист ресурсу — блокування рядка залу в PostgreSQL. Дослід `race` показує його на одному процесі з 16 виконавцями
  та не охоплює відмов бази.
- Ключа ідемпотентності в ЛР1 ще не було: повторний `entry_id` отримує 409 (ключ `Idempotency-Key` з'явився в ЛР3).
- Маршрути клієнта `/api/ops/*` з ЛР3 доступні лише ролі `staff`. Сам DPC API на :8000 захищений лише спільним токеном.

Межі гарантій після DPC ЛР2:

- Розрахунки й їхній стан — у пам'яті процесу `compute`; після перезапуску асинхронні розрахунки зникають, а ті, що ішли,
  зупиняються разом із процесом. Завершені пам'ятаються до `COMPUTE_JOB_HISTORY`.
- Одночасно йдуть не більше `COMPUTE_MAX_JOBS` розрахунків (429 `compute-busy`). Запит із `workers: 4` займає чотири
  ядра цілком: поки вони зайняті, черга турнікета (ЛР1) отримує менше процесорного часу.
- Прискорення залежить від заліза. Чотири процеси на 10-ядерному комп'ютері дають Ep ≈ 0,77, і така сама втрата
  видна в чотирьох окремих запитах; пояснення — звіт, розділ 5. На іншому комп'ютері числа інші.
- Запуск процесів у режимі `forkserver` коштує ≈ 0,17 с для першого розрахунку після старту `compute`, далі ≈ 4 мс.
- Скасування перевіряється раз на `portion` вузлів (4096 типово), тому найменша затримка — час 4096 вузлів ≈ 0,4 мс.
  Зупинити вже виконувану дію одного вузла неможливо.
- Результат розрахунку — число в межах допуску, а не побітовий збіг: порядок складання залежить від p. Для одного
  `workers` і `order` результат відтворюється точно.
- Прогноз неявок читає таблицю `gym_class` Web-частини лише для читання. Демо-розклад має 4 тренування (16–19.01.2027,
  вони створені за 30 днів від першого запуску), тож дослід бере горизонт 60 днів; коли в горизонті тренувань немає,
  відповідь — 404 `no-classes`.

**`after_effect_before_ack`** (О3.4) — приймач записав ефект, задачу Ray ще не підтверджено. Працює при `EXECUTION=ray`.
Увімкнути (каталог `/faults` спільний для `compute` і Ray-вузлів), надіслати прохід і подивитися журнали вузлів:

```bash
docker compose --profile core --profile ray exec compute touch /faults/after_effect_before_ack
```

```bash
docker compose --profile core --profile ray logs ray-head ray-worker compute
```

У журналі вузла, де працював виконавець, з'явиться `"event": "fault.hit", "place": "after_effect_before_ack"`; Ray запустить
задачу знову з тим самим `entry_id`, і прохід завершиться `done` з одним списанням. Вимкнути відмову, що не спрацювала:

```bash
docker compose --profile core --profile ray exec compute rm -f /faults/after_effect_before_ack
```

Межі гарантій після DPC ЛР3:

- Ефект рівно один відносно бази: це дає ключ `entry_id` у `entry_effect` і транзакція приймача. Повтор задачі й
  повторна доставка безпечні лише тому, що виконавець не змінює ресурс і передає той самий ключ у кожній спробі.
- Відмова виконавця після ефекту перевірена; відмова приймача, бази чи головного вузла Ray посеред роботи окремо не
  відтворювалась. Якщо Ray вичерпав повтори (`RAY_MAX_RETRIES`), прохід отримує `failed` із причиною `processing-error`
  (а ефект, можливо, уже записано: стан `entry_request` після цього треба звіряти з `entry_effect`).
- Черга й `IN_FLIGHT_LIMIT` живуть у пам'яті `compute`: після його аварії прийняті проходи стають `failed` (`service-restarted`),
  як у ЛР1. Ray не зберігає черги.
- `Idempotency-Key` зберігається без строку давності й діє лише на `POST /v1/entries`; ключ закріплено за першим тілом.
  Без ключа повторний `entry_id` отримує 409 `duplicate-entry`, як раніше.
- Приймач `PUT /v1/effects/{entry_id}` захищений тим самим спільним токеном, що весь DPC API; будь-хто з токеном може
  доставити ефект існуючого запиту, але не змінити його: рішення одне й збережене.
- Частини інтеграла в Ray не ділять пам'ять: режим `lock` і динамічний поділ для `backend: ray` не підтримуються (422).
  Усі вузли стенда — контейнери однієї машини, тому прискорення від кількох вузлів тут не вимірюється.
- Підключення `compute` до Ray може тривати до хвилини після перезапуску (стара сесія клієнта на головному вузлі
  спливає); проходи за цей час чекають у черзі.

**`publisher_before_send`** (О4.4) — публікатор узяв події з таблиці `outbox`, але ще не надіслав їх у брокер. Увімкнути й викликати подію
(будь-яка зміна, що пише в `outbox`, наприклад `POST /v1/enrollments`):

```bash
docker compose --profile core exec app-a touch /faults/publisher_before_send
```

```bash
docker compose --profile core logs publisher
```

У журналі `publisher` з'явиться `"event": "fault.hit", "place": "publisher_before_send"`, Docker його перезапустить, і ті самі рядки
будуть опубліковані з тими самими `id`. Вимкнути відмову, що не спрацювала:

```bash
docker compose --profile core exec app-a rm -f /faults/publisher_before_send
```

**`after_external_before_commit`** (О4.4) — `worker` отримав відповідь симулятора, але ще не зафіксував результат. Увімкнути й запустити списання
(`POST /v1/enrollments/{id}/visits`):

```bash
docker compose --profile core exec app-a touch /faults/after_external_before_commit
```

```bash
docker compose --profile core logs worker external-sim
```

`worker` загине (`fault.hit`), після перезапуску Kafka віддасть те саме повідомлення, `worker` повторить виклик із тим самим ключем,
симулятор поверне збережену відповідь (`"event": "repeat"` у його журналі), і операція завершиться з одним ефектом, одним списанням і одним
сповіщенням. Перезапуск і перехоплення групи споживачів займають близько десяти секунд. Вимкнути відмову, що не спрацювала:

```bash
docker compose --profile core exec app-a rm -f /faults/after_external_before_commit
```

Межі гарантій після Web ЛР4:

- Доставка з `outbox` у Kafka — щонайменше один раз: якщо `publisher` помирає після відправки й до позначки, подія піде вдруге з тим самим
  `id`. Захист — позначка «обробник, подія» в `processed_messages`, яка пишеться тією самою транзакцією, що й наслідок.
- Порядок гарантовано лише для подій однієї сутності (ключ повідомлення — id сутності, одна партиція); між сутностями порядку немає. Виняток — тема `seat-events`
  (з етапу 10): її ключ — `class_id`, тож порядок гарантовано в межах заняття.
  Кілька `publisher` вибирають рядки пакетами, тому порядок публікації між пакетами теж не гарантується.
- Подія з карантину повертається в `outbox` вручну (`fitclub.jobs.replay`). Поки подія в карантині, операція має стан `failed` із причиною
  `external-unavailable`, а користувач отримав сповіщення `visit.failed`; після повторення вона стане `succeeded` або `failed` за
  відповіддю симулятора й користувач отримає друге сповіщення.
- Тимчасова недоступність симулятора переживається, лише якщо вона коротша за `WORKER_ATTEMPTS × WORKER_PAUSE_S` (≈ 4 с за типових значень);
  довша — карантин, а повторення з нього — вручну.
- Якщо абонемент вичерпано локально (рахунок 0), `worker` відмовляє без звернення до симулятора; але якщо кошти закінчилися між
  зверненням і записом, симулятор уже списав заняття у себе, а в базі операція `failed` з причиною `no-class-credits-left`
  (розбіжність, яку лишає межа між двома системами; вирівнювання не реалізовано).
- `worker` один: кілька обробників однієї групи й паралельна обробка однієї події не перевірялися. Після смерті `worker` кінцевий стан настає
  приблизно через 10 с (дослід `worker-fault`).
- `notifications` у Web ЛР4 лише накопичувалися; з Web ЛР5 їх доставляють шлюзи, межі — нижче.
- Якщо Kafka недоступна, `api` усе одно приймає запити (події чекають в `outbox`), але операції лишаються `pending`.

**Зупинка шлюзу** (О5.3, Д5.7). Клієнти на ньому втрачають з'єднання, нові запити nginx спрямовує на живий шлюз; повернувшись, клієнт
дочитує пропущене з історії. Плавна зупинка закриває з'єднання кодом 1012 і знімає маршрути, `kill` — ні (маршрут гасне за `ROUTE_LEASE_S`):

```bash
docker compose --profile core --profile rt stop gateway-b
```

```bash
docker compose --profile core --profile rt up -d gateway-b
```

Після запуску nginx дізнається адресу шлюзу протягом кількох секунд; перші підключення в цей час можуть повернути 502, клієнт повторює їх із паузою.

Межі гарантій після Web ЛР5:

- Живий кадр — лише підказка: гарантію дає історія. Доставка шлюзу «щонайменше раз», повтор клієнт відкидає за `pos`, прогалину — дочитує; запис у сокет не доводить,
  що клієнт отримав кадр.
- Затримка від коміту до клієнта — одиниці–сотні мілісекунд, у цьому стенді p50 ≈ 130 мс (вона складається з опитування `outbox` кожні 0,2 с і Kafka); меж
  у секундах ніхто не обіцяє.
- Вихід з системи закриває з'єднання за соті частки секунди, якщо `publisher` і Kafka працюють; якщо ні — не пізніше ніж через `WS_HEARTBEAT_S` (15 с)
  (дослід `logout`). Перевірка сесії робиться на кожному heartbeat, не на кожному кадрі.
- Лічильник позицій серіалізує записи одного користувача (82 запису/с на користувача в досліді з 0–20 мс «іншої роботи» в транзакції); записи різних
  користувачів не заважають одне одному.
- Реєстр маршрутів: після загибелі шлюзу користувач вважається присутнім до `ROUTE_LEASE_S`, а в режимі `lease` події ще стільки ж надсилаються
  шлюзу, який їх не доставить (клієнт дочитає з історії). `ROUTE_REMOVAL=immediate` прибирає зайву доставку, але залежить від того, що шлюз
  встиг записати «0 з'єднань».
- З'єднання не переносяться між шлюзами: після перезапуску шлюзу навантаження вирівнюється лише новими підключеннями (`least_conn`).
- Історія зберігається `NOTIFICATION_RETENTION_S`; очищення йде з кроком 15 с, тому 410 з'являється через 10–16 с після того, як рядок застарів.
- `routed` не перевірявся під кількома екземплярами `router`; один `router` — єдина точка відмови цього режиму (за замовчуванням режим вимкнено).
- Тривалі розриви Kafka: `outbox` накопичує події, клієнти без живих кадрів доганяють історію за запитом; вона не залежить від Kafka.

**Загибель виконавця Spark** (О4.5). Звіт перераховується: Spark повторює втрачені завдання й, якщо потрібно, цілі стадії. Вбити виконавця вручну:

```bash
docker compose --profile spark exec spark-worker-1 sh -c 'for p in /proc/[0-9]*; do grep -q CoarseGrainedExecutorBackend $p/cmdline 2>/dev/null && kill -9 ${p#/proc/}; done'
```

Драйвер у `spark-runner` лишається, master запускає нового виконавця; звіт публікується, коли задача завершилась успішно. Дослід
`dpc-lab4/executor-kill` робить це в заданий момент.

**Загибель потокової задачі** (О5.4). `docker compose --profile stream kill stream` (або `kill -9` драйвера) зупиняє задачу посеред пакета. Після
`up -d stream` вона читає ту саму контрольну точку (`/data/checkpoints/stream`): незавершений пакет виконується ще раз, а `INSERT … ON CONFLICT`
не дає йому подвоїти вікна. Для досліду є прапорець `--crash-after-write N` (завершити процес одразу після запису пакета N, до
фіксації в контрольній точці) і `--sink naive` (запис без ключа — те, що видно без ідемпотентності); обидва вмикаються лише аргументами
задачі досліду, службовий `stream` їх не має. Контрольну точку не можна переносити між версіями запиту: після зміни вікна, затримки або
дедуплікації потрібен новий каталог.

Межі гарантій після DPC ЛР4 і ЛР5:

- Звіт відображає історію на момент останнього запуску; сам він не оновлюється, поки хтось не натисне кнопку чи не викличе `refresh`.
  Одночасно йде один звіт (409 `report-running`); `spark-runner` один — це єдина точка відмови пакетної частини.
- Атомарність публікації гарантує `os.replace` на одному томі: читач бачить старий або новий звіт, але не частину. На різних томах
  гарантії немає. Режим `publish=in-place` цю гарантію свідомо ламає (дослід `publish`) і не вмикається без явного параметра.
- Збіг звіту з DuckDB перевірено на `small` і `big`, а не на довільних даних; співпадіння для цілих чисел точне, для `avg_minutes` — у межах 10⁻⁹.
- Перекіс усувається не завжди: AQE із типовими порогами тут не розщепив гарячий розділ — потрібні знижені пороги й
  `spark.sql.requireAllClusterKeysForDistribution=true`; соління в цьому стенді було повільнішим за базовий варіант (дослід `skew`).
- Потік дає «рівно раз» у таблиці лише завдяки ключу `(club_id, window_start)`: сам Spark доставляє пакет «щонайменше раз».
- Подія, що запізнилась більше ніж на затримку водяного знака, відкидається назавжди: при 1 хв це 11,6 % подій набору `late`
  (дослід `watermark`); `/v1/panel/batch` з тією ж затримкою їх рахує, тож панелі розходяться саме на запізнілих.
- Лічильник Spark `numRowsDroppedByWatermark` ненадійний (222, 229, 272 при тих самих даних), тому в дослідах кількість відкинутих
  рахується за таблицями, а не за ним.
- Останнє вікно закривається лише подією, що просуває водяний знак (`tick`). Водяний знак один на всю тему: події повільнішої партиції, якщо швидка пішла
  вперед, відкидаються як запізнілі; досліди О5.3–О5.5 тому йдуть на темі з однією партицією (вимога завдання).
- `dwell.py` ставить тайм-аут за часом події, тож сесія без `out` закривається лише коли водяний знак пройшов `in + 180 хв`.
  Час перебування такої сесії невідомий і не записується.

**`slow_allocator`** (О6.3) — координатор узяв `seat.released` і чекає перед читанням черги й записом; пауза потрібна, щоб заморожувати процес у точці, де
застарілий запис точно станеться. Це не аварія, як у решти відмов: процес не завершується. Файл містить ім'я екземпляра й секунди (`coordinator-a 12`);
координатор з іншим ім'ям файл не чіпає, а потрібний видаляє й чекає. Далі контейнер заморожують командами Docker:

```bash
docker compose --profile coord exec -T coordinator-a sh -c "echo 'coordinator-a 12' > /faults/slow_allocator"
# скасувати місце в заняття з чергою; у журналі coordinator-a з'явиться fault.hit
docker compose --profile coord pause coordinator-a
# через ≈ 5 с GET /v1/coordinator покаже coordinator-b і нове покоління; потім:
docker compose --profile coord unpause coordinator-a
curl -s -H "Authorization: Bearer dev-token" "http://localhost:8000/v1/history?limit=10"
```

Запис `coordinator-a` буде в історії як `accepted: false`, `reason: stale-generation`.

Межі гарантій після DPC ЛР6:

- Захист від застарілого запису тримає ресурс, а не координатор: пауза довше за оренду призводить лише до відхиленого запису й повторного читання черги. Корисної роботи
  це не губить (зсув читання рухається тільки разом із прийнятим записом), але й подвійного читання не уникає.
- Один вузол etcd — єдина точка відмови **вибору власника**: якщо etcd недоступний, власник не може продовжити оренду, перестає працювати й нового немає, чергу ніхто не просуває,
  доки etcd не повернеться. Коректність це не порушує (ресурс не приймає записів без чинного покоління). Багатовузловий etcd — етап 12.
- Режим `FENCING=off` діє лише на заняття із `guarded = false`, створені для досліду; решта занять захищена завжди. Він ламає інваріант історії (два призначення одного місця),
  а до подвійної пропозиції в Web не доходить лише завдяки повторній перевірці місткості під замком заняття.
- Час перемикання після аварії обмежений TTL, а не меншим числом: оренда спливає на стороні etcd, і ключ зникає через 3,7–5,0 с після `kill -9` (дослід `transition`).
  Менший TTL пришвидшив би перемикання, але коротка пауза процесу без продовження оренди теж почала б віддавати роль.
- Розподіл не справедливіший за чергу: голова черги — перша людина без чинного призначення за `queue_pos`; призначення, що не було застосоване (пропущене Web), звільняє людину для наступного місця.
- Мітки Лемпорта впорядковують причину й наслідок, але за ними не можна сказати, що з двох незалежних подій сталося раніше.

### Кілька вузлів (Д6.4, Swarm)

- Вузли — два контейнери Docker-in-Docker на одній машині (`tools/swarm.sh up`), а не дві фізичні машини; «втрата вузла» — це `docker stop`. На хості: Web 18080 і 18081, DPC 18000 і 18001 (по одному порту на вузол).
- Rolling update `app` оркестратором: 0 технічних помилок (6494 і 3460 запитів). Зупинка `swarm-n2` під навантаженням Web: nginx ходить на `tasks.app` з повтором; результат нестабільний — 0 помилок з 5994 запитів в одному прогоні й **0,76 %** (8 з 1058) в іншому, межа 0,5 % один раз перевищена (з віртуальною адресою сервісу було 9,8 %).
- Координатор: перехід ролі 4,5–5,5 с, історія без порушень. ЛР3 у Ray через обидва входи: 270 проходів, 102 прийнято, `swarm-n2` зупинено серед обробки; 95 `done`, 7 `failed` (черга репліки з `swarm-n2` лишилась у пам'яті загиблого вузла й закрилась як `service-restarted` після його повернення); ефекти для виконаних рівно один раз.
- Втрата `swarm-n1` (єдиний менеджер, локальні томи): система стоїть 25 с, після запуску вузла здорова за 14,3 с, дані на місці. Це не відмовостійкість, а межа стека.
- **Не перевірено:** справжні окремі машини; втрата диска `swarm-n1`; Spark, потокова задача, спостережуваність і Keycloak поза Swarm-стеком; ingress-маршрутизація (використано публікацію `host`); відновлення сповіщень шлюзів у Swarm.
- Подробиці й обмеження — `deploy/swarm/README.md`, `docs/traceability.md` (етап 12), `results/multinode/summary.json`.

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
