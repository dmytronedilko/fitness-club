# FitClub — фітнес-клуб (C06)

Спільний курсовий проєкт курсів «Обмін даними у Web-застосунках» і «Розподілені та паралельні обчислення».

## 1. Курс і тема

Тема C06 «Фітнес-клуб». ХНУРЕ, група ІТІНФ-23-2: Неділько Д.С., Касатонов З.К. Викладач — Ковтуненко А.Р.

## 2. Проєкт

Відвідувач записується на групове тренування або стає в чергу; звільнене місце пропонується першому в
черзі на 15 хвилин. Вхід через турнікет списує відвідування клубу й оновлює заповненість залу.
Адміністратор бачить прогнози, звіти та потокову панель.

Поточний стан: **етап 6 (надійне списання на вході)**, DPC ЛР3. Працюють вхід відвідувача й тренера, розклад, запис або черга
очікування, скасування з пропозицією місця першому в черзі, прийняття пропозиції, скасування тренування тренером,
вхід і вихід через турнікет, заповненість залів, паралельний розрахунок прогнозу відвідувань, гістограма
тривалості перебування й прогноз неявок. Що саме перевірено — у [docs/traceability.md](docs/traceability.md).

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
| `core` | nginx, `app-a`, `app-b`, `compute`, `publisher`, `worker`, симулятор, Postgres, Kafka, Redis, міграції |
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

## 7. Досліди

Перевірки проєкту:

```bash
make verify
```

`verify` = `verify-static` (ruff, pytest, лінтери контрактів, eslint, tsc, збирання клієнта,
`docker compose config`) + `verify-stack` (стенд `core` і smoke-тести на ньому; потрібен працюючий Docker).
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

- Списання заняття з абонемента — етап 7.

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
- Скасування тренування поки не сповіщає записаних: подія й сповіщення з'являються на етапах 7 і 8.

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
