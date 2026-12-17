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

## Етап 1. Запис на тренування (Web ЛР1)

Виконавці всіх пунктів: Неділько Д.С., Касатонов З.К. Запуски — 2026-12-17, профіль `core`.
«`make test`» — тести без Docker, «стенд» — `make verify-stack` (nginx, `app-a`, `app-b`, PostgreSQL 17.11).

| Пункт | Де | Як перевірити | Результат |
|---|---|---|---|
| О1.1 ядро: модель, стани, інваріанти | `docs/model.md`, `backend/fitclub/domain/enrollment.py` | `make test` (`test_domain_enrollment.py`) | **перевірено**: дозволені рівно 6 переходів із 25 пар станів; рішення про місце або чергу покрите таблицею випадків |
| О1.2 ядро: схема й міграції | `migrations/004_web_enrollment.sql` | стенд (`test_stack_enrollments.py`, `test_constraints`) | **перевірено** на PostgreSQL: CHECK, FK, NOT NULL і два часткові UNIQUE відхиляють неправильні рядки |
| О1.3 ядро: контракт | `contracts/web.openapi.yaml` | `make contracts`; `make test` (`test_contract.py`) | **перевірено**: Redocly без зауважень; маршрути, методи й поля тіл збігаються з кодом; приклади `normal`, `scarce`, `missing` проходять валідацію |
| О1.4 ядро: головна операція | `backend/fitclub/web/enrollments.py` | стенд; `results/web-lab1/session.txt` | **перевірено**: 201 + `Location` після фіксації; 400, 404, 409, 422; помилка після `UPDATE` місць і помилка самого `COMMIT` дають 500 без змін у базі |
| О1.5 список із курсором | `backend/fitclub/web/cursor.py`, `enrollments.py` | `make test` (`test_cursor.py`); стенд | **перевірено**: 7 рядків з однаковим `created_at` прочитано по 3 через обидва екземпляри без пропусків і дублів; чужих немає; пошкоджений курсор — 400; `limit` 0 і 51 — 422 |
| О1.7 ядро: клієнт | `frontend/src/` | `make frontend`; вручну в браузері | **перевірено**: 7 тестів клієнта; у браузері через nginx — запис, 409 з Problem Details, стати в чергу (місце 1), «Мої записи» з 13 рядків прочитано двома сторінками |
| Д1.1 правила за часом — чисті функції | `backend/fitclub/domain/time_rules.py` | `make test` (`test_domain_time.py`) | **перевірено**: поточний час передається параметром; момент без зони відхиляється |
| Д1.2 клієнт іншою мовою | `frontend/` (TypeScript; сервер — Python) | `make frontend` | **перевірено** |
| Д1.3 правило RFC як тест | `backend/tests/test_rfc9110.py`, `platform/problems.py` | `make test` | **перевірено**: RFC 9110 §15.5.6, `Allow` у 405. Тест знайшов помилку (на `PUT /v1/enrollments` було `Allow: POST`), її виправлено |
| Д1.4 `traceparent` → `trace_id` | `backend/fitclub/platform/middleware.py` | `make test` (`test_traceparent.py`) | **перевірено**: 3 правильні й 10 неправильних значень; `trace_id` видно в журналі `app-a` на стенді |
| Д1.5 гроші, величини, час | `domain/time_rules.py`, `frontend/src/lib/format.ts` | `make test`; `make frontend`; стенд | **перевірено**: копійки цілими; межа доби абонемента влітку й узимку; доби 23 і 25 годин; 15 хвилин через переведення годинника; показ у зоні клубу. Строк пропозиції перевірено на рівні функції: прийняття пропозиції з'явиться на етапі 3 |

## Етап 2. Турнікет і заповненість (DPC ЛР1)

Виконавці всіх пунктів: Неділько Д.С., Касатонов З.К. Запуски — 2026-12-17, профіль `core`.
«стенд» — `make verify-stack` (процес `compute` і PostgreSQL 17.11), «дослід» — скрипт із `experiments/dpc_lab1/`,
числа й умови запуску — у `results/dpc-lab1/`.

| Пункт | Де | Як перевірити | Результат |
|---|---|---|---|
| О1.1 ядро: приймання, стани, читання | `backend/fitclub/compute/entries.py`, `domain/turnstile.py`, `migrations/005_dpc_turnstile.sql` | `make test` (`test_domain_turnstile.py`, `test_dpc_contract.py`); стенд (`test_stack_entries.py`) | **перевірено**: 202 + `Location` до завершення оброблення; `done` і всі чотири причини `rejected`; 409 на повторний `entry_id`, 422 на невідомий зал, 401 без токена |
| О1.2 ядро: 429 з `Retry-After` | `compute/bounded_queue.py`, `compute/entries.py` | стенд (`test_a_full_queue_answers_429_at_once_and_stores_nothing`) | **перевірено**: 300 запитів при черзі на 50 дають і 202, і 429; у базі рівно стільки рядків, скільки було відповідей 202 |
| О1.2 ядро: p95 `/health` ≤ 100 мс при повній черзі | `experiments/dpc_lab1/overload.py` | дослід `overload` | **перевірено**: черга 50, 4 виконавці, 64 клієнти, 60 с; черга 42–50 запитів, 995 × 202 і 7232 × 429; p95 `/health` 5,4 мс (568 проб, максимум 7,8 мс) |
| О1.3 ядро: пул із `WORKERS` виконавців | `compute/engine.py` | стенд (`test_exactly_the_configured_number_of_workers_is_alive`, `test_never_more_requests_in_processing_than_workers`) | **перевірено**: живих виконавців 4 із 4, одночасно в обробленні не більше 4; перевірка абонемента йде без з'єднання з базою та без блокувань |
| О1.4 ядро: критична секція | `compute/store.py` | дослід `race`; стенд (`test_concurrent_entries_do_not_exceed_the_capacity`) | **перевірено**: зал на 10 місць, 200 входів, 16 виконавців, по 5 прогонів. Без секції в залі 15, 16, 16, 16, 15 людей; із секцією — 10, 10, 10, 10, 10 |
| О1.5 позначки часу, `/metrics` | `compute/timings.py`, `compute/entries.py` | `make test` (`test_timings.py`); стенд | **перевірено**: до першого `GET` позначки видачі немає, повторний `GET` її не змінює; `/metrics` віддає довжину черги, запити в обробленні, відмови та p50/p95/p99 чотирьох названих інтервалів |
| Д1.1 дві моделі виконання | `compute/engine.py` (`WORKER_MODEL=threads\|async`) | дослід `models` | **перевірено**: медіани трьох прогонів — 15,6 і 15,8 запитів/с за 4 виконавців, 124,7 і 122,9 за 32 (потоки й asyncio); потоків ОС 41 проти 5 |
| Д1.2 закон Літтла | `experiments/dpc_lab1/little.py` | дослід `little` | **перевірено**: за 4, 8, 12 запитів/с L відрізняється від λW на −2,3%, −0,4%, −0,8%; у 2797 із 2797 запитів позначки часу О1.5 повні й упорядковані |
| Д1.3 власна черга | `compute/bounded_queue.py` | `make test` (`test_bounded_queue.py`) | **перевірено**: порожня черга присипляє виконавця на `Condition.wait` без витрати процесора; 4 виробники й 4 споживачі, 2000 елементів без втрат і дублів, глибина не перевищила місткості |
| Д1.4 завершення за SIGTERM | `compute/server.py` | `make test` (`test_draining.py`); дослід `shutdown` | **перевірено**: SIGTERM за повної черги (50 у черзі, 4 в обробленні): усі 54 прийняті запити `done`, 17 нових отримали 503 з `Retry-After: 5`, код виходу 0 |
| кіоск і заповненість у клієнті | `frontend/src/app/kiosk/`, `admin/`, `api/ops/` | `make frontend`; вручну в браузері | **перевірено**: вхід, заповненість 1 з 80 в `/admin`, вихід, відмова «у залі нікого немає»; токен DPC додає сервер Next |

## Етап 3. Надійність запису (Web ЛР2)

Виконавці всіх пунктів: Неділько Д.С., Касатонов З.К. Запуски — 2026-12-17, профіль `core`.
«стенд» — `make verify-stack` (два екземпляри API, PostgreSQL 17.11, Redis 8.10.2), «дослід» — скрипт із
`experiments/web_lab2/`, числа й умови запуску — у `results/web-lab2/`.

| Пункт | Де | Як перевірити | Результат |
|---|---|---|---|
| О2.1 ядро: інваріант за одночасних запитів | `web/seats.py` (`_take_locked`), `migrations/006_web_reliability.sql` | стенд (`test_concurrent_enrollments_through_both_instances…`); дослід `invariant` | **перевірено**: 20 запитів на 1 місце → 1 запис, 200 на 10 місць → 10 записів, по 5 прогонів через `app-a` і `app-b` |
| О2.2 ядро: механізм ідемпотентності | `platform/idempotency.py` | `make test` (`test_idempotency_rules.py`); стенд (`test_stack_reliability.py`) | **перевірено**: 400 без ключа; та сама відповідь через інший екземпляр; 422 з іншим тілом; 409, поки ключ обробляється; невдала транзакція ключа не лишає; 1234 прострочені ключі прибрано порціями по 500 |
| О2.3 повтор після втраченої відповіді | `web/enrollments.py` (`fault`) | дослід `lost-response` | **перевірено**: 5 із 5 — `app-a` упав після коміту, повтор через `app-b` повернув збережену 201 з тим самим `id`, у базі один рядок |
| О2.4 повторні спроби в клієнті | `frontend/src/lib/retry.ts`, `frontend/src/app/classes/[id]/page.tsx` | `make frontend` (`retry.test.ts`); вручну | **перевірено**: 10 тестів політики; у браузері — запис при падінні екземпляра після коміту (один рядок у базі) та «Результат невідомий» при зупиненому nginx |
| Д2.1 спільний ліміт | `platform/ratelimit.py` | стенд; дослід `rate-limit` | **перевірено**: із 200 запитів через два екземпляри пройшло 120, 80 отримали 429 з `Retry-After` |
| Д2.2 порівняння двох способів | `web/seats.py`, `INVARIANT_MODE` | дослід `compare` | **перевірено**: по 5 прогонів; обидва тримають 50 місць, без захисту записано 67–69. Медіани, запитів/с, `FOR UPDATE` / умовний `UPDATE`: 807 / 335 за напливу на 50 місць, 551 / 699, коли місць вистачає всім, 494 / 410 на 6000 запитів |
| Д2.3 другий інваріант | `web/seats.py` (`offer_free_seats`, `expire_offers`) | стенд; дослід `offers` | **перевірено**: 10 одночасних звільнень, черга 30 → рівно 10 пропозицій першим десятьом, 5 із 5 прогонів; прострочена пропозиція переходить наступному |
| Д2.4 умовна зміна | `web/conditional.py`, `PATCH /v1/enrollments/{id}`, `POST …/accept` | `make test`; стенд | **перевірено**: 428 без `If-Match`, 412 зі старою версією; з двох одночасних прийнять з одним `ETag` одне 200, друге 412 |
| Д2.5 повторне скасування | `web/seats.py` (`cancel`) | стенд; дослід `offers` | **перевірено**: повтор повертає той самий стан і `ETag`, лічильники не змінюються, другої пропозиції немає |
| Д2.6 межі ресурсів | `web/budget.py`, `platform/db.py` | стенд; дослід `resources` | **перевірено**: `database-timeout` за 2,1 с, `pool-exhausted` за 2,1 с, `request-timeout` за 5,0 с, усі 503 з `Retry-After: 1`; розрахунок пулів — README, розділ 6 |
| Д2.7 план запиту | індекс `enrollment_of_user` | дослід `explain` | **перевірено**: 100 000 рядків, медіана 15 повторів 3,02 → 0,15 мс, `Seq Scan` + `Sort` → `Index Scan`, буферів 1660 → 29; плани — `results/web-lab2/explain/` |

## Пункти ЛР

| Курс | ЛР | Пункти | Етап | Статус |
|---|---|---|---|---|
| Web | 1 | О1.1–О1.7, Д1.1–Д1.5 | 0–1 | перевірено, див. етапи 0 і 1 |
| Web | 2 | О2.1–О2.4, Д2.1–Д2.7 | 3 | перевірено, див. етап 3 |
| Web | 3 | О3.1–О3.4, Д3.1–Д3.3 | 4 | не розпочато |
| Web | 4 | О4.1–О4.5, Д4.1–Д4.4 | 7 | не розпочато |
| Web | 5 | О5.1–О5.4, Д5.1–Д5.8 | 8 | не розпочато |
| Web | 6 | О6.1–О6.4, Д6.1–Д6.4 | 11–12 | не розпочато |
| DPC | 1 | О1.1–О1.5, Д1.1–Д1.4 | 2 | перевірено, див. етап 2 |
| DPC | 2 | О2.1–О2.4, Д2.1–Д2.6 | 5 | не розпочато |
| DPC | 3 | О3.1–О3.4, Д3.1–Д3.4 | 6 | не розпочато |
| DPC | 4 | О4.1–О4.5, Д4.1–Д4.4 | 9 | не розпочато |
| DPC | 5 | О5.1–О5.5, Д5.1–Д5.2 | 9 | не розпочато |
| DPC | 6 | О6.1–О6.3, Д6.1–Д6.4 | 10, 12 | не розпочато |
