# Міграції

Одна послідовність `NNN_name.sql` для спільного Postgres. Файли застосовує сервіс `migrate` під час
`docker compose --profile core up`: по черзі, кожен один раз і в одній транзакції
(`NNN_name.notx.sql` — без транзакції). Застосований файл не змінюють: для нової зміни схеми
створюють новий файл.

```sh
docker compose --profile core run --rm migrate sh /migrate/migrate.sh --list
```

| Версія | Зміст | Чия частина |
|---|---|---|
| 001 | `club`, `app_user`, `gym_class`, `membership` (`class_credits`) | Web |
| 002 | `club_pass` (`entries_left`) | DPC |
| 003 | демодані: 2 клуби, 2 відвідувачі, 1 тренер, розклад, обидва лічильники абонемента | сид |
| 005 | `club_load`, `entry_request`, `visit_ledger` | DPC |
| 008 | `entry_effect` (таблиця ефектів), `entry_idempotency` | DPC |
| 009 | `operations`, `outbox`, `processed_messages`, `notifications`, `quarantine` | Web |
| 010 | `notification_feed` (позиції стрічки), `ws_ticket`, `gateway_route`; `notifications.pos` | Web |
| 011 | `panel_window`, `panel_batch_log` | DPC |
| 012 | `dwell_session` | DPC |
| 013 | `seat_generation`, `seat_assignment`, `seat_history`, `seat_progress`, `seat_clock` (DPC); `applied_assignment` (Web); види `assignable_queue`, `class_guard` | DPC, Web |
| 014 | `enrollment.seats`, `enrollment.partner_user_id` (expand: лише додає, без NOT NULL) | Web |
| 015 | `enrollment.seats NOT NULL DEFAULT 1` (contract; відмовляє, якщо лишились NULL) | Web |
| 016 | `entry_request.accepted_by` — який екземпляр `compute` тримає запит у черзі (лише додає) | DPC |

Демологіни: `visitor1` / `visitor-pass`, `visitor2` / `visitor-pass`, `trainer1` / `trainer-pass`.
Початок тренувань у сиді рахується від моменту створення бази (через 30–32 дні).

Правило: таблицю змінює лише та частина, якій вона належить.

Щоб зупинитися після певної версії, задайте в `.env` `MIGRATE_TO=NNN`. Режими без захисту
запускаються на окремих тестових даних. `docker compose --profile core down -v` видаляє томи, і
наступний запуск створює базу заново.
