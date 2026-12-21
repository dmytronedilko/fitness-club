# Docker Swarm (Д6.4, Web і DPC)

Один стек `stack.yaml` для всього продукту: Web (`app`, `gateway`, `publisher`, `worker`, `nginx`), DPC (`compute`, `coordinator` ×2, `etcd`,
Ray head і два workers), стан (Postgres, Kafka, Redis, flagd, симулятор). Один образ `fitclub` запускає всі ролі (`ROLE`). Поза стеком — Spark, потокова задача,
спостережуваність і Keycloak: їм не вистачає пам'яті на двох навчальних вузлах, і від них не залежить жоден пункт ЛР3 чи ЛР6.

- **Томи:** `pgdata`, `kafkadata`, `etcddata`, `simdata` — локальні, на вузлі з міткою `db=true` (рівно один вузол). Перезапуск на ньому зберігає дані; втрата вузла чи перенесення мітки локальний том не переносить.
- **Секрети:** `database_url`, `api_token`, `jwt_secret`, `postgres_password` — Docker secrets (`/run/secrets/...`); код читає їх зі змінних `*_FILE` (`platform/config.py`, `deploy/migrate/migrate.sh`). `tools/swarm.sh` створює випадкові значення в `.swarm/` (не комітиться).
- **Оновлення:** `app` — `stop-first`, по одному завданню, перевірка `/ready`, автоматичний відкат; `docker service update --image <реєстр>/fitclub:v2 fitclub_app`.
- **Порти:** `nginx` (8080) і `compute` (8000) опубліковані в режимі `host` — кожен вузол відповідає на власній адресі (на хості для вузла 2 — 18081 і 18001), їх перелічує зовнішній балансувальник. У вкладеному Docker на одній машині ingress-маршрутизація Swarm віддавала з хоста лише половину з'єднань, тому її не використано.
- **Gateway і Ray:** `gateway` не має автоматичного відкату; його підключення й відновлення клієнтів перевіряються окремо. Ray у Swarm слухає на адресі з імені хоста (`RAY_NODE_IP_FROM_HOSTNAME=1`: інакше сервер клієнтів лишається на шлюзовій адресі); виконавці віддають ефекти на `RECEIVER_URL=http://compute:8000`. `nginx` ходить на `tasks.app` і `tasks.gateway` і повторює запит на наступне завдання, бо віртуальна адреса сервісу 5–10 с веде й до втраченого вузла.

## Два вузли на одній машині

```sh
make down                       # стенд compose і Swarm разом не вміщуються в пам'ять ВМ
tools/swarm.sh up               # два вузли Docker-in-Docker (privileged), реєстр, образи, секрети, стек
tools/swarm.sh status
uv run --project backend python experiments/multinode/swarm.py   # rolling update і зупинка вузла swarm-n2
tools/swarm.sh down             # прибрати вузли, реєстр і томи
```

`docker swarm init` на самому Docker хоста не виконується: вузли — два контейнери. Для справжніх машин: `docker swarm init --advertise-addr <IP>`, на другому вузлі `docker swarm join`,
`docker node update --label-add db=true <вузол>`, зібрати й запушити образи (`fitclub`, `fitclub-membership-sim`, `fitclub-migrate` із `deploy/swarm/Dockerfile.migrate`), створити чотири секрети й `docker stack deploy -c deploy/swarm/stack.yaml fitclub`
(файл `experiments.yaml` лише для дослідів: відкриває Postgres на 15432).

## Керовані відмови

У стеку `FAULTS=off`: локальні томи різних вузлів не утворюють спільного каталогу. [faults.yaml](faults.yaml) вмикає механізм за наявності спільної файлової системи на всіх вузлах (`FAULTS_DIR`); у перевірці він не використовувався.
