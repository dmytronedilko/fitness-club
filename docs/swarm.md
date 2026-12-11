# Навчальний стенд на кількох машинах

Сценарій потребує менеджера Swarm і двох робочих машин із доступом до спільного приватного реєстру та каталогу. На всіх вузлах слід мати однаковий абсолютний шлях до checkout і спільні каталоги analytics/checkpoints. Спільний том потрібен для Parquet і контрольних точок Spark. Метрики та дані PostgreSQL, Kafka і etcd залишаються на вузлі зі складським ярликом.

1. Додайте менеджер і вузли до навчального Swarm. Позначте два робочі вузли ярликами fitness.zone=a і fitness.zone=b. Вузол для інфраструктури позначте fitness.storage=true.
2. Зберіть fitness-club-node:local та fitness-club-spark:local через Compose. Позначте та опублікуйте ці образи у вашому приватному реєстрі під іменами <registry>/fitness-club-node:<version> і <registry>/fitness-club-spark:<version>. Зафіксуйте потрібні змінні стенда в окремому локальному .env.
3. Виконайте `docker compose config --format json > /tmp/fitness-resolved.json`, потім згенеруйте конфігурації:
   ```sh
   python3 scripts/swarm-manifest.py /tmp/fitness-resolved.json --tier infrastructure \
     --image-prefix registry.example/team --version lab --shared /srv/fitness-shared > /tmp/fitness-infra.json
   python3 scripts/swarm-manifest.py /tmp/fitness-resolved.json \
     --image-prefix registry.example/team --version lab --shared /srv/fitness-shared > /tmp/fitness-complete.json
   docker stack deploy --with-registry-auth -c /tmp/fitness-infra.json fitness
   ```
4. Після готовності PostgreSQL виконайте штатний `infra/migrate.sh` у контейнері postgres:17-alpine з `--network fitness_default`, підмонтуйте migrations і скрипт та задайте PGHOST=postgres, PGUSER, PGPASSWORD і PGDATABASE стенда. Після готовності Kafka в тій самій мережі виконайте `node services.mjs topics` в опублікованому образі NestJS із KAFKA_BROKER=kafka:9092.
5. Застосуйте `docker stack deploy --with-registry-auth -c /tmp/fitness-complete.json fitness`. Перевіряйте розміщення через `docker stack ps fitness`. Для нової версії образу перезгенеруйте повну конфігурацію з новим тегом і повторіть deploy. Оркестратор оновлює завдання з паралелізмом 1.

Для DPC ЛР 3 та 6 надішліть події, тимчасово переведіть робочий вузол із поточним Ray-виконавцем або лідером у drain, дочекайтеся другого вузла й звірте ефекти та історію. Після досліду поверніть active. До початку досліду звірте фізичні вузли в docker stack ps та ідентифікатори з GET /v1/coordinator. Docker Compose на одному комп’ютері перевіряє процесні відмови. Фізичну відмову вузла потрібно виміряти на цьому багатовузловому стенді.
