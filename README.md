# cdc-go

![Go 1.25+](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go&logoColor=white)
[![Go Reference](https://pkg.go.dev/badge/github.com/chihqiang/cdc-go.svg)](https://pkg.go.dev/github.com/chihqiang/cdc-go)
[![Latest Release](https://img.shields.io/github/v/release/chihqiang/cdc-go)](https://github.com/chihqiang/cdc-go/releases/latest)
[![Tests](https://github.com/chihqiang/cdc-go/actions/workflows/test.yml/badge.svg)](https://github.com/chihqiang/cdc-go/actions/workflows/test.yml)
![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue)

A lightweight Change Data Capture (CDC) service for MySQL, written in Go. It
tails the MySQL binary log, converts every row change into one stable JSON
format, and publishes it to the middleware you choose. The binlog position is
stored in a file or Redis, so a restart resumes where it stopped instead of
replaying the log.

The repository ships two binaries:

| Binary | Purpose |
| --- | --- |
| `cdc-go` | Reads MySQL binlogs and publishes change events. |
| [`cdc-go-task`](./cmd/cdc-go-task/README.md) | Reference consumer: reads events and logs them, showing how to consume the stream. |

## How it works

```text
MySQL binlog ──> cdc-go ──> middleware ──> cdc-go-task ──> tasks
                            (Kafka, Redis,
                             RabbitMQ, ...)
```

1. `cdc-go` connects to MySQL as a replication client and reads the binlog.
2. Every row change becomes a `types.EventData` event (see
   [Event format](#event-format)).
3. The event is sent to the configured producer: stdout, Redis, Kafka,
   RabbitMQ, RocketMQ or Pulsar.
4. `cdc-go-task` is a reference consumer: it reads the same middleware and logs
   each event, showing how to consume the stream from your own application.

## Features

- **Real-time capture** — row-level changes are read from the MySQL binlog.
- **Unified event format** — every source produces the same JSON structure.
- **Multiple producers** — stdout, Redis, Kafka, RabbitMQ, RocketMQ and Pulsar.
- **Checkpoint resume** — the binlog position is persisted in a file or Redis.
- **Table filtering** — include and exclude tables with regular expressions.
- **Reliable publishing** — failed sends are retried with exponential backoff.
- **Backpressure by design** — a slow producer slows the binlog reader instead
  of dropping events.
- **Graceful shutdown** — `SIGINT`/`SIGTERM` stop the source, flush the current
  position and close resources cleanly.
- **Reference consumer** — `cdc-go-task` shows how to read events and route them
  to tasks; the bundled `LogTask` only logs them.
- **One configuration file** — each binary reads a single YAML file, with
  `${VAR}` / `${VAR:-fallback}` substitution for per-environment values.

## Supported components

| Role | Options |
| --- | --- |
| Data source | MySQL |
| Offset store | File, Redis |
| Producer (`cdc-go`) | `stdout`, Redis, Kafka, RabbitMQ, RocketMQ, Pulsar |
| Consumer (`cdc-go-task`, reference) | Redis, Kafka, RabbitMQ, RocketMQ, Pulsar |

## Requirements

- **Go 1.25+** to build from source.
- A **MySQL** server with binary logging enabled and a user allowed to read the
  binlog (see [MySQL setup](#mysql-setup)).
- Optional: the middleware you publish to, plus Redis if the offset store is
  configured as `redis`.

## Quick start

### Build from source

```bash
git clone https://github.com/chihqiang/cdc-go.git
cd cdc-go

make build          # builds ./cdc-go
make build-task     # builds ./cdc-go-task
make build-all      # builds both
```

To install the publisher through the Go toolchain instead:

```bash
go install github.com/chihqiang/cdc-go/cmd/cdc-go@latest
```

### Configure

Copy the shipped example and adjust the values for your environment:

```bash
cp config.yml config.local.yml
```

The file is the only source of configuration; starting without a readable file
fails. Use `-c` / `--config` to select a file (default: `config.yml`):

```bash
./cdc-go -c config.local.yml
# `listen` is the same action, and can be given explicitly:
./cdc-go -c config.local.yml listen
```

The configuration is one setting for the whole program, so `-c` is a global flag
and goes before the subcommand name. `--verbose`, `--quiet`, and
`--no-interaction` work on either side of it.

With the default `stdout` producer, captured changes are printed as indented
JSON. Point `producer.type` at a middleware to publish them elsewhere.

## Configuration

The publisher reads one YAML file made of four sections:

| Section | Purpose |
| --- | --- |
| `store` | Where the binlog offset is persisted: `file` or `redis`. |
| `source` | Where changes are read from: currently `mysql`. |
| `producer` | Where events are sent: `stdout`, `redis`, `kafka`, `rabbitmq`, `rocketmq` or `pulsar`. |
| `retry` | Retry count and exponential backoff intervals for failed sends. |

The complete example is [`config.yml`](./config.yml). Only the block selected
by each `type` field is used.

### Environment substitution

Values in the file can reference environment variables:

```yaml
source:
  mysql:
    addr: "${SOURCE_MYSQL_ADDR:-127.0.0.1:3306}"  # overridable, with a fallback
    user: "${SOURCE_MYSQL_USER:-root}"
    password: "${SOURCE_MYSQL_PASSWORD}"          # required from the environment
```

```bash
SOURCE_MYSQL_ADDR=mysql:3306 SOURCE_MYSQL_PASSWORD=secret ./cdc-go -c config.yml
```

| Syntax | Meaning |
| --- | --- |
| `${VAR}` | The value of `VAR`, or an empty string when it is unset. |
| `${VAR:-fallback}` | The value of `VAR`, or `fallback` when `VAR` is unset or empty. |
| `$$` | An escaped `$`. |

A missing key falls back to the default declared in the code. A required key
missing from both the file and the defaults fails at startup with the field path
in the error.

> Expansion only fills a string or a key. A list value such as
> `exclude_table_regex` must be written as a list in the file; it cannot be
> supplied through a comma-separated environment variable.

### `store`

| Key | Default | Description |
| --- | --- | --- |
| `type` | required | `file` or `redis`. |
| `file.dir` | `runtime` | Directory the offset file is written to. |
| `redis.addr` | `127.0.0.1:6379` | Redis address. |
| `redis.password` | empty | Redis password. |
| `redis.db` | `0` | Redis database number. |

The file store writes atomically (temporary file + rename), so a crash cannot
leave a half-written position. Use Redis when several processes or pods must
share a position, or when the local filesystem is ephemeral.

#### Recovering an invalid binlog position

On startup, `cdc-go` resumes from the last saved MySQL binlog file and position.
If MySQL reports an error such as
`ERROR 1236 (HY000): Client requested source to start replication from position > file size`,
the saved position is beyond the size of that binlog file. This can happen when
binlogs have been purged or reset, or when the stored position belongs to a
different or rebuilt MySQL instance.

Stop `cdc-go` before inspecting or changing the checkpoint. Check the saved
value in the configured store:

- With the default file store, the checkpoint is JSON under `store.file.dir`
  (default `runtime`). It contains a binlog file and position, for example:
  `{"file":"mysql-bin.000002","pos":20664}`.
- With Redis, read the `_cdc_trigger_position` key from the configured Redis
  database, for example: `redis-cli GET _cdc_trigger_position`.

On the same MySQL instance that `cdc-go` connects to, inspect the available
logs and the current position:

```sql
SHOW BINARY LOGS;
SHOW MASTER STATUS;
```

On MySQL 8.4, use `SHOW BINARY LOG STATUS` if `SHOW MASTER STATUS` is
unavailable. Compare the saved `pos` with the size of its binlog in
`SHOW BINARY LOGS`; the saved position must not be beyond that file. Also
confirm that the saved file exists and that `cdc-go` is connected to the
intended MySQL instance.

To enable automatic reset after a binlog startup failure, set
`source.mysql.reset_position_on_invalid: true`, or set
`SOURCE_MYSQL_RESET_POSITION_ON_INVALID=true` when using the example
configuration. When MySQL returns error 1236
(`ER_MASTER_FATAL_ERROR_READING_BINLOG`), `cdc-go` closes the old Canal
connection, deletes the saved checkpoint, creates a fresh connection, and
resumes from the current master position. Error 1236 is a general fatal binlog
read error, so this setting can also reset after a binlog error unrelated to an
outdated position. This is equivalent to choosing **Start from the current
position** below: changes before that point may be skipped. Other MySQL error
codes are returned without resetting the checkpoint. The default is `false`,
which preserves the existing behavior and reports the binlog error instead.

Choose a recovery strategy based on whether replay or data loss is acceptable:

- **Replay retained logs:** if the checkpoint file is unavailable or invalid,
  take the `File` from the first row of `SHOW BINARY LOGS` and start at position
  `4`. The filename comes from MySQL; `4` is the standard start offset after
  the binlog file header, not a value returned by `SHOW BINARY LOGS` or the
  current position. For example, if the first row lists `binlog.000001`, you
  can inspect its events from the beginning with:

  ```sql
  SHOW BINLOG EVENTS IN 'binlog.000001' FROM 4 LIMIT 10;
  ```

  The result includes `Log_name` and `Pos`. To replay from the beginning, use
  those columns from the **first returned row** as the checkpoint's `file` and
  `pos` values. That row normally has `Log_name = 'binlog.000001'` and
  `Pos = 4`; do not use a later row, which would skip earlier events. `Pos` is
  the start of that event, while `End_log_pos` is the position after it.

  This replays the retained binlogs and can duplicate events already delivered.
  Binlogs purged before that earliest file cannot be recovered this way.
- **Start from the current position:** use the `File` and `Position` returned
  by `SHOW MASTER STATUS` (or `SHOW BINARY LOG STATUS`) as the new checkpoint.
  This skips all changes before that position that have not yet been delivered.
- **Preserve continuity:** if neither duplicates nor missed events are
  acceptable, restore the original binlogs/checkpoint or perform a consistent
  snapshot and reinitialize CDC from its matching binlog position.

For a file store, back up the checkpoint and, while `cdc-go` is stopped, update
its JSON value (do not replace it with only a binlog filename). For example,
if the first row of `SHOW BINARY LOGS` is `binlog.000001`, starting from that
file's beginning would be:

```json
{"file":"binlog.000001","pos":4}
```

For Redis, write the same JSON value to `_cdc_trigger_position` in the
configured database. For example, with the default local Redis address and DB:

```bash
redis-cli -h 127.0.0.1 -p 6379 -n 0 SET _cdc_trigger_position '{"file":"binlog.000001","pos":4}'
```

Use the actual file and position selected for recovery, and configure the Redis
address, credentials and database to match `store.redis`. Do not copy the
`File_size` from `SHOW BINARY LOGS` into the checkpoint as a general repair: it
is a file size, not proof that all earlier events were processed. Starting from
the current master position is an explicit choice to skip earlier events.

### `source`

| Key | Default | Description |
| --- | --- | --- |
| `type` | required | `mysql`. |
| `mysql.addr` | `127.0.0.1:3306` | MySQL address (`host:port`). |
| `mysql.user` | `root` | MySQL user. |
| `mysql.password` | — | MySQL password. Prefer a secret from the environment. |
| `mysql.server_id` | `0` | Replication server id. `0` picks a random id in 1001–2000. |
| `mysql.reset_position_on_invalid` | `false` | On any MySQL error 1236 while reading the binlog, delete the saved checkpoint and resume from the current master position. Error 1236 can also indicate other binlog failures; earlier changes may be skipped. |
| `mysql.exclude_table_regex` | system schemas (see example) | Tables to skip. |
| `mysql.include_table_regex` | empty (all) | When non-empty, only matching tables are captured. |

Filtering order:

1. Tables matching `exclude_table_regex` are skipped.
2. If `include_table_regex` is not empty, only matching tables are kept.
3. With neither configured, every table is captured.

### `producer`

| `type` | Keys |
| --- | --- |
| `stdout` | None. Prints indented JSON. |
| `redis` | `addr`, `password`, `db`, `key` (list key, default `cdc-go-events`). |
| `kafka` | `brokers` (default `127.0.0.1:9092`), `topic` (default `cdc-go-events`). |
| `rabbitmq` | `url`, `exchange`, `exchange_type` (`direct`/`fanout`/`topic`), `routing_key`, `queue`, `durable`, `auto_delete`, `auto_ack`, `exclusive`, `no_wait`. |
| `rocketmq` | `servers`, `topic`, `group`, `namespace`, `access_key`, `secret_key`, `retry`. |
| `pulsar` | `url`, `topic`, `token`, `operation_timeout`, `connection_timeout`. |

The RabbitMQ producer declares the exchange and queue, and binds the queue with
`routing_key` on startup. The Redis producer pushes each event with `LPUSH` onto
the configured list, so the consumer reads with `BRPOP`.

### `retry`

| Key | Default | Description |
| --- | --- | --- |
| `max_retries` | `3` | Additional attempts after the initial send; maximum `100`. |
| `initial_interval_ms` | `200` | Delay before the first retry, in milliseconds. |
| `max_interval_ms` | `2000` | Maximum exponential backoff interval; maximum `3600000` ms (1 hour). |

Non-retriable errors, such as JSON serialization failures, are returned without
retrying. The retry wait is interrupted when the application context is canceled.

### Environment variables read by the example file

```text
Store:    STORE_TYPE, STORE_FILE_DIR, STORE_REDIS_ADDR, STORE_REDIS_PASSWORD,
          STORE_REDIS_DB
Source:   SOURCE_TYPE, SOURCE_MYSQL_ADDR, SOURCE_MYSQL_USER,
          SOURCE_MYSQL_PASSWORD, SOURCE_MYSQL_SERVER_ID,
          SOURCE_MYSQL_RESET_POSITION_ON_INVALID
Producer: PRODUCER_TYPE,
          PRODUCER_KAFKA_BROKERS, PRODUCER_KAFKA_TOPIC,
          PRODUCER_RABBITMQ_URL, PRODUCER_RABBITMQ_EXCHANGE,
          PRODUCER_RABBITMQ_EXCHANGE_TYPE, PRODUCER_RABBITMQ_ROUTING_KEY,
          PRODUCER_RABBITMQ_QUEUE,
          PRODUCER_REDIS_ADDR, PRODUCER_REDIS_PASSWORD, PRODUCER_REDIS_DB,
          PRODUCER_REDIS_KEY,
          PRODUCER_ROCKETMQ_SERVERS, PRODUCER_ROCKETMQ_TOPIC,
          PRODUCER_ROCKETMQ_GROUP, PRODUCER_ROCKETMQ_NAMESPACE,
          PRODUCER_ROCKETMQ_ACCESS_KEY, PRODUCER_ROCKETMQ_SECRET_KEY,
          PRODUCER_PULSAR_URL, PRODUCER_PULSAR_TOPIC, PRODUCER_PULSAR_TOKEN
```

## Event format

Each change is published as one JSON document. `row.type` selects one of three
shapes.

### Insert

`data` holds the inserted row; `old` is omitted.

```json
{
  "time": "2026-10-21T10:30:00.123456789+08:00",
  "server_id": 1,
  "pos": 194512345,
  "row": {
    "time": 1792549800,
    "database": "app",
    "table": "user",
    "type": "insert",
    "data": {
      "id": 42,
      "name": "Alice",
      "active": 1,
      "balance": "12.34",
      "created_at": "2026-10-21 10:29:58"
    }
  }
}
```

### Update

`data` holds the row after the change and `old` holds the row before it.
`old` contains the whole row, not only the columns that changed.

```json
{
  "time": "2026-10-21T10:31:15.482917+08:00",
  "server_id": 1,
  "pos": 194512512,
  "row": {
    "time": 1792549875,
    "database": "app",
    "table": "user",
    "type": "update",
    "data": {
      "id": 42,
      "name": "Alice",
      "active": 1,
      "balance": "20.00",
      "created_at": "2026-10-21 10:29:58"
    },
    "old": {
      "id": 42,
      "name": "alice",
      "active": 1,
      "balance": "12.34",
      "created_at": "2026-10-21 10:29:58"
    }
  }
}
```

### Delete

`data` holds the row that was deleted; `old` is omitted.

```json
{
  "time": "2026-10-21T10:32:40.104553+08:00",
  "server_id": 1,
  "pos": 194512789,
  "row": {
    "time": 1792549960,
    "database": "app",
    "table": "user",
    "type": "delete",
    "data": {
      "id": 42,
      "name": "Alice",
      "active": 1,
      "balance": "20.00",
      "created_at": "2026-10-21 10:29:58"
    }
  }
}
```

### Fields

| Field | Description |
| --- | --- |
| `time` | When `cdc-go` captured the event. |
| `server_id` | MySQL server id from the binlog header. |
| `pos` | Binlog position of the event. |
| `row.time` | Binlog event timestamp in Unix seconds. |
| `row.database` / `row.table` | Source table. |
| `row.type` | `insert`, `update` or `delete`. |
| `row.data` | Row values after the change; for a delete, the deleted row. |
| `row.old` | Row values before an update. Omitted for inserts and deletes. |

Values follow the type the MySQL driver decodes: integer and float columns
become JSON numbers, while `DECIMAL`, date/time and JSON columns are emitted as
strings (`DATETIME` keeps MySQL's `YYYY-MM-DD HH:MM:SS` form). `BIT` is emitted
as `0` or `1`, and text/binary columns become strings. Every binlog position is
persisted after it has been handled, which is what makes resumption possible.

## Docker

The image is published to Docker Hub and Aliyun Container Registry:

- `zhiqiangwang/app:cdc-go`
- `registry.cn-hangzhou.aliyuncs.com/buildx/app:cdc-go`

It ships `/app/config.yml` and starts with `cdc-go -c /app/config.yml`. Every
`-e` below fills a `${VAR:-fallback}` reference in that file, so the same image
can target another database or middleware without a rebuild.

```bash
# MySQL -> stdout
docker run -it --rm \
  --name cdc-go \
  -e SOURCE_MYSQL_ADDR="127.0.0.1:3306" \
  -e SOURCE_MYSQL_USER="root" \
  -e SOURCE_MYSQL_PASSWORD="123456" \
  zhiqiangwang/app:cdc-go

# MySQL -> Redis, with the offset stored in Redis as well
docker run -it --rm \
  --name cdc-go \
  -e SOURCE_MYSQL_ADDR="127.0.0.1:3306" \
  -e SOURCE_MYSQL_USER="root" \
  -e SOURCE_MYSQL_PASSWORD="123456" \
  -e STORE_TYPE="redis" \
  -e STORE_REDIS_ADDR="127.0.0.1:6379" \
  -e PRODUCER_TYPE="redis" \
  -e PRODUCER_REDIS_ADDR="127.0.0.1:6379" \
  -e PRODUCER_REDIS_KEY="cdc-go-events" \
  zhiqiangwang/app:cdc-go

# MySQL -> Kafka, with the offset stored in Redis
docker run -it --rm \
  --name cdc-go \
  -e SOURCE_MYSQL_ADDR="127.0.0.1:3306" \
  -e SOURCE_MYSQL_USER="root" \
  -e SOURCE_MYSQL_PASSWORD="123456" \
  -e STORE_TYPE="redis" \
  -e STORE_REDIS_ADDR="127.0.0.1:6379" \
  -e PRODUCER_TYPE="kafka" \
  -e PRODUCER_KAFKA_BROKERS="127.0.0.1:9092" \
  -e PRODUCER_KAFKA_TOPIC="cdc-go-events" \
  zhiqiangwang/app:cdc-go

# MySQL -> RabbitMQ, with the offset stored in Redis
docker run -it --rm \
  --name cdc-go \
  -e SOURCE_MYSQL_ADDR="127.0.0.1:3306" \
  -e SOURCE_MYSQL_USER="root" \
  -e SOURCE_MYSQL_PASSWORD="123456" \
  -e STORE_TYPE="redis" \
  -e STORE_REDIS_ADDR="127.0.0.1:6379" \
  -e PRODUCER_TYPE="rabbitmq" \
  -e PRODUCER_RABBITMQ_URL="amqp://guest:guest@127.0.0.1:5672/" \
  -e PRODUCER_RABBITMQ_EXCHANGE="cdc-go-exchange" \
  -e PRODUCER_RABBITMQ_ROUTING_KEY="cdc-go-events" \
  -e PRODUCER_RABBITMQ_QUEUE="cdc-go-events" \
  zhiqiangwang/app:cdc-go

# MySQL -> RocketMQ, with the offset stored in Redis
docker run -it --rm \
  --name cdc-go \
  -e SOURCE_MYSQL_ADDR="127.0.0.1:3306" \
  -e SOURCE_MYSQL_USER="root" \
  -e SOURCE_MYSQL_PASSWORD="123456" \
  -e STORE_TYPE="redis" \
  -e STORE_REDIS_ADDR="127.0.0.1:6379" \
  -e PRODUCER_TYPE="rocketmq" \
  -e PRODUCER_ROCKETMQ_SERVERS="127.0.0.1:9876" \
  -e PRODUCER_ROCKETMQ_TOPIC="cdc-go-events" \
  -e PRODUCER_ROCKETMQ_GROUP="cdc-go-group" \
  zhiqiangwang/app:cdc-go

# MySQL -> Pulsar, with the offset stored in Redis
docker run -it --rm \
  --name cdc-go \
  -e SOURCE_MYSQL_ADDR="127.0.0.1:3306" \
  -e SOURCE_MYSQL_USER="root" \
  -e SOURCE_MYSQL_PASSWORD="123456" \
  -e STORE_TYPE="redis" \
  -e STORE_REDIS_ADDR="127.0.0.1:6379" \
  -e PRODUCER_TYPE="pulsar" \
  -e PRODUCER_PULSAR_URL="pulsar://127.0.0.1:6650" \
  -e PRODUCER_PULSAR_TOPIC="cdc-go-events" \
  zhiqiangwang/app:cdc-go
```

To use your own file instead of the bundled one:

```bash
docker run -it --rm \
  --name cdc-go \
  -v "$PWD/config.yml:/app/config.yml:ro" \
  zhiqiangwang/app:cdc-go
```

Build the image locally with:

```bash
docker build -t cdc-go .
```

## Kubernetes and local middleware

The manifests in [`deploy/k8s`](./deploy/k8s) are applied one by one, so a
cluster only runs the middleware the configuration actually uses:

```bash
# Namespace shared by every manifest
kubectl apply -f deploy/k8s/namespace.yml

# Apply only the middleware you need
kubectl apply -f deploy/k8s/redis.yml      # store.type=redis or producer.type=redis
kubectl apply -f deploy/k8s/kafka.yml      # producer.type=kafka
kubectl apply -f deploy/k8s/rabbitmq.yml   # producer.type=rabbitmq
kubectl apply -f deploy/k8s/rocketmq.yml   # producer.type=rocketmq
kubectl apply -f deploy/k8s/pulsar.yml     # producer.type=pulsar

# The application
kubectl apply -f deploy/k8s/cdc-go.yml
```

MySQL is not included in these manifests; point `SOURCE_MYSQL_ADDR` at an
existing instance.

For local development, [`deploy/compose/services.yml`](./deploy/compose/services.yml)
brings up MySQL, Redis, Kafka, RabbitMQ, RocketMQ and Pulsar:

```bash
docker compose -f deploy/compose/services.yml up -d
```

> The bundled `cdc-go` Deployment uses `replicas: 1` and the `file` offset
> store. If the pod is recreated, mount a volume for `STORE_FILE_DIR` or switch
> `store.type` to `redis` to keep the position.

## Reference consumer: `cdc-go-task`

`cdc-go-task` is a **test consumer**, not a production feature. It reads the
events published by `cdc-go` from the same middleware and logs each one through
the bundled `LogTask`. It serves as a reference for how to consume the stream
and as a starting point for your own consumer.

It is configured separately by [`config.task.yml`](./config.task.yml), which
must point at the same middleware destination as the publisher (for example, the
same Kafka brokers and topic).

```bash
make build-task
./cdc-go-task -c config.task.yml
```

Available commands:

| Command | Description |
| --- | --- |
| `run` | Continuously consume events and route them to the configured tasks, which log them. This is the default command. |
| `run-by-pk <task-name> <pk>` | Run one task for a row of its main table. |
| `run-by-range <task-name> <start> <end>` | Run one task for rows of its main table in a half-open time range. |
| `run-all-by-range <start> <end>` | Route every watched table to its task for a time range; `-x NAME` leaves a task out. |

Every task in `config.task.yml` has a `name`, so two tasks watching the same
table can be told apart.

```bash
# One row
./cdc-go-task -c config.task.yml run-by-pk user-sync 42

# One day, half-open interval [start, end)
./cdc-go-task -c config.task.yml run-by-range user-sync \
  "2026-10-17 00:00:00" "2026-10-18 00:00:00"

# Backfill everything the configuration watches
./cdc-go-task -c config.task.yml run-all-by-range \
  "2026-10-17 00:00:00" "2026-10-18 00:00:00"
```

See [`cmd/cdc-go-task/README.md`](./cmd/cdc-go-task/README.md) for the task
configuration, routing rules and the `task.ITask` interface to implement in a
real consumer.

## MySQL setup

### Binary logging

The server must run with row-based binary logging, and the replication client
needs its own server id:

```ini
[mysqld]
log-bin       = mysql-bin
binlog_format = ROW
server-id     = 1
```

### Permissions

Create a dedicated account with replication and read access:

```sql
CREATE USER 'cdcgo'@'%' IDENTIFIED BY 'strong_password';

-- Required to read the binlog
GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'cdcgo'@'%';

-- Required if cdc-go performs metadata queries
GRANT SELECT ON *.* TO 'cdcgo'@'%';

FLUSH PRIVILEGES;
```

### Selecting a replication server id

Two replication clients that connect with the same `server_id` disconnect each
other and reconnect in a loop. Every consumer of the same MySQL instance — a
replica, Maxwell, another `cdc-go` — therefore needs its own id. Inspect the
server before choosing one:

```sql
-- Replicas that register themselves (MySQL 8.0.22+; older: SHOW SLAVE HOSTS)
SHOW REPLICAS;

-- Id of a server you know, run on that server
SELECT @@server_id;

-- Everything connected right now, including clients that do not register:
-- one binlog dump thread per replication client
SHOW PROCESSLIST;   -- Command = 'Binlog Dump' or 'Binlog Dump GTID'
```

MySQL does not expose the id of a connected dump thread, so keep a record of
the id assigned to each consumer and pick one that appears in neither query.

## Development

```bash
make build        # build ./cdc-go
make build-task   # build the reference consumer ./cdc-go-task
make build-all    # build both binaries
make test         # go test -race -cover over ./... (also fails on a dirty working tree)
make check        # golangci-lint, errcheck, go fmt and go mod tidy
```

Run a focused test directly with the Go toolchain:

```bash
go test ./task/... ./store/...
```

## License

Licensed under the [Apache License 2.0](./LICENSE).
