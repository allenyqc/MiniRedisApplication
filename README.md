# MiniRedisServer

A lightweight Redis-like KV server in Java with AOF persistence and RESP2 subset support.

## Supported Protocols
- RESP2 minimal subset (array of bulk strings input)
- Inline command input (for `nc` / simple scripts)

## Supported Commands
- `PING`
- `SET key value`
- `SET key value EX seconds`
- `GET key`
- `DEL key`
- `INCR key`
- `DECR key`
- `MSET key1 value1 [key2 value2 ...]`
- `MGET key1 [key2 ...]`
- `QUIT`

## Eviction Policy
- `maxkeys` is enforced using LRU.
- Storage is implemented by `HashMap + doubly linked list`.
- When key count reaches `maxkeys`, the least recently used key is evicted.

## RESP2 Reply Types Used
- Simple String: `+OK`, `+PONG`
- Bulk String: `GET` hit returns `$<len>\r\n<value>\r\n`
- Null Bulk String: `GET` miss returns `$-1`
- Integer: `DEL` returns `:<int>`
- Error: `-ERR <message>`

## Run
```bash
make run
```

Multi-instance:
```bash
make run1
make run2
```

Or custom config:
```bash
java -cp . MiniRedisServer --port 6380 --threads 16 --dir runtime1 --aof appendonly.aof --maxkeys 100000 --log server.log
```

Use properties file:
```bash
java -cp . MiniRedisServer --config redis.properties
```

## Run With Docker (No Local Java Required)
Build image:
```bash
docker build -t mini-redis .
```

Run server with persistent data directory:
```bash
docker run --rm -p 6379:6379 -v "$(pwd)/data:/data" mini-redis
```

Run with custom settings:
```bash
docker run --rm -p 6380:6380 -v "$(pwd)/mydata:/data" mini-redis \
  --port 6380 --threads 16 --dir /data --aof appendonly.aof --maxkeys 50000 --log server.log
```
