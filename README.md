# Mini Redis in Python

## Overview

This project is a Redis-like in-memory database server built from scratch in Python.  
It runs as a standalone server process that multiple clients can connect to over TCP.

The goal of this project was to understand how real databases and caching systems work internally rather than treating them as black boxes.

The system implements a custom binary-safe protocol, a real client-server architecture, persistence to disk, automatic key expiration, atomic counters, and list-based queue semantics.

---

## What This Project Demonstrates

- Low-level client-server networking using sockets
- Custom wire protocol design and parsing
- Shared state across multiple clients
- Persistence and crash recovery
- Time-based expiration of data
- Atomic operations for concurrency safety
- Queue and list data structures implemented at the server level

This mirrors how real systems like Redis behave internally.

---

## Core Features

### Key-Value Storage

The server stores values in memory and allows clients to set and retrieve data by key.

Supported value types include:
- Strings and binary data
- Integers
- Lists

---

### Persistence (Append-Only Log)

All write operations are recorded to a log file on disk.

On server startup:
1. The log is replayed
2. The in-memory state is reconstructed
3. Data survives restarts and crashes

This is conceptually similar to Redis AOF persistence.

---

### TTL and Key Expiration

Keys can be configured to expire automatically after a specified number of seconds.

Supported commands:
- `EXPIRE key seconds`
- `TTL key`
- `PERSIST key`

The server enforces expiration centrally so clients do not need to track time.

---

### Atomic Counters

The server supports atomic numeric operations.

Supported commands:
- `INCR`
- `DECR`
- `INCRBY`

These operations are safe across multiple clients and avoid race conditions.

---

### Lists and Queues

Keys can store ordered lists.

Supported commands:
- `LPUSH`
- `RPUSH`
- `LPOP`
- `RPOP`
- `LRANGE`
- `LLEN`

Queues are implemented using lists with a simple convention:
- Producers push to one side
- Workers pop from the other side

This enables task queue and job processing patterns.

---

## Architecture Overview

The system is split into three main components.

### Protocol Layer

A custom RESP-style protocol is used to encode and decode data sent over the network.

The protocol supports:
- Integers
- Binary-safe strings
- Arrays
- Dictionaries
- Error messages

Both the client and server use the same protocol implementation.

---

### Server

The server:
- Listens on a TCP port
- Accepts multiple concurrent clients
- Parses incoming requests
- Executes commands against shared state
- Sends structured responses

Concurrency is handled using gevent.

---

### Client

The client is a lightweight library that:
- Connects to the server
- Encodes commands
- Sends requests
- Decodes responses into Python objects

This mirrors how real Redis client libraries work.

---

## Running the Project

### Requirements

- Python 3.10 or newer

---

### Setup

```bash
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt

python -m mini_redis.server
```

### Example client usage

```python
from mini_redis.client import Client

c = Client()

c.set("a", 123)
c.get("a")

c.incr("count")
c.incrby("count", 10)

c.rpush("queue", "job1")
c.rpush("queue", "job2")
c.lpop("queue")
```

---

### Testing

```bash
pip install pytest
pytest
```

The suite covers the wire protocol (`tests/test_protocol.py`) and the server's command logic and persistence/replay (`tests/test_server.py`).

