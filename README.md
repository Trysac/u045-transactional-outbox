# transactional-outbox

[![PyPI version](https://img.shields.io/pypi/v/trysac-transactional-outbox)](https://pypi.org/project/trysac-transactional-outbox/)
[![License: MIT](https://img.shields.io/pypi/l/trysac-transactional-outbox)](LICENSE)
[![CI](https://github.com/Trysac/u045-transactional-outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/Trysac/u045-transactional-outbox/actions/workflows/ci.yml)

Transactional outbox: enqueue events in the caller's database transaction and relay them at least once with leases, jittered backoff and dead-lettering

## Problem

A service that writes to its database and then publishes a message to a broker can lose the message
or send one for a change that was rolled back, because the two writes are not atomic. Teams usually
publish after commit and hope, or build an outbox table and a polling relay by hand for each
service. This package provides that outbox on SQLite: `SqliteOutboxStore.enqueue` inserts the event
on the caller's own connection, so it commits or rolls back together with the business data, and
`Relay` claims due events under a lease, hands them to your `Publisher` in sequence order and
retries failures with jittered exponential backoff until they are published or marked dead.
Delivery is at least once, so consumers must deduplicate on `event_id`; the package ships no broker
client and supports only the standard library `sqlite3` module.

## Install

```sh
pip install trysac-transactional-outbox
# or
uv add trysac-transactional-outbox
```

Requires Python 3.10 or newer. No runtime dependencies.

## Usage

```python
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from transactional_outbox import OutboxEvent, Relay, SqliteOutboxStore


class ListPublisher:
    """Stands in for a broker client; raise from publish() to signal a failure."""

    def __init__(self) -> None:
        self.sent: list[OutboxEvent] = []

    def publish(self, event: OutboxEvent) -> None:
        self.sent.append(event)


def clock() -> datetime:
    return datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc)


with tempfile.TemporaryDirectory() as tmp:
    path = str(Path(tmp) / "app.db")
    store = SqliteOutboxStore(path, clock=clock)
    conn = sqlite3.connect(path)
    store.create_schema(conn)
    conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY)")

    # The order row and its event commit in one transaction.
    with conn:
        conn.execute("INSERT INTO orders (id) VALUES (1)")
        store.enqueue(conn, "orders.created", {"order_id": 1}, key="order-1")

    # A rolled-back transaction leaves no event behind.
    conn.execute("INSERT INTO orders (id) VALUES (2)")
    store.enqueue(conn, "orders.created", {"order_id": 2}, key="order-2")
    conn.rollback()
    conn.close()

    publisher = ListPublisher()
    stats = Relay(store, publisher, clock=clock).relay_once()
    print(f"published={stats.published}")  # published=1
    sent = [f"{e.topic}:{e.payload['order_id']}" for e in publisher.sent]
    print(",".join(sent))  # orders.created:1
```

## Documentation

- [Architecture](docs/ARCHITECTURE.md) and [decisions](docs/decisions/)
- [Testing](docs/TESTING.md) and [security](docs/SECURITY.md)
- [Project record](docs/PROJECT.md) and [stack](docs/STACK.md)
- [Changelog](CHANGELOG.md) and [contributing guide](CONTRIBUTING.md)

## License

[MIT](LICENSE) (c) 2026 Miguel Gomez
