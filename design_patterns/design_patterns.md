# Design Patterns Study Guide — Python (Interview Prep)

A complete reference for mastering design patterns across GoF and architectural levels,
with Python examples grounded in data engineering and backend contexts.

---

## Table of Contents

1. [Tier 1 — All 23 GoF Patterns at a Glance](#tier-1--all-23-gof-patterns-at-a-glance)
2. [Tier 2 — Top 12 Interview Patterns (Expanded)](#tier-2--top-12-interview-patterns-expanded)
   - [1. Singleton](#1-singleton)
   - [2. Factory Method](#2-factory-method)
   - [3. Builder](#3-builder)
   - [4. Observer](#4-observer)
   - [5. Strategy](#5-strategy)
   - [6. Decorator](#6-decorator)
   - [7. Adapter](#7-adapter)
   - [8. Facade](#8-facade)
   - [9. Proxy](#9-proxy)
   - [10. Command](#10-command)
   - [11. Template Method](#11-template-method)
   - [12. State](#12-state)
3. [Tier 3 — Architectural Patterns (Senior-Level)](#tier-3--architectural-patterns-senior-level)
   - [1. Repository Pattern](#1-repository-pattern)
   - [2. CQRS](#2-cqrs)
   - [3. Saga Pattern](#3-saga-pattern)
4. [Key Comparisons Cheat Sheet](#key-comparisons-cheat-sheet)
5. [Connecting the Three Tiers](#connecting-the-three-tiers)
6. [4-Week Study Schedule](#4-week-study-schedule)

---

## Tier 1 — All 23 GoF Patterns at a Glance

| # | Pattern | Category | Intent | Real-World Example | Related Patterns |
|---|---------|----------|--------|--------------------|-----------------|
| 1 | **Singleton** | Creational | Ensure only one instance exists | DB connection pool, Spark session | Facade, Monostate |
| 2 | **Factory Method** | Creational | Subclasses decide which object to create | Log handler factory (file vs console) | Abstract Factory, Template Method |
| 3 | **Abstract Factory** | Creational | Create families of related objects without specifying concrete classes | UI toolkit (Light/Dark theme components) | Factory Method, Builder |
| 4 | **Builder** | Creational | Construct complex objects step-by-step | Airflow DAG config, SQL query builder | Factory Method, Prototype |
| 5 | **Prototype** | Creational | Clone existing objects instead of creating new ones | Copying ML model configs, feature flag objects | Singleton |
| 6 | **Adapter** | Structural | Make incompatible interfaces work together | Wrapping a legacy API to match a new interface | Facade, Proxy |
| 7 | **Bridge** | Structural | Decouple abstraction from implementation | Notification system (Email/SMS) x (Urgent/Normal) | Adapter, Strategy |
| 8 | **Composite** | Structural | Treat individual objects and compositions uniformly | File/folder tree, Airflow task groups | Iterator, Decorator |
| 9 | **Decorator** | Structural | Add behavior to objects dynamically without subclassing | Python `@functools.lru_cache`, logging wrappers | Proxy, Strategy |
| 10 | **Facade** | Structural | Simplified interface to a complex subsystem | `boto3` S3 wrapper hiding retry/auth logic | Adapter, Mediator |
| 11 | **Flyweight** | Structural | Share common state to reduce memory use | Character rendering in a text editor, connection pooling | Singleton |
| 12 | **Proxy** | Structural | Control access to another object | Lazy loading, caching proxy, auth gateway | Decorator, Adapter |
| 13 | **Chain of Responsibility** | Behavioral | Pass request along a chain until one handler handles it | Middleware pipeline, logging level handlers | Command, Decorator |
| 14 | **Command** | Behavioral | Encapsulate a request as an object | Undo/redo, job queues, Airflow operators | Strategy, Memento |
| 15 | **Interpreter** | Behavioral | Define grammar and interpret sentences in a language | SQL parsers, regex engines | Composite, Iterator |
| 16 | **Iterator** | Behavioral | Access elements of a collection sequentially | Python's `__iter__`/`__next__`, Spark RDD iteration | Composite, Factory Method |
| 17 | **Mediator** | Behavioral | Centralize complex communication between objects | Event bus, air traffic control, chat room | Facade, Observer |
| 18 | **Memento** | Behavioral | Capture and restore object state | Undo history, checkpoint in ML training | Command, Prototype |
| 19 | **Observer** | Behavioral | Notify dependents when state changes | Kafka consumer, event-driven pipelines | Mediator, Singleton |
| 20 | **State** | Behavioral | Object changes behavior when internal state changes | Order lifecycle (Pending→Processing→Shipped) | Strategy, Flyweight |
| 21 | **Strategy** | Behavioral | Define a family of algorithms, make them interchangeable | ETL transform selection, sorting strategies | Template Method, State |
| 22 | **Template Method** | Behavioral | Define skeleton of algorithm, let subclasses fill in steps | Data pipeline base class (extract→transform→load) | Strategy, Factory Method |
| 23 | **Visitor** | Behavioral | Add operations to objects without modifying them | AST traversal, report generation across node types | Composite, Iterator |

---

## Tier 2 — Top 12 Interview Patterns (Expanded)

These are the patterns most likely to appear in coding rounds, design discussions, or whiteboard sessions.
For each pattern: **problem → structure → code → trade-offs → comparisons**.

---

### 1. Singleton

**Intent:** Ensure only one instance of a class exists and provide a global access point to it.

```python
# Classic approach — thread-safe with __new__
import threading

class SparkSessionManager:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                # cls._instance.session = SparkSession.builder.getOrCreate()
        return cls._instance

# Pythonic alternative: module-level singleton
# Python modules are imported once and cached — a module IS a singleton.
# Simply define your shared object in config.py and import it anywhere.
```

**Trade-off:** Global state makes unit testing hard — use dependency injection to swap it out in tests.

> **When NOT to use:**
> - Do not use Singleton to share mutable state across threads without locks — most common misuse.
> - Avoid as a substitute for proper dependency injection; it hides dependencies and makes code harder to test.

**Interview angle:** "How would you make this thread-safe?" → Use `threading.Lock()` or a metaclass-based implementation.

---

### 2. Factory Method

**Intent:** Define an interface for creating an object, but let subclasses (or a registry) decide which class to instantiate. The caller does not need to know the concrete type.

```python
from abc import ABC, abstractmethod

class DataReader(ABC):
    @abstractmethod
    def read(self, path: str): ...

class CSVReader(DataReader):
    def read(self, path: str):
        return f"Reading CSV from {path}"

class ParquetReader(DataReader):
    def read(self, path: str):
        return f"Reading Parquet from {path}"

class JSONReader(DataReader):
    def read(self, path: str):
        return f"Reading JSON from {path}"

# Pythonic: dict-based registry instead of long if/elif chains
class DataReaderFactory:
    _readers = {
        "csv": CSVReader,
        "parquet": ParquetReader,
        "json": JSONReader,
    }

    @classmethod
    def get_reader(cls, format: str) -> DataReader:
        reader_cls = cls._readers.get(format.lower())
        if not reader_cls:
            raise ValueError(f"Unsupported format: {format}. Options: {list(cls._readers)}")
        return reader_cls()

# Usage — caller does not know or care which concrete class is used
reader = DataReaderFactory.get_reader("parquet")
print(reader.read("s3://bucket/data/"))
```

**Pythonic note:** A dict registry is more idiomatic than `if/elif`. You can make it extensible by letting callers register new readers dynamically.

**vs Abstract Factory:** Factory Method creates *one product*. Abstract Factory creates *families of related products*.

---

### 3. Builder

**Intent:** Construct complex objects step-by-step, separating construction from representation. Useful when an object has many optional parameters or requires end-state validation.

```python
from dataclasses import dataclass, field
from typing import List, Optional

@dataclass
class PipelineConfig:
    source: str = ""
    transformations: List[str] = field(default_factory=list)
    destination: str = ""
    partition_by: Optional[str] = None
    num_partitions: int = 1
    enable_caching: bool = False

class PipelineConfigBuilder:
    def __init__(self):
        self._config = PipelineConfig()

    def from_source(self, source: str) -> "PipelineConfigBuilder":
        self._config.source = source
        return self  # enables method chaining

    def with_transformation(self, transform: str) -> "PipelineConfigBuilder":
        self._config.transformations.append(transform)
        return self

    def to_destination(self, dest: str) -> "PipelineConfigBuilder":
        self._config.destination = dest
        return self

    def partitioned_by(self, col: str, num_partitions: int = 1) -> "PipelineConfigBuilder":
        self._config.partition_by = col
        self._config.num_partitions = num_partitions
        return self

    def with_caching(self) -> "PipelineConfigBuilder":
        self._config.enable_caching = True
        return self

    def build(self) -> PipelineConfig:
        # Validation at the end — not scattered across constructors
        if not self._config.source:
            raise ValueError("Source is required")
        if not self._config.destination:
            raise ValueError("Destination is required")
        return self._config

# Usage — reads like a sentence
config = (
    PipelineConfigBuilder()
    .from_source("s3://raw/orders")
    .with_transformation("deduplicate")
    .with_transformation("normalize_currency")
    .to_destination("s3://curated/orders")
    .partitioned_by("date", num_partitions=10)
    .with_caching()
    .build()
)
print(config)
```

**vs Factory Method:** Use Builder when construction has many optional steps or needs end-validation. Use Factory when you just need to select a type.

---

### 4. Observer

**Intent:** Define a one-to-many dependency so that when one object changes state, all dependents are notified automatically.

```python
from abc import ABC, abstractmethod
from typing import List

class EventListener(ABC):
    @abstractmethod
    def update(self, event: str, data: dict): ...

class OrderService:  # Subject / Publisher
    def __init__(self):
        self._listeners: List[EventListener] = []

    def subscribe(self, listener: EventListener):
        self._listeners.append(listener)

    def unsubscribe(self, listener: EventListener):
        self._listeners.remove(listener)

    def _notify(self, event: str, data: dict):
        for listener in self._listeners:
            listener.update(event, data)

    def place_order(self, order: dict):
        # ... business logic ...
        self._notify("ORDER_PLACED", order)

class EmailNotifier(EventListener):
    def update(self, event: str, data: dict):
        print(f"[Email] Sending confirmation for order {data['id']}")

class InventoryService(EventListener):
    def update(self, event: str, data: dict):
        print(f"[Inventory] Reserving stock for order {data['id']}")

class AnalyticsSink(EventListener):
    def update(self, event: str, data: dict):
        print(f"[Analytics] Recording '{event}' for order {data['id']}")

# Usage
svc = OrderService()
svc.subscribe(EmailNotifier())
svc.subscribe(InventoryService())
svc.subscribe(AnalyticsSink())
svc.place_order({"id": "ORD-001", "item": "widget", "amount": 49.99})
```

> **When NOT to use:**
> - Avoid when the notification chain is long and ordering matters — debugging becomes painful.
> - Watch for memory leaks if listeners are never removed (use weak references or explicit `unsubscribe`).
> - Do not use when you need guaranteed delivery or retry logic — use a message broker like Kafka instead.

**vs Mediator:** Observer is decentralized — the subject notifies listeners directly. Mediator centralizes all communication through one hub.

**Data engineering relevance:** Kafka consumers are Observer at scale. Each consumer group is a listener reacting to events on a topic.

---

### 5. Strategy

**Intent:** Define a family of algorithms, encapsulate each one, and make them interchangeable. The client selects the algorithm at runtime.

```python
from abc import ABC, abstractmethod
from typing import List

class TransformStrategy(ABC):
    @abstractmethod
    def transform(self, data: List) -> List: ...

class DeduplicateStrategy(TransformStrategy):
    def transform(self, data: List) -> List:
        seen = set()
        return [x for x in data if not (x in seen or seen.add(x))]

class NormalizeStrategy(TransformStrategy):
    def transform(self, data: List) -> List:
        return [str(x).lower().strip() for x in data]

class FilterNullsStrategy(TransformStrategy):
    def transform(self, data: List) -> List:
        return [x for x in data if x is not None]

class DataPipeline:
    def __init__(self, strategy: TransformStrategy):
        self._strategy = strategy

    def set_strategy(self, strategy: TransformStrategy):
        self._strategy = strategy  # swap at runtime

    def run(self, data: List) -> List:
        return self._strategy.transform(data)

# Usage
pipeline = DataPipeline(DeduplicateStrategy())
print(pipeline.run(["a", "b", "a", "c"]))  # ['a', 'b', 'c']

pipeline.set_strategy(NormalizeStrategy())
print(pipeline.run(["  Hello ", "WORLD"]))  # ['hello', 'world']
```

**Pythonic note:** For simple stateless strategies, pass functions directly instead of class instances. Use class-based strategies when the strategy needs state or configuration.

**vs State:** Strategy is chosen *by the client* and stays until explicitly swapped. State *transitions itself* based on internal conditions.

**vs Template Method:** Strategy replaces the *whole algorithm* via composition. Template Method replaces only *specific steps* of a fixed skeleton via inheritance.

---

### 6. Decorator

**Intent:** Attach additional behavior to an object dynamically by wrapping it. A flexible alternative to subclassing for extending functionality.

```python
from abc import ABC, abstractmethod
from typing import List
import time

class DataLoader(ABC):
    @abstractmethod
    def load(self, path: str) -> List: ...

class S3DataLoader(DataLoader):
    def load(self, path: str) -> List:
        print(f"  Loading from {path}")
        return ["record1", "record2", "record3"]

# Decorator base — maintains the same interface as the wrapped object
class DataLoaderDecorator(DataLoader):
    def __init__(self, wrapped: DataLoader):
        self._wrapped = wrapped

    def load(self, path: str) -> List:
        return self._wrapped.load(path)

class LoggingDecorator(DataLoaderDecorator):
    def load(self, path: str) -> List:
        print(f"[LOG] Starting load: {path}")
        start = time.time()
        result = self._wrapped.load(path)
        print(f"[LOG] Loaded {len(result)} records in {time.time() - start:.3f}s")
        return result

class CachingDecorator(DataLoaderDecorator):
    def __init__(self, wrapped: DataLoader):
        super().__init__(wrapped)
        self._cache = {}

    def load(self, path: str) -> List:
        if path not in self._cache:
            self._cache[path] = self._wrapped.load(path)
        else:
            print(f"[Cache] Cache hit for: {path}")
        return self._cache[path]

class RetryDecorator(DataLoaderDecorator):
    def __init__(self, wrapped: DataLoader, retries: int = 3):
        super().__init__(wrapped)
        self._retries = retries

    def load(self, path: str) -> List:
        for attempt in range(1, self._retries + 1):
            try:
                return self._wrapped.load(path)
            except Exception as e:
                print(f"[Retry] Attempt {attempt} failed: {e}")
        raise RuntimeError(f"All {self._retries} attempts failed for {path}")

# Stack decorators — outermost executes first
loader = CachingDecorator(
    LoggingDecorator(
        RetryDecorator(S3DataLoader(), retries=3)
    )
)
loader.load("s3://bucket/orders/2024")
loader.load("s3://bucket/orders/2024")  # second call hits cache
```

**Pythonic note:** Python's `@decorator` syntax is a language-level implementation of this pattern. `@functools.lru_cache` is a textbook Decorator.

> **When NOT to use:**
> - Do not stack more than 3-4 decorators — tracing execution becomes painful.
> - Avoid when the wrapped object's interface changes frequently — all decorators break.

**vs Inheritance:** Decorator adds behavior at *runtime* to specific instances. Inheritance adds it at *compile time* to all instances of a class.

---

### 7. Adapter

**Intent:** Convert one interface into another that the client expects. Makes incompatible interfaces work together without modifying existing code.

```python
# Legacy system you cannot change
class LegacyPaymentGateway:
    def make_payment(self, amount_cents: int, currency_code: str, card_token: str):
        print(f"[Legacy] Charging {amount_cents} cents ({currency_code}) to {card_token}")

# New interface your system expects
class PaymentProcessor:
    def pay(self, amount: float, currency: str, card: str): ...

# Adapter — wraps legacy, exposes the new interface
class PaymentGatewayAdapter(PaymentProcessor):
    def __init__(self, legacy: LegacyPaymentGateway):
        self._legacy = legacy

    def pay(self, amount: float, currency: str, card: str):
        amount_cents = int(round(amount * 100))
        self._legacy.make_payment(amount_cents, currency.upper(), card)

# Client only knows about PaymentProcessor
processor = PaymentGatewayAdapter(LegacyPaymentGateway())
processor.pay(29.99, "usd", "tok_abc123")
```

**vs Facade:** Adapter translates *one* interface to another (structural mismatch). Facade *simplifies* a complex subsystem behind one interface (complexity mismatch).

---

### 8. Facade

**Intent:** Provide a simple, unified interface to a complex subsystem. The subsystem remains available for direct use, but the facade makes common workflows easy.

```python
# Complex subsystem classes
class S3Client:
    def upload(self, bucket: str, key: str, data: bytes):
        print(f"[S3] Uploading to s3://{bucket}/{key}")

class GlueClient:
    def run_crawler(self, name: str):
        print(f"[Glue] Running crawler: {name}")

class AthenaClient:
    def run_query(self, sql: str, output_location: str):
        print(f"[Athena] Running query → {output_location}")
        return [{"id": 1, "amount": 99.99}]

# Facade — one entry point for the most common workflow
class DataLakeFacade:
    def __init__(self):
        self._s3 = S3Client()
        self._glue = GlueClient()
        self._athena = AthenaClient()

    def ingest_and_query(
        self,
        data: bytes,
        bucket: str,
        key: str,
        crawler: str,
        sql: str,
        output: str = "s3://results/"
    ):
        self._s3.upload(bucket, key, data)
        self._glue.run_crawler(crawler)
        return self._athena.run_query(sql, output)

# Usage — one method call hides all subsystem complexity
facade = DataLakeFacade()
results = facade.ingest_and_query(
    data=b"...",
    bucket="my-lake",
    key="orders/2024/data.parquet",
    crawler="orders-crawler",
    sql="SELECT * FROM orders WHERE date = '2024-01-01'"
)
```

---

### 9. Proxy

**Intent:** Provide a surrogate or placeholder for another object to control access to it. Common uses: lazy initialization, caching, access control, logging.

```python
from abc import ABC, abstractmethod
from typing import List

class DatabaseQuery(ABC):
    @abstractmethod
    def execute(self, sql: str) -> List: ...

class RealDatabaseQuery(DatabaseQuery):
    def execute(self, sql: str) -> List:
        print(f"[DB] Executing: {sql}")
        return [{"id": 1}, {"id": 2}]

class CachingQueryProxy(DatabaseQuery):
    """Caching proxy — transparent to the client."""
    def __init__(self):
        self._real = RealDatabaseQuery()
        self._cache = {}

    def execute(self, sql: str) -> List:
        if sql not in self._cache:
            self._cache[sql] = self._real.execute(sql)
        else:
            print("[Cache] Returning cached result")
        return self._cache[sql]

class AuthQueryProxy(DatabaseQuery):
    """Access control proxy — validates permissions before delegating."""
    def __init__(self, user_role: str):
        self._real = RealDatabaseQuery()
        self._role = user_role

    def execute(self, sql: str) -> List:
        if self._role != "admin" and "DROP" in sql.upper():
            raise PermissionError(f"Role '{self._role}' cannot run DROP statements")
        return self._real.execute(sql)

# Usage
proxy = CachingQueryProxy()
proxy.execute("SELECT * FROM orders")
proxy.execute("SELECT * FROM orders")  # served from cache
```

**vs Decorator:** Both wrap an object. Proxy *controls access* (gating, caching, auth). Decorator *adds behavior* (enhancement, enrichment). The distinction is intent.

---

### 10. Command

**Intent:** Encapsulate a request as an object. Enables queuing, logging, undo/redo, and parameterizing clients with different operations.

```python
from abc import ABC, abstractmethod
from typing import List

class Command(ABC):
    @abstractmethod
    def execute(self): ...

    @abstractmethod
    def undo(self): ...

class AddRecordCommand(Command):
    def __init__(self, store: List, record: dict):
        self._store = store
        self._record = record

    def execute(self):
        self._store.append(self._record)
        print(f"[Add] {self._record}")

    def undo(self):
        self._store.remove(self._record)
        print(f"[Undo Add] {self._record}")

class DeleteRecordCommand(Command):
    def __init__(self, store: List, record_id: str):
        self._store = store
        self._record_id = record_id
        self._deleted = None

    def execute(self):
        self._deleted = next((r for r in self._store if r["id"] == self._record_id), None)
        if self._deleted:
            self._store.remove(self._deleted)
            print(f"[Delete] {self._deleted}")

    def undo(self):
        if self._deleted:
            self._store.append(self._deleted)
            print(f"[Undo Delete] {self._deleted}")

class CommandHistory:
    """Invoker — executes commands and maintains history for undo."""
    def __init__(self):
        self._history: List[Command] = []

    def execute(self, cmd: Command):
        cmd.execute()
        self._history.append(cmd)

    def undo_last(self):
        if self._history:
            self._history.pop().undo()

# Usage
store = []
history = CommandHistory()
history.execute(AddRecordCommand(store, {"id": "1", "name": "Alice"}))
history.execute(AddRecordCommand(store, {"id": "2", "name": "Bob"}))
history.execute(DeleteRecordCommand(store, "1"))
print(f"Store: {store}")
history.undo_last()  # restores Alice
print(f"After undo: {store}")
```

**Data engineering relevance:** Airflow operators are Commands — each encapsulates a unit of work that can be retried, queued, or skipped independently.

---

### 11. Template Method

**Intent:** Define the skeleton of an algorithm in a base class, deferring specific steps to subclasses. The overall structure stays fixed; subclasses fill in the details.

```python
from abc import ABC, abstractmethod
from typing import List

class ETLPipeline(ABC):
    """Template Method — run() skeleton is fixed, steps are overridden."""

    def run(self):
        print(f"[{self.__class__.__name__}] Starting pipeline")
        raw = self.extract()
        validated = self.validate(raw)
        transformed = self.transform(validated)
        self.load(transformed)
        self.notify_success()
        print(f"[{self.__class__.__name__}] Pipeline complete")

    @abstractmethod
    def extract(self) -> List: ...

    @abstractmethod
    def transform(self, data: List) -> List: ...

    @abstractmethod
    def load(self, data: List): ...

    def validate(self, data: List) -> List:
        """Hook — optional override with sensible default."""
        return [row for row in data if row is not None]

    def notify_success(self):
        """Hook — optional override."""
        print("  Pipeline completed successfully")

class S3ToRedshiftPipeline(ETLPipeline):
    def extract(self) -> List:
        print("  Extracting from S3")
        return ["row1", "row2", None, "row3"]

    def transform(self, data: List) -> List:
        return [d.upper() for d in data]

    def load(self, data: List):
        print(f"  Loading to Redshift: {data}")

class KafkaToIcebergPipeline(ETLPipeline):
    def extract(self) -> List:
        print("  Consuming from Kafka topic")
        return ["event1", "event2"]

    def transform(self, data: List) -> List:
        return [{"event": d, "processed": True} for d in data]

    def load(self, data: List):
        print(f"  Writing to Iceberg table: {data}")

    def notify_success(self):
        print("  Sending Slack notification: pipeline done")

S3ToRedshiftPipeline().run()
print()
KafkaToIcebergPipeline().run()
```

**vs Strategy:** Template Method uses *inheritance* to vary steps (compile-time). Strategy uses *composition* to swap the whole algorithm (runtime). Prefer Strategy when the algorithm skeleton itself varies or you need runtime flexibility.

---

### 12. State

**Intent:** Allow an object to alter its behavior when its internal state changes. The object appears to change its class.

```python
from abc import ABC, abstractmethod

class OrderState(ABC):
    @abstractmethod
    def process(self, order: "Order"): ...

    @abstractmethod
    def cancel(self, order: "Order"): ...

    @abstractmethod
    def ship(self, order: "Order"): ...

class PendingState(OrderState):
    def process(self, order):
        print("[Pending] -> Processing")
        order.state = ProcessingState()

    def cancel(self, order):
        print("[Pending] -> Cancelled")
        order.state = CancelledState()

    def ship(self, order):
        print("[Pending] Cannot ship — order not yet processed")

class ProcessingState(OrderState):
    def process(self, order):
        print("[Processing] Already in progress")

    def cancel(self, order):
        print("[Processing] Cannot cancel — payment already captured")

    def ship(self, order):
        print("[Processing] -> Shipped")
        order.state = ShippedState()

class ShippedState(OrderState):
    def process(self, order): print("[Shipped] Already shipped")
    def cancel(self, order):  print("[Shipped] Cannot cancel — already shipped")
    def ship(self, order):    print("[Shipped] Already shipped")

class CancelledState(OrderState):
    def process(self, order): print("[Cancelled] Cannot process")
    def cancel(self, order):  print("[Cancelled] Already cancelled")
    def ship(self, order):    print("[Cancelled] Cannot ship")

class Order:
    def __init__(self, order_id: str):
        self.id = order_id
        self.state: OrderState = PendingState()

    def process(self): self.state.process(self)
    def cancel(self):  self.state.cancel(self)
    def ship(self):    self.state.ship(self)

# Usage
order = Order("ORD-001")
order.process()  # Pending -> Processing
order.ship()     # Processing -> Shipped
order.cancel()   # Cannot cancel — already shipped
```

**vs Strategy:** State *manages its own transitions* — the object decides when to switch. Strategy is switched *externally* by the client and does not know about other strategies.

---

## Tier 3 — Architectural Patterns (Senior-Level)

These patterns operate at the *system design* level. Senior/staff interviews expect you to discuss *why* you would choose them, the trade-offs, and when to avoid them.

---

### 1. Repository Pattern

**Intent:** Abstract the data access layer behind a clean interface. Business logic never needs to know whether data comes from Postgres, Delta Lake, S3, or an in-memory store.

```python
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import List, Optional

@dataclass
class Order:
    id: str
    customer_id: str
    amount: float
    status: str

# Repository interface — business logic depends on this abstraction only
class OrderRepository(ABC):
    @abstractmethod
    def find_by_id(self, order_id: str) -> Optional[Order]: ...

    @abstractmethod
    def find_by_customer(self, customer_id: str) -> List[Order]: ...

    @abstractmethod
    def save(self, order: Order) -> None: ...

# Production — Postgres
class PostgresOrderRepository(OrderRepository):
    def __init__(self, connection):
        self._conn = connection

    def find_by_id(self, order_id: str) -> Optional[Order]:
        print(f"[Postgres] SELECT * FROM orders WHERE id = '{order_id}'")
        return Order(order_id, "cust-1", 99.99, "pending")

    def find_by_customer(self, customer_id: str) -> List[Order]:
        print(f"[Postgres] SELECT * FROM orders WHERE customer_id = '{customer_id}'")
        return []

    def save(self, order: Order) -> None:
        print(f"[Postgres] INSERT/UPDATE order {order.id}")

# Data engineering — Delta Lake / S3
class DeltaLakeOrderRepository(OrderRepository):
    def __init__(self, spark_session, table_path: str):
        self._spark = spark_session
        self._path = table_path

    def find_by_id(self, order_id: str) -> Optional[Order]:
        # df = self._spark.read.format("delta").load(self._path)
        # row = df.filter(f"id = '{order_id}'").first()
        print(f"[Delta] Reading order {order_id} from {self._path}")
        return Order(order_id, "cust-1", 99.99, "completed")

    def find_by_customer(self, customer_id: str) -> List[Order]:
        print(f"[Delta] Scanning orders for customer {customer_id}")
        return []

    def save(self, order: Order) -> None:
        print(f"[Delta] Writing order {order.id} to {self._path}")

# In-memory — for unit tests, no infrastructure needed
class InMemoryOrderRepository(OrderRepository):
    def __init__(self):
        self._store = {}

    def find_by_id(self, order_id: str) -> Optional[Order]:
        return self._store.get(order_id)

    def find_by_customer(self, customer_id: str) -> List[Order]:
        return [o for o in self._store.values() if o.customer_id == customer_id]

    def save(self, order: Order) -> None:
        self._store[order.id] = order

# Business logic is completely decoupled from storage
class OrderService:
    def __init__(self, repo: OrderRepository):
        self._repo = repo

    def get_customer_orders(self, customer_id: str) -> List[Order]:
        return self._repo.find_by_customer(customer_id)

    def place_order(self, order: Order) -> None:
        order.status = "pending"
        self._repo.save(order)

# Swap implementations without touching OrderService
test_service = OrderService(InMemoryOrderRepository())
test_service.place_order(Order("ORD-1", "CUST-1", 49.99, "new"))

# prod_service = OrderService(PostgresOrderRepository(connection=db_conn))
# de_service   = OrderService(DeltaLakeOrderRepository(spark, "s3://lake/orders"))
```

**Interview angle:** "How does Repository support testability?" → `InMemoryOrderRepository` lets you unit test all business logic without spinning up a database or Spark cluster.

**Data engineering relevance:** Separating Delta Lake / Iceberg read logic behind a Repository means swapping storage formats (Parquet → Delta → Iceberg) does not touch pipeline business logic. Backfill testing becomes trivial — swap in an in-memory repo with fixture data.

---

### 2. CQRS (Command Query Responsibility Segregation)

**Intent:** Separate the *write model* (Commands — change state) from the *read model* (Queries — return data). Each side can be independently optimized, scaled, and evolved.

```python
from dataclasses import dataclass, field
from typing import List, Dict, Optional
from datetime import datetime

# Commands — intent to change state
@dataclass
class PlaceOrderCommand:
    order_id: str
    customer_id: str
    items: List[dict]
    total: float

@dataclass
class CancelOrderCommand:
    order_id: str
    reason: str

# Domain Events — facts about what happened
@dataclass
class OrderPlacedEvent:
    order_id: str
    customer_id: str
    total: float
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())

@dataclass
class OrderCancelledEvent:
    order_id: str
    reason: str
    timestamp: str = field(default_factory=lambda: datetime.utcnow().isoformat())

# Write side — handles commands, emits events
class OrderCommandHandler:
    def __init__(self, event_store: list):
        self._event_store = event_store  # in production: Kafka topic

    def handle_place_order(self, cmd: PlaceOrderCommand):
        if cmd.total <= 0:
            raise ValueError("Order total must be positive")
        self._event_store.append(
            OrderPlacedEvent(cmd.order_id, cmd.customer_id, cmd.total)
        )
        print(f"[Write] Order {cmd.order_id} placed — event emitted")

    def handle_cancel_order(self, cmd: CancelOrderCommand):
        self._event_store.append(
            OrderCancelledEvent(cmd.order_id, cmd.reason)
        )
        print(f"[Write] Order {cmd.order_id} cancelled — event emitted")

# Read model — denormalized, optimized for queries
@dataclass
class OrderSummaryView:
    order_id: str
    customer_id: str
    total: float
    status: str
    last_updated: str

# Read side — projects events into the read model
class OrderQueryHandler:
    def __init__(self):
        # In production: Redshift, Redis, Elasticsearch, or a reporting DB
        self._read_model: Dict[str, OrderSummaryView] = {}

    def project_event(self, event):
        """Called by your Kafka consumer — keeps read model up to date."""
        if isinstance(event, OrderPlacedEvent):
            self._read_model[event.order_id] = OrderSummaryView(
                event.order_id, event.customer_id,
                event.total, "placed", event.timestamp
            )
        elif isinstance(event, OrderCancelledEvent):
            if event.order_id in self._read_model:
                view = self._read_model[event.order_id]
                view.status = "cancelled"
                view.last_updated = event.timestamp

    def get_order(self, order_id: str) -> Optional[OrderSummaryView]:
        return self._read_model.get(order_id)

    def get_orders_by_customer(self, customer_id: str) -> List[OrderSummaryView]:
        return [o for o in self._read_model.values() if o.customer_id == customer_id]

# Wiring it together
event_store = []
command_handler = OrderCommandHandler(event_store)
query_handler = OrderQueryHandler()

# Write
command_handler.handle_place_order(PlaceOrderCommand("ORD-1", "CUST-1", [], 149.99))
command_handler.handle_place_order(PlaceOrderCommand("ORD-2", "CUST-1", [], 79.00))
command_handler.handle_cancel_order(CancelOrderCommand("ORD-2", "Customer request"))

# Project events into read model (in production: Kafka consumer loop)
for event in event_store:
    query_handler.project_event(event)

# Query
print(query_handler.get_order("ORD-1"))
print(query_handler.get_orders_by_customer("CUST-1"))
```

**Data engineering relevance:** CQRS is the formal name for the architecture behind most CDC pipelines. Your operational DB is the write side. Kafka carries the events. Redshift/BigQuery/Iceberg is the read-optimized model. You have been building CQRS without calling it that.

**Interview angle:** "When would you NOT use CQRS?" → Significant operational complexity. Only justified when read/write loads are dramatically different, when you need a full audit trail, or when read and write schemas genuinely diverge. Overkill for simple CRUD services.

**Eventual consistency caveat:** The read model lags behind the write model. Your system must tolerate this unless you add synchronous projection — which eliminates the scaling benefit.

---

### 3. Saga Pattern

**Intent:** Manage long-running distributed transactions across multiple services using a sequence of local transactions. If any step fails, compensating transactions undo prior steps. Replaces distributed 2-phase commit with eventual consistency.

```python
from dataclasses import dataclass
from typing import List, Callable

@dataclass
class SagaStep:
    name: str
    action: Callable        # forward transaction
    compensation: Callable  # rollback / undo action

class SagaOrchestrator:
    """
    Orchestration Saga — a central coordinator drives the full flow.
    Alternative: Choreography Saga — each service reacts to events independently.
    See comparison table below.
    """
    def __init__(self, steps: List[SagaStep]):
        self._steps = steps
        self._completed: List[SagaStep] = []

    def execute(self, context: dict) -> bool:
        for step in self._steps:
            try:
                print(f"[Saga] Executing: {step.name}")
                step.action(context)
                self._completed.append(step)
            except Exception as e:
                print(f"[Saga] '{step.name}' failed: {e}. Starting compensation...")
                self._compensate(context)
                return False
        print("[Saga] All steps completed successfully")
        return True

    def _compensate(self, context: dict):
        for step in reversed(self._completed):
            try:
                print(f"[Saga] Compensating: {step.name}")
                step.compensation(context)
            except Exception as e:
                print(f"[Saga] Compensation failed for '{step.name}': {e} — needs manual intervention")

# Step implementations
def reserve_inventory(ctx):
    print(f"  Reserving {ctx['quantity']} units of '{ctx['item']}'")
    ctx['inventory_reserved'] = True

def compensate_inventory(ctx):
    print(f"  Releasing reserved inventory for '{ctx['item']}'")
    ctx['inventory_reserved'] = False

def charge_payment(ctx):
    print(f"  Charging ${ctx['amount']} to card {ctx['card']}")
    if ctx.get('simulate_payment_failure'):
        raise Exception("Card declined")
    ctx['payment_charged'] = True

def compensate_payment(ctx):
    print(f"  Refunding ${ctx['amount']} to card {ctx['card']}")

def send_confirmation(ctx):
    print(f"  Sending confirmation to {ctx['email']}")
    ctx['email_sent'] = True

def compensate_confirmation(ctx):
    print(f"  Sending cancellation email to {ctx['email']}")

# Happy path
saga = SagaOrchestrator([
    SagaStep("Reserve Inventory", reserve_inventory, compensate_inventory),
    SagaStep("Charge Payment",    charge_payment,    compensate_payment),
    SagaStep("Send Confirmation", send_confirmation, compensate_confirmation),
])
context = {
    "item": "widget", "quantity": 2, "amount": 49.99,
    "card": "****1234", "email": "user@example.com"
}
saga.execute(context)

# Failure scenario — payment fails, inventory is automatically released
print("\n--- Payment failure scenario ---")
saga2 = SagaOrchestrator([
    SagaStep("Reserve Inventory", reserve_inventory, compensate_inventory),
    SagaStep("Charge Payment",    charge_payment,    compensate_payment),
    SagaStep("Send Confirmation", send_confirmation, compensate_confirmation),
])
saga2.execute({**context, "simulate_payment_failure": True})
```

**Choreography vs Orchestration:**

| | Choreography | Orchestration |
|---|---|---|
| **Control** | Decentralized — each service reacts to events | Centralized — coordinator drives the flow |
| **Coupling** | Loose — services do not know each other | Tighter — coordinator knows all steps |
| **Visibility** | Hard to trace the full transaction | Easy — one place to see everything |
| **Failure handling** | Each service must know when/how to compensate | Coordinator handles compensation centrally |
| **Best for** | Simple flows, highly independent services | Complex flows, auditability requirements |

**Data engineering relevance:** Saga maps directly to multi-step pipeline recovery. If your Spark job writes to S3 (step 1), updates a Glue catalog (step 2), and notifies Kafka consumers (step 3) — and step 3 fails — you need compensation to roll back or retry idempotently. The outbox pattern is a building block for making Saga steps reliable.

**Interview angle:** "What is the difference between Saga and 2PC?" → 2PC is synchronous and holds distributed locks across services — it does not scale and creates tight coupling. Saga uses eventual consistency and compensating transactions instead of distributed locks. Saga is the microservices answer to distributed transactions.

---

## Key Comparisons Cheat Sheet

| Question | Answer |
|----------|--------|
| **Factory vs Builder** | Factory: select a type. Builder: construct a complex object step-by-step with end-validation |
| **Factory vs Abstract Factory** | Factory: one product. Abstract Factory: a family of related products |
| **Adapter vs Facade** | Adapter: translate one interface to another (structural mismatch). Facade: simplify many interfaces behind one (complexity mismatch) |
| **Strategy vs State** | Strategy: client swaps algorithm externally. State: object transitions itself internally |
| **Strategy vs Template Method** | Strategy: swap whole algorithm (composition, runtime). Template Method: swap steps (inheritance, compile-time) |
| **Decorator vs Proxy** | Decorator: add behavior (enhancement). Proxy: control access (gating, caching, auth) |
| **Decorator vs Inheritance** | Decorator: runtime, per-instance. Inheritance: compile-time, all instances |
| **Observer vs Mediator** | Observer: direct notification from subject to listeners. Mediator: central hub routes all messages |
| **Repository vs DAO** | Repository: domain-oriented collection semantics. DAO: table/storage-oriented, closer to SQL |
| **CQRS vs CRUD** | CQRS: separate read/write models, scales independently. CRUD: one model, simpler but constrained |
| **Saga vs 2PC** | Saga: eventual consistency + compensating transactions, scalable. 2PC: distributed locks, synchronous, does not scale |

---

## Connecting the Three Tiers

A senior-level answer ties all three tiers together. Here is what that sounds like — grounded in real project experience:

```
"In our payment service, the write side (Command Handler) processes
PlaceOrderCommand and emits OrderPlacedEvent — that is CQRS.

The event is published to Kafka, and a Saga Orchestrator coordinates
inventory reservation, payment charging, and confirmation. If payment
fails, the orchestrator triggers compensation automatically.

Each service reads and writes through a Repository interface, so we
can swap from Postgres to Delta Lake for the analytics read model
without touching business logic.

The Observer pattern sits at the edges — Kafka consumers react to
events to update the read model and trigger downstream pipelines."
```

**GoF (Observer, Strategy, Template Method) + Architectural (CQRS + Saga + Repository) working together — that is what senior interviews are testing for.**

---

## 4-Week Study Schedule

| Week | Focus | Daily Practice | Goal |
|------|-------|----------------|------|
| **Week 1** | Tier 2 patterns 1–6: Singleton, Factory, Builder, Observer, Strategy, Decorator | Code each from scratch. Explain out loud in 60 sec: problem → solution → trade-off | Internalize the 6 most-asked patterns |
| **Week 2** | Tier 2 patterns 7–12: Adapter, Facade, Proxy, Command, Template Method, State | Write one comparison per day (e.g., Strategy vs State, Proxy vs Decorator) | Master pattern comparisons — highest interview ROI |
| **Week 3** | Tier 3: Repository → CQRS → Saga | Map each to your own project code — payment system, ETL pipelines, CDC workflows | Connect architectural patterns to real experience |
| **Week 4** | Mock interview drills | 25-min timed sessions: parking lot, vending machine, payment system, ETL system design. Record yourself | Sound experienced, not textbook |

### Daily Practice Template (45–60 min/day)

1. **15 min** — Code the pattern from scratch without notes
2. **10 min** — Explain it out loud: problem, solution, trade-off, real example
3. **10 min** — Add one line to your personal cheat sheet: intent | structure | real use case | related patterns
4. **15 min** — Practice one comparison question or a mock system design prompt

---

*Design pattern definitions based on the Gang of Four (GoF) classification — Gamma, Helm, Johnson, Vlissides.*
