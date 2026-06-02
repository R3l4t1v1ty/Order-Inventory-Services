# Order-API + Inventory-Service

Two independent Python services communicating over Kafka.

- **order-api** - FastAPI service. `POST /orders` validates the request,
  publishes an `OrderCreated` event, and returns `202 Accepted`.
- **inventory-service** - kafka consumer service. Reads `OrderCreated`, attempts
  to reserve stock from an in-memory inventory, and logs the result
  (`RESERVED` / `REJECTED`).
- **kafka** - single-node broker in KRaft.

## Design

### Order-API
- shared contains kafka event models important for both services
- order-api receives orders and gives them to kafka producer
- kafka producer writes every order to his kafka topic
- each order is delivered at least once, if duplicates happen, they are handled by the inventory-service

### Inventory-Service

- kafka consumer reads orders from kafka
- checks if order is readable, if not it goes to dead-letter publisher who publishes it to kafka with details
- checks for duplicates/conflicts and logs it and discards those orders
- then decided if order can be reserved or not, updates deduplication hashmap and gives the result to the another kafka publisher to put the result in the appropriate kafka topic.
- transient failures are retried with bounded exponential backoff and if it fails multiple times, its sent to dlp, same as if its not readable

### Notes

- inventory and deduplication hashmap are in-memory, their states are wiped on restart

## Run it

Requires Docker (or Podman) with Compose.

```bash
docker compose up --build
```

Wait for Kafka to report healthy, then in another terminal:

```bash
# enough stock -> RESERVED
curl -s -X POST localhost:8000/orders \
  -H 'content-type: application/json' \
  -d '{"order_id":"1","item_id":"item-1","quantity":2}'

# not enough stock -> REJECTED 
curl -s -X POST localhost:8000/orders \
  -H 'content-type: application/json' \
  -d '{"order_id":"2","item_id":"item-3","quantity":1}'
```

Watch the inventory service decide:

```bash
docker compose logs -f inventory-service
```

Health check: `curl localhost:8000/health`. 



Each decided order also produces an outcome on `orders.results`:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.results \
  --from-beginning --property print.headers=true
```

To see dead-lettering, publish a malformed message and watch it land in
`orders.created.DLT`:

```bash
# produce a junk message onto the orders topic
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic orders.created <<< 'not-json'

# read the dead-letter topic (headers carry dlt.reason etc.)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders.created.DLT \
  --from-beginning --property print.headers=true
```

