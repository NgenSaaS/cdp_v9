# Vector writer (E29)

A separate service, `vector-writer`, copies customer text from the platform into a vector database. It reaches the platform only through its HTTP API with a read token; the platform does not depend on it, and it has its own container image (`apps/vector-writer/Dockerfile`).

What it does for each customer who has agreed to the purpose: reads the profile from the change feed (personal values already masked), runs it through your guardrails (allowlist, personal-data redaction, deny rules, size and language limits), turns the text into a vector with an embedding API, and writes it by customer id. A customer who withdraws consent, or whom a rule now blocks, has the vector removed. A customer who is erased or merged away leaves no event, so a sweep (hourly by default) removes any vector whose customer the platform no longer lists.

```yaml
platform:
  url: https://cdp.example.com
  token: secret://env/PLATFORM_TOKEN      # a token that may read
  workspace: acme
embedding:
  provider: openai_compatible             # or cohere, or provided (vectors arrive with records; not for the feed)
  url: https://api.openai.com/v1/embeddings
  model: text-embedding-3-small
  api_key: secret://env/OPENAI_API_KEY
  dimensions: 1536
guard:
  text_fields: [bio, interests]           # only these make the text
  metadata_fields: [city]                 # only these are stored beside the vector
  deny_terms: [internal only]
  pii: redact                             # redact | block | off
budget:
  daily_tokens: 5000000
  daily_requests: 20000
target:
  kind: pgvector
  url: secret://env/PGVECTOR_URL
  table: customer_vectors
sync:
  purpose: personalisation
  checkpoint: /var/lib/vector-writer/checkpoint.json   # keep on a volume
```

Check a file with `vector-writer check --config file.yaml`; run with `vector-writer run`. `/healthz`, `/readyz` and `/metrics` are served on `listen` (default 127.0.0.1:9120).

Things to know:

- Setting `guard.dry_run: true` reads, checks and counts but writes nothing and does not move the checkpoint.
- Embedding usage is capped per UTC day and the provider is protected by a circuit breaker; token counts are estimates, so the caps are a safety net on cost, not an invoice.
- Personal-data detection is pattern based (email, phone, card, SSN, IBAN, IPv4). It does not find names or free-form addresses, so choose `text_fields` with that in mind.
- Erasure reaches the vectors at the next sweep, not at once. Lower `sync.sweep_interval_seconds` (minimum 60) if that matters.
- Only profiles are copied today. Customer events from the platform feed, and databases other than pgvector, Qdrant, Elasticsearch, OpenSearch, Weaviate, Milvus, Redis, Chroma and MongoDB Atlas, are on the plan.

Qdrant instead of pgvector:

```yaml
target:
  kind: qdrant
  url: https://xyz.cloud.qdrant.io:6333
  api_key: secret://env/QDRANT_API_KEY
  collection: customers
  distance: cosine          # cosine | l2 | inner_product
```

Elasticsearch or OpenSearch:

```yaml
target:
  kind: elastic
  flavor: elasticsearch     # or opensearch
  url: https://search.example.com:9200
  api_key: secret://env/ES_API_KEY      # or username + password: secret://...
  index: customers
  distance: cosine
  # tls_ca_file: /etc/ssl/private-ca.pem   # for a private CA
```

Weaviate (the class name starts with a capital letter; Weaviate cannot tell the size of an empty class, so a wrong size is refused only once the class holds an object):

```yaml
target:
  kind: weaviate
  url: https://my-cluster.weaviate.network
  api_key: secret://env/WEAVIATE_API_KEY
  class: Customers
```

Milvus or Zilliz Cloud (Milvus 2.4 or later; customer ids up to 1024 bytes):

```yaml
target:
  kind: milvus
  url: https://in03-xxxx.api.gcp-us-west1.zillizcloud.com
  token: secret://env/MILVUS_TOKEN
  collection: customers
```

Redis with the search module (Redis Stack, Redis 8 or Redis Cloud):

```yaml
target:
  kind: redis
  host: my-db.redis.cloud.example.com
  port: 6380
  password: secret://env/REDIS_PASSWORD
  index: customers
```

Chroma 1.0 or later, or Chroma Cloud (Chroma fixes the vector size when the first vector arrives, so an empty collection cannot refuse a wrong size):

```yaml
target:
  kind: chroma
  url: https://api.trychroma.com
  token: secret://env/CHROMA_API_KEY
  tenant: my-tenant-id
  database: customers
  collection: customers
```

## Reading a Kafka topic instead of the platform feed

A pipeline's output topic can feed the same guardrails, embedding and write path. Name `kafka` in the `sync` section instead of `purpose` (a sync reads one or the other):

```yaml
sync:
  checkpoint: /var/lib/vector-writer/checkpoint.json
  page_size: 200
  kafka:
    brokers: [kafka-1.internal:9093, kafka-2.internal:9093]
    topic: customers.out
    start: earliest            # or latest, for messages written from now on
    sasl:
      mechanism: scram-sha-512
      username: vector-writer
      password: secret://env/KAFKA_PASSWORD
    # tls: true is the default for brokers that are not on this machine; tls_ca_file names a private CA
    # id_field: id            # used when the message has no key
```

- Each message is a JSON object: the customer's fields. The customer id is the message key, or the `id_field` of the value when the key is empty.
- A message with no value (a tombstone) or `"deleted": true` removes that customer's vector.
- A message that is not JSON or has no id is counted and skipped; its content is never logged.
- The place to resume from is one offset per partition in the checkpoint file, saved after each batch is written. After a restart only new messages are read.
- The platform's consent and erasure do not reach a topic. The pipeline that writes the topic applies them, and removal is by tombstone. The hourly erasure sweep does nothing for a topic.
- If the topic's retention deleted messages before they were read, the run stops with a message that says so rather than skipping them silently. Delete the `offsets` entry in the checkpoint to accept the loss.

MongoDB Atlas (the connection string holds the password, so it is a secret reference; the vector index is built in the background, so a search can trail a write by a few seconds; tested against Atlas Local, not yet the hosted service; the container image has MongoDB support, a build from source needs `--features mongodb`):

```yaml
target:
  kind: mongodb
  uri: secret://env/MONGODB_URI
  database: cdp
  collection: customers
  index: cdp_vector
```
