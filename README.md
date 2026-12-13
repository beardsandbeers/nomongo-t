# NoMongo-T

NoMongo-T is a standalone full-text and vector search server built from **mongot** and
**Apache Lucene**. Your application creates indexes, pushes BSON documents into them, and
runs searches over gRPC. A MongoDB server is not required.

Use it for keyword search with mongot's mappings and analyzers, vector similarity search with
your own embeddings, or both. Indexes persist on disk. Clients are available for
[Python, Rust, Java, and TypeScript](clients/README.md).

Version 0.15.0 lets a computed field branch on an indexed string. For example,
`{ $eq: ["$country", "US"] }` uses the `token` mapping's normalizer and works with
`storedSource: false`. See the [example](docs/computed-search-fields.md#branch-on-an-indexed-string)
and [upgrade notes](docs/releases/standalone-0.15.0.md).

Version 0.14.0 adds query-scoped computed fields for filtering and sorting, raw BSON mapping
export, and fixes for numeric sorting, facets, pagination, and catalog recovery. See the
[computed fields guide](docs/computed-search-fields.md) and
[release notes](docs/releases/standalone-0.14.0.md) for examples and upgrade guidance.

Version 0.13.0 adds bounded, spill-capable traversal for open-ended vector searches.
Paged results and vector counts use the same pinned reader, including for sparse vector fields
with a wide `$in` filter. [Deep vector streaming](docs/deep-vector-streaming-design.md)

Version 0.12.0 adds filtered vector search with resumable cursors. Set `stream: true` and omit
`limit` to continue searching across pages, or use `stream: "auto"` with a limit to choose the
search strategy per segment. Later pages of an open-ended cursor can contain higher-scoring hits.
[Streaming options and cursor behavior](docs/streaming-filtered-hnsw-design.md)

Version 0.11.1 adds vector fields in Search type sets and fixes search pagination, stopword
handling, and numeric facets.

Version 0.11.0 includes the direct-read cursor fixes from 0.10.0 and adds
heap-based join memory limits and adaptive ordinal joins. See the
[join guide](docs/join-design-guide.md#limits-and-errors) for configuration.

Version 0.10.0 adds direct gRPC reads of replicated indexes, standalone SearchMeta,
schema-preserving index updates, and expanded join and explain support. See the
[release notes](docs/releases/standalone-0.10.0.md) for upgrade and rollback guidance.

Version 0.9.0 adds exact integer joins using existing numeric columns, joins across mixed
string/ObjectId/integer ID fields, and cancellation checks during numeric scans. See the
[release notes](docs/releases/standalone-0.9.0.md) for mappings, upgrade guidance, and validation.

Version 0.8.0 adds automatic standalone/dual startup, native ObjectId joins, query explain,
and an official-image replacement regression test. The `community-0.8.0` Docker tag matches
the official mongot image's configuration path and runtime user.

Version 0.7.0 enables concurrent gRPC ingestion batches and defaults writes to `INDEXED`.
Background reader refresh and commits default to one second; request `VISIBLE` for read-after-write
searches or `COMMITTED` for durability. Each batch still targets one index. Upgrade clients along
with the server so explicit `VISIBLE` is transmitted correctly.

Cross-index joins and self-joins are available as search filters. Join keys can be strings explicitly
indexed as `token`, native BSON ObjectIds indexed as `objectId`, or BSON int32/int64 values indexed
as integer-only `number` fields, including explicitly mapped `_id` fields. Mixed mappings join
all shared types in the same collection without converting keys across types. Integer joins are available
from server 0.9.0; see the [mapping requirements](docs/join-design-guide.md#integer-join-keys).

## Additions to upstream mongot

This fork adds the following capabilities to [MongoDB's mongot](https://github.com/mongodb/mongot).
Full-text search, vector search, mappings, and analyzers build on the upstream engine.

| Addition | What it enables |
| --- | --- |
| Dual ingestion | Configure `syncSource.replicaSet` to run MongoDB replication alongside direct gRPC writes into separate standalone indexes in one process. See [configuration](docs/coexistence-mode.md). |
| Standalone indexes | Run without MongoDB. Create independent named indexes and write BSON directly through gRPC `Upsert` and `Delete`. Each index owns its content and lifecycle. |
| Computed search fields | Use `computedFields` to filter and sort by values calculated for one query, such as available places (`capacity - reserved`). Read numbers and dates from `storedSource` or test indexed tokens with `$eq` and `$ne`. See the [computed search fields guide](docs/computed-search-fields.md). |
| Delete by query | `DeleteByQuery` exhausts matching roots in pinned readers, with parallel segment collection, native bulk deletes, dry runs, and no client-supplied document limit. See the [API guide](docs/standalone-mongot.md#delete-by-query). |
| Inline `join` search predicate | Filter or exclude local documents using matching keys from another index or the same index, while retaining local relevance, sorting, counts, and facets. Eligible string and ObjectId joins retry with ordinal bitmaps when hash membership reaches a key or memory limit, including keys spread across segments. Memory admission scales with the JVM heap and is shared across both APIs. See [join examples](#join-searches-across-indexes), [strategy selection](docs/join-design-guide.md#adaptive-choice-during-join-preparation), and [memory limits](docs/join-design-guide.md#limits-and-errors). |
| Coupled joins through MongoDB | Source builds support inline joins in `$search` and `$searchMeta` over replicated indexes in the same database and non-sharded mongot deployment. See [syntax, limits, and the authorization caveat](docs/coupled-joins.md). |
| Public gRPC API and four clients | Manage indexes, ingest documents, search, and page results from Python, Rust, Java, and TypeScript, with TLS and bearer tokens restricted by role and index. See the [client guide](clients/README.md). |
| Concurrent gRPC ingestion | Apply batches concurrently to the same or different indexes. Writes default to `INDEXED`; background reader refresh and commits default to one second. Request `VISIBLE` or `COMMITTED` when needed. See [write behavior](#write-behavior-and-persistence). |
| BSON path aliases | A query for `a.b` can read both a literal key and a nested value. Static replay preserves their spellings, phrase support and empty highlight results. Integer joins use lossless keys, and mixed numeric sorting and facets retain BSON precision. Numeric, date, and string facets count eligible values from both spellings once per document and bucket. Highlights share one character budget per path. `moreLikeThis` selects terms across the index's local partitions, including inside a Search vector filter. See [BSON path behavior and upgrade notes](docs/standalone-mongot.md#bson-path-aliases). |
| Vector fields in Search type sets | Dynamically index BSON vector fields with optional per-path dimension inference and configurable quantization. Literal and nested keys such as `"a.b"` and `{"a":{"b":1}}` share a query path and retain their BSON spellings on mapping export. Explicit `vector` and legacy `knnVector` declarations that share a path must use the same effective vector specification. See [vector type sets](docs/standalone-mongot.md#vector-fields-in-search-type-sets). |
| Dynamic mapping export | `GetIndexMappings` combines configured fields and observed dynamic types into reusable static mappings. See the [mapping example](clients/README.md#export-a-dynamic-mapping). |
| Index and field diagnostics | `GetIndexStats` and `GetIndexFieldStats` expose document counts, storage averages, and storage/memory attribution, including shared and unknown costs. See the [statistics examples](clients/README.md#index-and-field-statistics). |
| Standalone query explain | Request Lucene query plans and execution traces through `Search` and `VectorSearch`, including per-partition local plans for joins and cumulative statistics across `GetMore` batches. This exposes the upstream explain engine over the standalone API. See [query tracing](clients/README.md#explain-and-trace-queries). |
| Lucene query rendering in explain | This fork adds `luceneQuery.analyzed` and `luceneQuery.rewritten` to the shared explain engine, exposing compiled terms, phrase/Boolean structure, and Lucene rewrites at every verbosity. Planner/execution history retains at most ten distinct renderings. Available through standalone and MongoDB-backed explain; see [query tracing](clients/README.md#explain-and-trace-queries) for scope and output format. |
| Join execution diagnostics | Explain inline joins with foreign-key preparation timings, key and memory budgets, per-partition strategy choices, sampled estimates, and probe-to-postings fallback counters. Counters accumulate across cursor batches. See [join explain](docs/join-design-guide.md#join-explain). |

MongoDB supports aggregation joins through `$lookup`. This fork's `join` runs inside a mongot
search expression and returns matching local documents without attaching foreign documents.
Standalone queries use `from: "index_name"`. Source builds also support coupled queries through
mongod with `from: {collection: "accounts", index: "default"}`; `index` defaults to `"default"`.
**Coupled joins do not enforce the caller's permissions on the foreign collection.** See the
[coupled join guide](docs/coupled-joins.md) and [authorization follow-up](https://github.com/beardsandbeers/nomongo-t/issues/3).
The standalone instructions below cover the direct gRPC deployment.

Both ingestion paths can run in one process. Startup follows the configuration: without
`syncSource`, mongot runs standalone; with `syncSource.replicaSet`, it starts MongoDB replication
and the standalone gRPC services on the same listener. No mode selector or enablement flag is
needed. Each index retains one ingestion owner. See [dual ingestion](docs/coexistence-mode.md)
for configuration, authorization, and recovery behavior. The
[standard Docker compatibility test](docs/coexistence-mode.md#standard-docker-replacement-regression)
starts official mongot first and then swaps in our image with the same config and data.

For example, `client.delete_by_query(api.DeleteByQueryRequest(index_id=index.index_id,
search_query_bson=encode_bson({"text": {"path": "title", "query": "coffee"}})))` deletes matching
documents from one search index. It requires query and write access. Each collector keeps one
bounded ID batch and submits native bulk deletes through the existing ingestion lifecycle.
Successful completion exhausts the pinned readers; documents added after a reader was pinned
may survive normally. RPC deadlines still apply. Scan failures stop peer collectors cooperatively
and drain running work before releasing readers; earlier delete batches can remain applied.

For query tracing, set `explain_verbosity` on the ordinary query request and decode the returned
`explain_bson`:

```python
response = client.search(api.QueryRequest(
    index_id=index.index_id,
    query_bson=encode_bson({"text": {"path": "title", "query": "coffee"}}),
    explain_verbosity=api.EXPLAIN_VERBOSITY_EXECUTION_STATS,
))
print(decode_bson(response.explain_bson))
```

Use `EXPLAIN_VERBOSITY_QUERY_PLANNER` for a plan without returned hits or a live cursor.
Execution tracing returns hits normally; drain `GetMore` for statistics covering all consumed
results. Regenerate/build the clients together with a server containing this API addition.
See the [explain guide](clients/README.md#explain-and-trace-queries) for levels and limitations.

## Quick start

You need Docker. The image includes Java 21 and the native libraries. The published `0.15.0`
image targets Linux amd64. ARM hosts need amd64 emulation and the `--platform linux/amd64`
option.

```sh
docker run --detach --name nomongo-t \
  --publish 127.0.0.1:27029:27029 \
  --memory 4g \
  --volume nomongo-t-data:/var/lib/mongot \
  mybyte/nomongo-t:0.15.0
```

The API listens at **localhost:27029 over gRPC with TLS**. On first startup, the container
generates a certificate and an admin bearer token. Both credentials and index data persist in
the named volume.

Check readiness; retry after a few seconds if startup is still in progress:

```sh
docker exec nomongo-t mongotctl health
```

A ready server prints `SERVING`. To inspect its indexes or startup logs:

```sh
docker exec nomongo-t mongotctl status
docker logs --tail 50 nomongo-t
```

### Connect from Python

Copy the generated credentials to your machine and install the matching client:

```sh
mkdir -p .nomongo-t
docker cp nomongo-t:/var/lib/mongot/config/server.crt .nomongo-t/server.crt
docker cp nomongo-t:/var/lib/mongot/config/admin.token .nomongo-t/admin.token
chmod 600 .nomongo-t/admin.token

python3 -m venv .venv-nomongo-t
.venv-nomongo-t/bin/python -m pip install mongot-standalone-client==0.15.0
```

Save the following as `demo.py`, then run `.venv-nomongo-t/bin/python demo.py`. It creates a
text index, indexes two documents, searches for coffee, and demonstrates replacement and deletion.

```python
import time

from mongot_standalone import Client, api, decode_bson, encode_bson


def wait_ready(client, index_id):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        index = client.get_index(api.GetIndexRequest(index_id=index_id))
        if index.lifecycle_state == "READY":
            return
        if index.lifecycle_state == "FAILED":
            raise RuntimeError(index.failure_message or "Index initialization failed")
        time.sleep(0.1)
    raise TimeoutError("Index did not become ready")


with Client(
    "localhost:27029",
    ca_file=".nomongo-t/server.crt",
    token_file=".nomongo-t/admin.token",
) as client:
    index = client.create_index(api.CreateIndexRequest(
        name="articles",
        type=api.INDEX_TYPE_SEARCH,
        definition_bson=encode_bson({
            "mappings": {"dynamic": True},
            "storedSource": True,
        }),
    ))
    wait_ready(client, index.index_id)

    client.upsert_many(index.index_id, [
        {"_id": "coffee", "title": "Coffee brewing guide"},
        {"_id": "tea", "title": "Tea brewing guide"},
    ], concern="visible")

    response = client.search(api.QueryRequest(
        index_id=index.index_id,
        query_bson=encode_bson({
            "text": {"path": "title", "query": "coffee"},
            "returnStoredSource": True,
        }),
    ))
    hits = decode_bson(response.batch_bson)["results"]
    print([hit["storedSource"] for hit in hits])
    # [{'_id': 'coffee', 'title': 'Coffee brewing guide'}]

    client.upsert(index.index_id, {"_id": "coffee", "title": "Espresso guide"})
    client.delete(index.index_id, "tea")
```

`storedSource: True` lets the query return document fields from Lucene. Each document needs an
`_id`. Upsert replaces the indexed document with the supplied fields, so include all the fields
you want to retain. Creating the same index name with an equivalent definition reuses its ID,
so you can rerun this example.

### Vector search

Append this to `demo.py` to try vector search. It reuses `wait_ready` from the text example.
The small vectors are illustrative; use embeddings from your model and set `numDimensions`
to their dimension count.

```python
with Client(
    "localhost:27029",
    ca_file=".nomongo-t/server.crt",
    token_file=".nomongo-t/admin.token",
) as client:
    index = client.create_index(api.CreateIndexRequest(
        name="article-vectors",
        type=api.INDEX_TYPE_VECTOR_SEARCH,
        definition_bson=encode_bson({
            "fields": [{
                "type": "vector",
                "path": "embedding",
                "numDimensions": 3,
                "similarity": "cosine",
            }],
        }),
    ))
    wait_ready(client, index.index_id)

    client.upsert_many(index.index_id, [
        {"_id": "coffee", "embedding": [1.0, 0.0, 0.0]},
        {"_id": "tea", "embedding": [0.0, 1.0, 0.0]},
    ], concern="visible")

    response = client.vector_search(api.QueryRequest(
        index_id=index.index_id,
        query_bson=encode_bson({
            "path": "embedding",
            "queryVector": [1.0, 0.0, 0.0],
            "exact": True,
            "limit": 2,
        }),
    ))
    print(decode_bson(response.batch_bson)["results"])
    # IDs and similarity scores, with "coffee" ranked first.
```

Each index receives its own writes. To search the same content with text and vector indexes,
submit the corresponding documents to each index. For larger result sets, use `GetMore` when
the query returns a nonzero cursor ID; see the [client guide](clients/README.md).

After indexing representative documents with dynamic mappings, use `GetIndexMappings` to export a
static mapping. It combines configured fields with observed dynamic types, including multiple types
for the same field, and preserves analyzers and other index options in a reusable definition.
See [the mapping export example](clients/README.md#export-a-dynamic-mapping).

### Join searches across indexes

Append this to `demo.py`. It creates accounts and contacts indexes, then searches for architects
whose account is in Berlin. The matching key is an explicit `accountKey` token in both indexes.

```python
with Client(
    "localhost:27029",
    ca_file=".nomongo-t/server.crt",
    token_file=".nomongo-t/admin.token",
) as client:
    accounts = client.create_index(api.CreateIndexRequest(
        name="accounts_search",
        type=api.INDEX_TYPE_SEARCH,
        definition_bson=encode_bson({
            "mappings": {"dynamic": False, "fields": {
                "accountKey": {"type": "token", "normalizer": "none"},
                "region": {"type": "token"},
            }},
        }),
    ))
    contacts = client.create_index(api.CreateIndexRequest(
        name="contacts_search",
        type=api.INDEX_TYPE_SEARCH,
        definition_bson=encode_bson({
            "mappings": {"dynamic": False, "fields": {
                "accountKey": {"type": "token", "normalizer": "none"},
                "title": {"type": "string"},
            }},
            "storedSource": True,
        }),
    ))
    wait_ready(client, accounts.index_id)
    wait_ready(client, contacts.index_id)
    client.upsert_many(accounts.index_id, [
        {"_id": "a1", "accountKey": "a1", "region": "Berlin"},
        {"_id": "a2", "accountKey": "a2", "region": "Paris"},
    ], concern="visible")
    client.upsert_many(contacts.index_id, [
        {"_id": "c1", "accountKey": "a1", "title": "Software Architect"},
        {"_id": "c2", "accountKey": "a2", "title": "Cloud Architect"},
    ], concern="visible")
    response = client.search(api.QueryRequest(
        index_id=contacts.index_id,
        query_bson=encode_bson({
            "compound": {
                "must": [{"text": {"path": "title", "query": "architect"}}],
                "filter": [{"join": {
                    "from": "accounts_search",
                    "localField": "accountKey",
                    "foreignField": "accountKey",
                    "operator": {"equals": {"path": "region", "value": "Berlin"}},
                }}],
            },
            "returnStoredSource": True,
        }),
    ))
    print([hit["storedSource"]["_id"]
           for hit in decode_bson(response.batch_bson)["results"]])
    # ['c1']
```

In the standalone API, `from` is an exact, case-sensitive index name. Omit it for a self-join,
for example employees whose manager works in Berlin, with `managerKey`, `employeeKey`, and
`office` mapped as tokens:

```json
{
  "compound": {
    "filter": [{"join": {
      "localField": "managerKey",
      "foreignField": "employeeKey",
      "operator": {"equals": {"path": "office", "value": "Berlin"}}
    }}]
  }
}
```

Move the `join` predicate to `compound.mustNot` to exclude documents with a matching foreign
record. Both join fields require matching indexed types: `token` with matching normalizers, or
`objectId`, or integer-only `number`. Arrays match on any shared indexed value. Foreign matches
do not duplicate local hits or change their scores. QUERY access is required to every
participating index.

For integer IDs, map `_id` on the foreign index and the reference on the local index with the
same numeric options, then use the existing `localField` / `foreignField` syntax:

```json
{"type": "number", "representation": "int64", "indexIntegers": true, "indexDoubles": false}
```

Integer joins compare BSON int32 and int64 by value across the full signed 64-bit range. Strings
and doubles do not match integer keys. Existing indexes with this mapping can be reused. When
adding a new join field, upsert the documents whose keys should be searchable.
See [integer join keys](docs/join-design-guide.md#integer-join-keys)
for examples and the distinction between join equality and upsert/delete identity. Collections with
mixed `_id` types can map both fields as `[{"type":"token"},{"type":"objectId"},
{"type":"number","representation":"int64","indexDoubles":false}]`; the same join predicate covers
all shared types. See [mixed ID types](docs/join-design-guide.md#mixed-id-types).

Paging retains the initial local snapshot and foreign membership. Dropping an index or
retiring its generation invalidates dependent cursors. Limits fail the whole query instead
of truncating membership. Nested joins, vector joins, and foreign-document enrichment are
outside this release. See the [join guide](docs/join-design-guide.md) for all requirements,
budgets, and the token-length caveat.

## Configure the container

Docker options control resource limits and networking. `JAVA_TOOL_OPTIONS` configures the JVM.
A YAML file configures the server's listener, authentication, indexing limits, and timing.

The examples below are alternative launch configurations. To change options on the quick-start
container, stop and remove the container, then recreate it with the same data volume:

```sh
docker stop --time 90 nomongo-t
docker rm nomongo-t
```

The `nomongo-t-data` volume keeps the indexes and generated credentials across container recreation.

### Give Java more heap

The image defaults to `-Xms128m -Xmx2g -XX:MaxDirectMemorySize=512m`. For an **8 GiB container
limit with a 4 GiB maximum Java heap**:

```sh
docker run --detach --name nomongo-t \
  --publish 127.0.0.1:27029:27029 \
  --memory 8g \
  --env JAVA_TOOL_OPTIONS="-Xms512m -Xmx4g -XX:MaxDirectMemorySize=512m" \
  --volume nomongo-t-data:/var/lib/mongot \
  mybyte/nomongo-t:0.15.0
```

`--memory` limits the entire container; `-Xmx` limits only the Java heap. Leave space outside the
heap for direct buffers, native code, thread stacks, and Lucene's memory-mapped files and page
cache. Setting `JAVA_TOOL_OPTIONS` replaces the image's complete default value.

The bundled `mongotctl` uses its own small heap, so health checks do not inherit the service's
larger heap setting.

### Use your own certificates, keys, and token

Prepare a directory containing your server certificate chain, its matching **unencrypted
PKCS#8 PEM private key**, the CA certificate trusted by clients, and a configuration file:

```text
nomongo-config/
  standalone.yaml
  server.crt       # server certificate, followed by any intermediate certificates
  server.key       # private key matching server.crt
  ca.crt           # trusted CA certificate or CA bundle
  admin.token
```

Generate an admin token:

```sh
mkdir -p nomongo-config
openssl rand -hex 32 > nomongo-config/admin.token
```

Put this in `nomongo-config/standalone.yaml`. Relative certificate and token paths resolve
against this file's directory.

```yaml
mode: standalone
storage:
  dataPath: /var/lib/mongot/data
server:
  grpc:
    address: 0.0.0.0:27029
    tls:
      certificate: server.crt
      privateKey: server.key
    principals:
      - name: admin
        tokenFile: admin.token
        roles: [catalog, write, query]
        indexes: ['*']
```

The container runs as UID/GID **10001:10001**. Mounted directories must be traversable and files
readable by that identity. For files you own on a Linux host, this grants the container's group
read access while keeping the files accessible to your host user:

```sh
sudo chgrp -R 10001 nomongo-config
chmod 750 nomongo-config
chmod 640 nomongo-config/*
```

Launch with the directory mounted read-only. This example expects the certificate to cover
`localhost`, which the in-container health check uses:

```sh
docker run --detach --name nomongo-t \
  --publish 127.0.0.1:27029:27029 \
  --memory 4g \
  --volume nomongo-t-data:/var/lib/mongot \
  --volume "$(pwd)/nomongo-config:/etc/nomongo-t:ro" \
  --env MONGOT_CONTROL_ADDRESS=localhost:27029 \
  --env MONGOT_CONTROL_CA=/etc/nomongo-t/ca.crt \
  --env MONGOT_CONTROL_TOKEN_FILE=/etc/nomongo-t/admin.token \
  mybyte/nomongo-t:0.15.0 --config /etc/nomongo-t/standalone.yaml
```

`--config` selects your YAML file instead of automatic credential generation. The
`MONGOT_CONTROL_*` variables configure `mongotctl` and Docker's health check; the server itself
reads its settings from YAML, with optional environment overrides for
[join memory limits](docs/join-design-guide.md#limits-and-errors).

For a certificate issued only to a service hostname such as `search.example.com`, replace the
control address above and add a container-local hostname mapping:

```sh
  --env MONGOT_CONTROL_ADDRESS=search.example.com:27029 \
  --add-host search.example.com:127.0.0.1 \
```

Clients must also connect using a hostname covered by the certificate. For example:

```python
from mongot_standalone import Client, api

with Client(
    "search.example.com:27029",
    ca_file="nomongo-config/ca.crt",
    token_file="nomongo-config/admin.token",
) as client:
    print(client.get_status(api.GetStatusRequest()))
```

Configure DNS and the published host interface for access from other machines. The quick-start
`--publish 127.0.0.1:27029:27029` exposes the service only on the Docker host.

### Other useful settings

| Setting | Example | Effect |
| --- | --- | --- |
| Host port | `--publish 127.0.0.1:28029:27029` | Connect to port 28029 on the host; the server still listens on 27029 inside Docker. |
| CPU limit | `--cpus 4` | Limit the container to four CPUs. |
| Restart policy | `--restart unless-stopped` | Restart the service after a crash or Docker restart. |
| Host data directory | `--volume "$(pwd)/data:/var/lib/mongot"` | Store persistent state in a host directory; give UID/GID 10001 write access. |
| Java heap | `--env JAVA_TOOL_OPTIONS="-Xms512m -Xmx4g -XX:MaxDirectMemorySize=512m"` | Override JVM memory settings; also size the container memory limit. |

For a custom YAML configuration, indexing limits and timing can be adjusted with:

```yaml
ingestion:
  maxInFlightRequests: 64
  maxBatchDocuments: 1000
  maxBatchBytes: 33554432
  maxQueuedBytes: 268435456
  commitIntervalMillis: 1000
querying:
  refreshIntervalMillis: 1000
```

Join memory defaults to one eighth of the JVM maximum heap for the shared process pool
and one eighth of that pool per query. `querying.joins.maxConcurrentBytes` overrides the
pool; an omitted `maxQueryBytes` follows the effective pool size. Set `maxQueryBytes`
explicitly to override the per-query allowance. `MONGOT_JOIN_MAX_QUERY_BYTES` and
`MONGOT_JOIN_MAX_CONCURRENT_BYTES` override the respective YAML settings. With a MongoDB
`syncSource`, configure them under `standalone.querying.joins`. Both APIs share the pool,
including cursor-held reservations for local dictionary buffers. See
[join limits](docs/join-design-guide.md#limits-and-errors) for scope and examples.

See the [operating guide](docs/standalone-mongot.md) for all settings and index-level permissions.

## Write behavior and persistence

- Writes default to `concern="indexed"`: they return after applying the batch to the writer,
  without waiting for a reader refresh or durable commit. Search visibility follows
  `refreshIntervalMillis` (default 1000). Use `concern="visible"` for immediate search visibility,
  or `concern="committed"` to wait for a durable Lucene commit. Background commits run at
  `commitIntervalMillis` (default 1000); a crash can lose uncommitted writes.
- Concurrent gRPC batches can index in parallel, including into one index. Documents within each
  batch remain ordered; batches may interleave and can partially apply on failure or disconnect.
  Sequence requests and retries that modify the same IDs. Bound client concurrency and back off
  on `RESOURCE_EXHAUSTED`. See the [ingestion guide](docs/standalone-mongot-grpc-guide.md) for
  concurrency limits and protocol compatibility.
- Compatible mapping updates preserve indexed documents. Upsert existing documents to populate
  newly mapped fields. An explicit rebuild or an incompatible update in `AUTO` mode creates an
  empty generation. Reingest the desired documents once that generation is ready.
  See the [index lifecycle guide](docs/standalone-mongot.md#mapping-changes-and-index-lifecycle).
- Run one server per data volume. To back up, stop the container cleanly and copy the entire
  volume. Keep the volume when upgrading or recreating the container.

## Build from source

```sh
git clone https://github.com/beardsandbeers/nomongo-t.git
cd nomongo-t
docker compose -f deploy/standalone/compose.yaml up --build --wait
```

This builds the engine and native libraries inside Docker, then starts the service with TLS,
persistent storage, and a 4 GiB container memory limit. Host Java and Bazel installations are
not needed. For client development, install `./clients/python` instead of the PyPI package.

## More documentation

- [Client API and language bindings](clients/README.md)
- [Server configuration, write semantics, and backpressure](docs/standalone-mongot.md)
- [Architecture](docs/standalone-mongot-grpc-guide.md)
- [Computed search fields and expression syntax](docs/computed-search-fields.md) · [Design and compatibility](docs/computed-search-fields-design.md)
- [Join syntax, mappings, and execution](docs/join-design-guide.md)
- [Coupled joins through MongoDB and authorization caveat](docs/coupled-joins.md)
- [Docker images](https://hub.docker.com/r/mybyte/nomongo-t) and [Python packages](https://pypi.org/project/mongot-standalone-client/)
- [Release downloads](https://github.com/beardsandbeers/nomongo-t/releases/tag/standalone-v0.15.0)
