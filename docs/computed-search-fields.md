# Computed search fields

Use `computedFields` to calculate a value for one Search query and its cursor. For example,
you can find pickup windows with at least seven free places and show the ones with the most
space first. The index stores capacity and reservations. You can change the formula at query
time without writing an `available` field to every document.

**Availability.** Release `0.14.0` introduced `computedFields`. Follow the
[Docker quick start](../README.md#quick-start) to run the published image.
[Indexed string comparisons](#branch-on-an-indexed-string) require version `0.15.0` or later.
During a rolling upgrade, wait until every serving Search node supports the expressions
in your query.

## Try it with the standalone Python client

Start the published container with the Docker quick start above, then copy its credentials
and install the matching client.

```sh
mkdir -p .nomongo-t
docker cp nomongo-t:/var/lib/mongot/config/server.crt .nomongo-t/server.crt
docker cp nomongo-t:/var/lib/mongot/config/admin.token .nomongo-t/admin.token
chmod 600 .nomongo-t/admin.token
python3 -m venv .venv-nomongo-t
.venv-nomongo-t/bin/python -m pip install mongot-standalone-client==0.15.0
```

Save this example as `pickup.py` and run `.venv-nomongo-t/bin/python pickup.py`. It creates a
demo index and upserts three windows. The formula reads `capacity` and `reserved` from
`storedSource`. Only the numeric `_id` needs a mapping here because it breaks sort ties.

```python
import time

from mongot_standalone import Client, api, decode_bson, encode_bson

selection = {
    "computedFields": {
        "booked": {"$ifNull": ["$reserved", 0]},
        "available": {"$subtract": ["$capacity", "$booked"]},
    },
    "range": {"path": "available", "gte": 7},
}

with Client(
    "localhost:27029",
    ca_file=".nomongo-t/server.crt",
    token_file=".nomongo-t/admin.token",
) as client:
    index = client.create_index(api.CreateIndexRequest(
        name="computed-pickup-demo",
        type=api.INDEX_TYPE_SEARCH,
        definition_bson=encode_bson({
            "mappings": {"dynamic": False, "fields": {"_id": {"type": "number"}}},
            "storedSource": {"include": ["capacity", "reserved"]},
        }),
    ))
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        status = client.get_index(api.GetIndexRequest(index_id=index.index_id))
        if status.lifecycle_state == "READY":
            break
        if status.lifecycle_state == "FAILED":
            raise RuntimeError(status.failure_message)
        time.sleep(0.1)
    else:
        raise TimeoutError("Index did not become ready")

    client.upsert_many(index.index_id, [
        {"_id": 417, "capacity": 24, "reserved": 17},
        {"_id": 418, "capacity": 12},
        {"_id": 433, "capacity": 16, "reserved": 11},
    ], concern="visible")

    response = client.search(api.QueryRequest(
        index_id=index.index_id,
        query_bson=encode_bson({**selection, "sort": {"available": -1, "_id": 1}}),
    ))
    print([hit["_id"] for hit in decode_bson(response.batch_bson)["results"]])  # [418, 417]

    meta = client.search_meta(api.SearchMetaRequest(
        target_index_id=index.index_id,
        query_bson=encode_bson({**selection, "count": {"type": "total"}}),
    ))
    print(decode_bson(meta.metadata_bson)["count"]["total"])  # 2
```

Window 418 has no `reserved` field, so `$ifNull` uses zero and all 12 places are available.
Window 417 has exactly seven places left. Window 433 has five and fails the filter.
Search uses the calculated values to select and order hits. Even with `returnStoredSource: true`,
the returned document contains the stored fields only.

## Query syntax

Put `computedFields` alongside the operator and `sort`. A leading `$` inside an expression
references a stored field or another declaration. Use the plain name in `path` and `sort`.
The standalone RPCs take the stage body directly in `query_bson`.

When querying through MongoDB, put that body inside `$search` or `$searchMeta`. This example
assumes a collection named `windows` with the same documents and a Search index named
`pickup` with the same mapping and stored inputs.

```javascript
const selection = {
  index: "pickup",
  computedFields: {
    available: { $subtract: ["$capacity", { $ifNull: ["$reserved", 0] }] }
  },
  range: { path: "available", gte: 7 }
}

db.windows.aggregate([{ $search: { ...selection, sort: { available: -1, _id: 1 } } }])
db.windows.aggregate([{ $searchMeta: { ...selection, count: { type: "total" } } }])
```

### Expressions

| Purpose | Supported syntax | Example |
| --- | --- | --- |
| Arithmetic | `$add`, `$subtract`, `$multiply`, `$divide` | `{ $multiply: ["$unitPrice", "$quantity"] }` |
| Date arithmetic | Add or subtract milliseconds, or subtract two dates to get milliseconds | `{ $add: ["$opensAt", 720000] }` |
| Comparison | `$eq`, `$ne`, `$lt`, `$lte`, `$gt`, `$gte` | `{ $gte: ["$available", 7] }` |
| Token equality | `$eq` or `$ne` with a `token` field and a string literal, in either order | `{ $eq: ["$country", "US"] }` |
| Logic | `$and`, `$or` | `{ $and: ["$isOpen", "$hasSpace"] }` |
| Conditional | `$cond: [test, then, else]` or `$cond: {if, then, else}` | `{ $cond: [{ $gt: ["$capacity", 0] }, { $divide: ["$booked", "$capacity"] }, 0] }` |
| Fallback | `$ifNull` selects the first non-null, non-missing value, then the final fallback | `{ $ifNull: ["$reserved", "$estimate", 0] }` |

Use BSON int32, int64, double, date, boolean, or null literals. Division returns a double.
Only the selected branch of `$cond` runs, so it can guard against division by zero.
An evaluated division by zero or unsupported value such as Decimal128 raises a query error.

### Branch on an indexed string

Use server version `0.15.0` or later on every serving Search node. Version `0.14.0`
rejects string literals in computed comparisons.

With `country` mapped as `{ type: "token" }`, this query sorts US documents first.
It works with `storedSource: false`.

```javascript
{
  computedFields: {
    priority: { $cond: [{ $eq: ["$country", "US"] }, 1, 0] }
  },
  range: { path: "priority", gte: 0 },
  sort: { priority: -1 }
}
```

The comparison uses the same indexed values and normalizer as Search `equals`, even when
`country` is also stored. With `normalizer: "lowercase"`, both `"us"` and `"US"` match.
For an array, any matching token makes `$eq` true. A missing field, null, or an empty array
makes it false. `$ne` reverses the result. A string starting with `$` is a field reference.

If a token path is indexed in both the root document and an embedded document, each
formula uses the token values and normalizer in its own scope. Declaring a computed
field in the embedded document leaves the root token available to root formulas.

### Where you can use the result

- Use `range` and `sort` with numbers or dates. Missing and null values fail a range.
  Control their sort position with `noData`, for example
  `sort: { available: { order: 1, noData: "highest" } }`.
- Use `equals`, `in`, or `exists` to filter. For a boolean result, try
  `equals: { path: "hasSpace", value: true }`. A direct reference to a missing field
  fails `exists`, while an explicit null passes.
- A computed filter can narrow the documents counted by a facet. Computed fields cannot
  supply the facet buckets, metric inputs, join keys, vector prefilter operands,
  function score inputs, or `near` paths.

### Stored inputs and document scope

For expressions that read BSON values, include those inputs in the index's `storedSource`
or set `storedSource: true`. For example, a condition on an indexed country can choose
between two prices from `storedSource`. If you add stored inputs
to a standalone index, [reingest the affected documents](standalone-mongot.md#mapping-changes-and-index-lifecycle).

Use dotted references such as `"$window.capacity"` for nested objects. Stored BSON reads
require scalar values. For an array of objects mapped as `embeddedDocuments`, configure the inputs
on the child mapping, declare a name such as `windows.available`, and filter inside
`embeddedDocument`. Both inputs must come from the same child. See the
[complete child mapping and query](computed-search-fields-design.md#fields-mapped-as-embeddeddocuments).

A declaration takes precedence over a physical field with the same name in its scope,
even when the formula returns missing. Give the result a different name if you need to
read the original value. Cycles, including self-references, and declarations of `_id`
or its descendants are rejected.

For implementation details, see [path resolution and compatibility](computed-search-fields-design.md#path-resolution-and-compatibility).
