"""Check computed Search fields through mongos on a disposable two-shard test cluster."""

import argparse
from time import monotonic, sleep
from uuid import uuid4

from bson import Int64
from pymongo import MongoClient
from pymongo.errors import OperationFailure


def check(collection, mixed_version=False):
    """The collection has one chunk on each shard, split on a numeric _id at zero."""
    collection.insert_many(
        [{"_id": i, "reserved": n, "priority": 9} for i, n in [(-2, 3), (-1, 1), (1, 4), (2, 2)]]
    )
    number = {"type": "number", "representation": "int64"}
    definition = {
        "sort": {"reserved": 1},
        "storedSource": True,
        "mappings": {
            "dynamic": False,
            "fields": dict.fromkeys(["_id", "reserved", "priority"], number),
        },
    }
    collection.database.command(
        {
            "createSearchIndexes": collection.name,
            "indexes": [{"name": "pickup", "definition": definition}],
        }
    )

    def rows(stage, *tail):
        return list(collection.aggregate([{"$search": {"index": "pickup", **stage}}, *tail]))

    native = {"exists": {"path": "reserved"}, "sort": {"reserved": 1, "_id": 1}}
    deadline = monotonic() + 120
    while True:
        try:
            if [r["_id"] for r in rows(native)] == [-1, 2, -2, 1]:
                break
        except OperationFailure as exc:
            # Shards register the new index independently before entering initial sync.
            message = exc.details.get("errmsg", "")
            if not any(
                f"while in state {state}" in message for state in ("UNKNOWN", "INITIAL_SYNC")
            ):
                raise
        if monotonic() >= deadline:
            raise TimeoutError("pickup index did not become queryable on both shards")
        sleep(0.5)

    virtual = {
        "computedFields": {"priority": {"$subtract": [5, "$reserved"]}},
        "range": {"path": "priority", "gte": 2},
        "sort": {"priority": 1, "_id": 1},
    }
    if mixed_version:
        try:
            rows(virtual)
        except OperationFailure as exc:
            assert "computedFields" in str(exc), exc
            return
        raise AssertionError("a shard that lacks computed fields must reject the request")

    meta = {k: v for k, v in virtual.items() if k != "sort"}
    try:
        rows({**meta, "sortBetaV1": {"priority": 1}})
    except OperationFailure as exc:
        assert "sortBetaV1" in str(exc) and "priority" in str(exc), exc
    else:
        raise AssertionError("a virtual shard sort key requires ordinary sort")

    assert [r["_id"] for r in rows(virtual)] == [-2, 2, -1]
    counts = list(
        collection.aggregate(
            [{"$searchMeta": {"index": "pickup", **meta, "count": {"type": "total"}}}]
        )
    )
    assert counts[0]["count"]["total"] == 3, counts

    # The metadata-only collector builds both the requested sort and its inverse. Each shard
    # sends a partial winner to the router, including the computed BSON sort key.
    metric = {
        "operator": {"exists": {"path": "reserved"}},
        "facets": {
            "slots": {
                "type": "number",
                "path": "reserved",
                "boundaries": [0, 10],
                "aggregations": {
                    "firstSlot": {"type": "first", "path": "reserved"},
                    "lastSlot": {"type": "last", "path": "reserved"},
                },
            }
        },
    }

    def endpoints(**options):
        return list(
            collection.aggregate([{"$searchMeta": {"index": "pickup", "facet": metric, **options}}])
        )

    expected_metrics = endpoints(sort={"reserved": -1})
    assert endpoints(sort={"reserved": 1}) != expected_metrics
    assert (
        endpoints(computedFields=virtual["computedFields"], sort={"priority": 1})
        == expected_metrics
    )

    token = {"$project": {"t": {"$meta": "searchSequenceToken"}}}
    # The hit page is reversed by the token. Each shard and the router must still choose
    # bucket winners using the original declaration, even when only metadata is requested.
    metric_sort = {"priority": 1, "_id": 1}
    options = {"computedFields": virtual["computedFields"], "sort": metric_sort}
    last_hit = rows({**options, "exists": {"path": "reserved"}}, token)[-1]
    expected_backward = endpoints(**options)
    assert endpoints(**options, searchBefore=last_hit["t"]) == expected_backward

    indexed = {**native, "sort": {"reserved": 1}}
    assert rows(indexed, token) == rows({**indexed, "computedFields": {"unused": 1}}, token)
    key = {
        "$cond": [
            {"$eq": ["$reserved", 1]},
            float(2**53),
            {
                "$cond": [
                    {"$eq": ["$reserved", 2]},
                    Int64(2**53 + 1),
                    Int64(2**53 + 2),
                ]
            },
        ]
    }
    order = {"sortKey": 1, "_id": 1}
    expected = [
        r["_id"] for r in collection.aggregate([{"$set": {"sortKey": key}}, {"$sort": order}])
    ]
    stage = {**native, "computedFields": {"sortKey": key}, "sort": order}
    assert [r["_id"] for r in rows(stage)] == expected
    page = rows(stage, {"$limit": 1}, token)[0]
    assert page["_id"] == expected[0]
    for next_id in expected[1:]:
        page = rows({**stage, "searchAfter": page["t"]}, {"$limit": 1}, token)[0]
        assert page["_id"] == next_id
    assert rows({**stage, "searchAfter": page["t"]}, {"$limit": 1}) == []
    assert rows({**stage, "searchBefore": page["t"]}, {"$limit": 1})[0]["_id"] == expected[-2]


def main(uri, mixed_version):
    with MongoClient(uri) as client:
        shards = [s["_id"] for s in client.admin.command("listShards")["shards"]]
        if len(shards) < 2:
            raise ValueError("two data shards are required")
        db = client["computed_fields_test_" + uuid4().hex]
        coll = db.pickups
        try:
            client.admin.command("enableSharding", db.name, primaryShard=shards[0])
            client.admin.command("shardCollection", coll.full_name, key={"_id": 1})
            client.admin.command("split", coll.full_name, middle={"_id": 0})
            client.admin.command("moveChunk", coll.full_name, find={"_id": 1}, to=shards[1])
            check(coll, mixed_version)
        finally:
            client.drop_database(db)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--uri", required=True, help="URI for a test mongos with Search on both shards"
    )
    parser.add_argument(
        "--mixed-version", action="store_true", help="Expect a shard to reject declarations"
    )
    args = parser.parse_args()
    main(args.uri, args.mixed_version)
