"""Live pickup-window controls and feature comparisons, run by all_index_reads."""

import json
from datetime import datetime

import grpc
from bson import Int64
from mongot_standalone import api, decode_bson, encode_bson
from pymongo.errors import OperationFailure

OPEN = datetime(2032, 4, 15, 9)
LATE = datetime(2032, 4, 15, 10)
NUMBER = {"type": "number", "representation": "int64"}
JOIN_NUMBER = {**NUMBER, "indexIntegers": True, "indexDoubles": False}
DEFINITION = {
    "numPartitions": 2,
    "storedSource": {"include": ["capacity", "reserved", "opensAt", "available", "dispatchNote"]},
    "mappings": {
        "dynamic": False,
        "fields": {
            "_id": NUMBER,
            "capacity": JOIN_NUMBER,
            "reserved": NUMBER,
            "available": JOIN_NUMBER,
            "opensAt": {"type": "date"},
            "label": {"type": "string"},
            "channels": {"type": "token"},
            "windows": {
                "type": "embeddedDocuments",
                "fields": {
                    "capacity": NUMBER,
                    "freePlaces": NUMBER,
                    "note": {"type": "string"},
                    "sign": {"type": "string"},
                    "bays": {
                        "type": "embeddedDocuments",
                        "fields": {"number": NUMBER},
                        "storedSource": {"include": ["number"]},
                    },
                },
                "storedSource": {"include": ["capacity", "reserved", "freePlaces"]},
            },
        },
    },
}

# Materialized 'available' is the oracle for capacity minus a nullish-to-zero reservation.
DOCUMENTS = [
    {
        "_id": 417,
        "channels": ["locker"],
        "capacity": 24,
        "reserved": 17,
        "available": 7,
        "opensAt": LATE,
        "label": "pickup",
        "dispatchNote": "east",
        "windows": [
            {
                "capacity": 24,
                "reserved": 22,
                "freePlaces": 2,
                "note": "inside",
                "bays": [{"number": 8}],
            },
            {"capacity": 8, "reserved": 1, "freePlaces": 7, "bays": [{"number": 2}]},
        ],
    },
    {
        "_id": 418,
        "channels": ["counter", "locker"],
        "capacity": 12,
        "available": 12,
        "opensAt": OPEN,
        "label": "pickup",
        "windows": [
            {"capacity": 24, "reserved": 17, "freePlaces": 7, "bays": [{"number": 2}]},
            {
                "capacity": 26,
                "reserved": 17,
                "freePlaces": 9,
                "sign": "inside",
                "bays": [{"number": 4}],
            },
        ],
    },
    {
        "_id": 433,
        "capacity": 7,
        "reserved": None,
        "available": 7,
        "opensAt": OPEN,
        "label": "pickup",
        "windows": [],
    },
]
AVAILABLE = {"range": {"path": "available", "gte": 7}}


def same_child(free_path):
    return {
        "embeddedDocument": {
            "path": "windows",
            "operator": {
                "compound": {
                    "filter": [
                        {"range": {"path": "windows.capacity", "gte": 20}},
                        {"range": {"path": free_path, "gte": 7}},
                    ]
                }
            },
        },
    }


SAME_CHILD = same_child("windows.freePlaces")
FREE_PLACES = {"$subtract": ["$capacity", {"$ifNull": ["$reserved", 0]}]}
CHILD_FREE_PLACES = {"$subtract": ["$windows.capacity", "$windows.reserved"]}
READY_AT = {"$add": ["$opensAt", {"$cond": [{"$eq": ["$capacity", 12]}, 7200000, 0]}]}


def direct_hits(client, index_id, body):
    page = client.search(
        api.QueryRequest(index_id=index_id, query_bson=encode_bson(body), batch_size=1)
    )
    rows = decode_bson(page.batch_bson)["results"]
    while page.cursor_id:
        page = client.get_more(api.GetMoreRequest(cursor_id=page.cursor_id, batch_size=1))
        rows.extend(decode_bson(page.batch_bson)["results"])
    return [row["storedSource"] for row in rows]


def check_late_cursor_failure(client, wait_for):
    # The physical index order keeps later rows out of the opening top-k. When the last
    # row becomes competitive on refill, Lucene must copy its fallible secondary sort key.
    index = client.create_index(
        api.CreateIndexRequest(
            name="pickup-refill",
            type=api.INDEX_TYPE_SEARCH,
            definition_bson=encode_bson(
                {
                    "sort": {"position": 1},
                    "storedSource": True,
                    "mappings": {"dynamic": False, "fields": {"position": NUMBER}},
                }
            ),
        )
    )
    wait_for(
        "refill index",
        lambda: client.get_index(api.GetIndexRequest(index_id=index.index_id)).queryable,
    )
    client.upsert_many(
        index.index_id,
        [{"_id": i, "position": i, "tie": i} for i in range(128)]
        + [{"_id": 128, "position": 128, "tie": [128]}],
        concern="visible",
    )
    body = {
        "computedFields": {"priority": "$tie"},
        "exists": {"path": "position"},
        "sort": {"position": 1, "priority": 1},
        "returnStoredSource": True,
    }
    page = client.search(
        api.QueryRequest(index_id=index.index_id, query_bson=encode_bson(body), batch_size=1)
    )
    assert page.cursor_id, page
    assert [r["storedSource"]["position"] for r in decode_bson(page.batch_bson)["results"]] == [0]
    seen = [0]
    while page.cursor_id:
        refill = api.GetMoreRequest(cursor_id=page.cursor_id, batch_size=8)
        try:
            page = client.get_more(refill)
        except grpc.RpcError as exc:
            assert exc.code() == grpc.StatusCode.INVALID_ARGUMENT, exc
            assert "computed field priority" in exc.details() and "scalar at tie" in exc.details()
            try:
                client.get_more(refill)
            except grpc.RpcError as closed:
                assert closed.code() == grpc.StatusCode.NOT_FOUND, closed
            else:
                raise AssertionError("the failed cursor remained open")
            break
        seen.extend(r["storedSource"]["position"] for r in decode_bson(page.batch_bson)["results"])
    else:
        raise AssertionError("refilling the cursor never evaluated the invalid secondary key")
    assert seen == list(range(len(seen))), seen
    healthy = {"equals": {"path": "position", "value": 128}, "returnStoredSource": True}
    assert [r["position"] for r in direct_hits(client, index.index_id, healthy)] == [128]


def check_sorted_computed_scores(collection, wait_for):
    bookings = collection.database.sorted_pickups
    bookings.insert_many(
        [
            {
                "_id": i,
                "position": i,
                "tag": "ready" if i % 2 else "held",
                **({"eligible": True} if i % 2 else {}),
                **({"bonus": True} if i == 1 else {}),
            }
            for i in range(128)
        ]
    )
    bookings.create_search_index(
        {
            "name": "default",
            "definition": {
                "storedSource": True,
                "mappings": {
                    "fields": {
                        "position": NUMBER,
                        "tag": {"type": "token"},
                        "eligible": {"type": "boolean"},
                        "bonus": {"type": "boolean"},
                    }
                },
            },
        }
    )
    wait_for(
        "sorted score fixture replication",
        lambda: list(
            bookings.aggregate(
                [{"$searchMeta": {"exists": {"path": "tag"}, "count": {"type": "total"}}}]
            )
        ),
        lambda rows: bool(rows) and rows[0]["count"]["total"] == 128,
    )

    fields = {"safe": {"$divide": [1, 1]}, "fault": {"$add": [0, {"$divide": [1, 0]}]}}
    required = {
        "compound": {
            "minimumShouldMatch": 2,
            "should": [{"equals": {"path": "tag", "value": "ready"}}, {"exists": {"path": "safe"}}],
        }
    }
    threshold = {
        "compound": {"minimumShouldMatch": 1, "should": [required, {"exists": {"path": "fault"}}]}
    }
    gate = {"exists": {"path": "eligible", "score": {"boost": {"value": 3.5}}}}
    bonus = {"exists": {"path": "bonus", "score": {"boost": {"value": 0.75}}}}
    operator = {"compound": {"must": [gate], "filter": [threshold], "should": [bonus]}}
    options = {"computedFields": fields, "sort": {"position": 1}}
    expected = [(i, 4.25 if i == 1 else 3.5) for i in range(1, 128, 2)]
    rows = list(
        bookings.aggregate(
            [
                {"$search": {**options, **operator}},
                {"$project": {"score": {"$meta": "searchScore"}}},
            ],
            batchSize=2,
        )
    )
    assert [(row["_id"], row["score"]) for row in rows] == expected, rows

    band = {"type": "number", "path": "position", "boundaries": [0, 64, 128]}
    metrics = {
        "members": {"type": "count"},
        "firstPosition": {"type": "first", "path": "position"},
        "lastPosition": {"type": "last", "path": "position"},
    }
    metric = {"operator": operator, "facets": {"band": {**band, "aggregations": metrics}}}
    meta = list(bookings.aggregate([{"$searchMeta": {**options, "facet": metric}}]))[0]
    buckets = meta["facet"]["band"]["buckets"]
    assert [(b["_id"], b["members"], b["firstPosition"], b["lastPosition"]) for b in buckets] == [
        (0, 32, 1, 63),
        (64, 32, 65, 127),
    ], buckets

    # A score-only error on every matching row cannot affect a metric ordered by position.
    optional_error = {
        "compound": {**operator["compound"], "should": [{"exists": {"path": "fault"}}]}
    }
    meta_without_scores = next(
        bookings.aggregate(
            [{"$searchMeta": {**options, "facet": {**metric, "operator": optional_error}}}]
        )
    )
    assert meta_without_scores == meta, meta_without_scores

    # The hit count includes position zero. It is outside this bucket, so its sort key is unused.
    bucket_sort = {
        "computedFields": {"priority": {"$divide": [1, "$position"]}},
        "sort": {"priority": 1},
        "facet": {
            "operator": {"exists": {"path": "position"}},
            "facets": {"band": {**band, "boundaries": [1, 4], "aggregations": metrics}},
        },
        "count": {"type": "total"},
    }
    meta = next(bookings.aggregate([{"$searchMeta": bucket_sort}]))
    assert meta["count"]["total"] == 128, meta
    assert meta["facet"]["band"]["buckets"] == [
        {"_id": 1, "members": 3, "firstPosition": 3, "lastPosition": 1}
    ], meta
    bucket_sort["facet"]["facets"]["band"]["boundaries"] = [0, 4]
    try:
        list(bookings.aggregate([{"$searchMeta": bucket_sort}]))
    except OperationFailure as exc:
        assert "divide by zero" in str(exc), exc
    else:
        raise AssertionError("first/last must evaluate the sort key inside the bucket")

    # This gate matches every row. The nested threshold supplies the actual membership.
    # An optimized facet plan that flattens the threshold would also admit the held rows.
    mask = {"range": {"path": "position", "gte": 0, "doesNotAffect": ["band"]}}
    facet_query = {
        "compound": {
            "must": [{"exists": {"path": "position", "score": {"boost": {"value": 3.5}}}}],
            "should": [bonus],
            "filter": [required, mask],
        }
    }
    rows = list(
        bookings.aggregate(
            [
                {
                    "$search": {
                        **options,
                        "facet": {"operator": facet_query, "facets": {"band": band}},
                    }
                },
                {"$project": {"score": {"$meta": "searchScore"}, "meta": "$$SEARCH_META"}},
            ],
            batchSize=2,
        )
    )
    assert [(row["_id"], row["score"]) for row in rows] == expected, rows
    assert rows[0]["meta"]["facet"]["band"]["buckets"] == [
        {"_id": 0, "count": 32},
        {"_id": 64, "count": 32},
    ], rows[0]
    meta = list(
        bookings.aggregate(
            [
                {
                    "$searchMeta": {
                        "computedFields": fields,
                        "facet": {"operator": facet_query, "facets": {"band": band}},
                    }
                }
            ]
        )
    )[0]
    assert meta["facet"] == rows[0]["meta"]["facet"], meta

    # Excluding an enclosing compound from the bucket count includes its low-position siblings.
    upper = {
        "compound": {
            "filter": [{"range": {"path": "position", "gte": 64}}],
            "doesNotAffect": ["band"],
        }
    }
    side = {"compound": {"must": [gate], "filter": [required, upper]}}
    stage = {**options, "facet": {"operator": side, "facets": {"band": band}}}
    rows = list(bookings.aggregate([{"$search": stage}, {"$project": {"meta": "$$SEARCH_META"}}]))
    assert [r["_id"] for r in rows] == list(range(65, 128, 2)), rows
    # Native builds can disable drill-sideways. The feature-on integration run checks the
    # additional bucket against an explicit exclusion on the equivalent leaf operator.
    leaf = {"range": {"path": "position", "gte": 64, "doesNotAffect": ["band"]}}
    side["compound"]["filter"] = [required, leaf]
    leaf_meta = next(
        bookings.aggregate(
            [{"$search": stage}, {"$limit": 1}, {"$project": {"meta": "$$SEARCH_META"}}]
        )
    )["meta"]
    assert rows[0]["meta"]["facet"] == leaf_meta["facet"], (rows[0], leaf_meta)


def catalog_state(client, index_id):
    description = client.get_index(api.GetIndexRequest(index_id=index_id))
    return (
        description.generation_id,
        description.active_revision,
        description.active_definition_bson,
    )


def check_token_pages(collection, query, expected_ids, identity="_id"):
    def page(**continuation):
        return list(
            collection.aggregate(
                [
                    {"$search": {"index": "pickup", **query, **continuation}},
                    {"$limit": 1},
                    {"$project": {identity: 1, "token": {"$meta": "searchSequenceToken"}}},
                ]
            )
        )

    current = page()
    tokens = []
    for expected in expected_ids:
        assert len(current) == 1 and current[0][identity] == expected, (expected, current)
        tokens.append(current[0]["token"])
        current = page(searchAfter=tokens[-1])
    assert not current, current
    assert page(searchBefore=tokens[0]) == []
    for token, expected in zip(tokens[1:], expected_ids):
        previous = page(searchBefore=token)
        assert len(previous) == 1 and previous[0][identity] == expected, previous


def check_indexed_token_scores(collection):
    # Channels are indexed as tokens but excluded from storedSource. Document 418
    # has both tokens and 433 has neither, giving every hit a distinct score.
    stage = {
        "index": "pickup",
        "computedFields": {
            "locker": {"$eq": ["$channels", "locker"]},
            "counter": {"$cond": [{"$eq": ["counter", "$channels"]}, 1, 0]},
        },
        "compound": {
            "must": [{"exists": {"path": "capacity"}}],
            "should": [
                {"equals": {"path": field, "value": value, "score": {"constant": {"value": score}}}}
                for field, value, score in (("locker", True, 2), ("counter", 1, 5))
            ],
        },
        "scoreDetails": True,
        "sort": {"available": 1, "_id": 1},
        "returnStoredSource": True,
    }
    project = {
        "$project": {
            "channels": 1,
            "score": {"$meta": "searchScore"},
            "details": {"$meta": "searchScoreDetails"},
            "token": {"$meta": "searchSequenceToken"},
        }
    }

    def page(**anchor):
        return list(collection.aggregate([{"$search": {**stage, **anchor}}, project], batchSize=2))

    full = page()
    assert [(r["_id"], r["score"]) for r in full] == [(417, 3), (433, 1), (418, 8)], full
    for row in full:
        assert "channels" not in row and row["details"]["value"] == row["score"], row
    for key, anchor, expected in (
        ("searchAfter", full[0], full[1:]),
        ("searchBefore", full[-1], full[:-1][::-1]),
    ):
        actual = page(**{key: anchor["token"]})
        assert [(r["_id"], r["score"], r["details"]) for r in actual] == [
            (r["_id"], r["score"], r["details"]) for r in expected
        ], actual


def check_computed_scoped_sort(client, collection, owners):
    for key, bounds, ids in [
        ("windows.freePlaces", {"gte": 7}, [433, 418, 417]),
        ("windows.capacity", {"gte": 7}, [433, 417, 418]),
        # Under computed ordering NaN is below 2. Only parent 417 has a qualifying child.
        ("windows.capacity", {"gte": float("nan"), "lte": 2.0}, [418, 433, 417]),
    ]:
        scope = {
            "path": "windows",
            "operator": {"range": {"path": "windows.openCopy", **bounds}},
        }
        stage = {
            "computedFields": {
                "windows.openCopy": CHILD_FREE_PLACES,
                "windows.freePlaces": {"$subtract": [0, "$windows.capacity"]},
            },
            "exists": {"path": "capacity"},
            "sort": {key: {"order": 1, "embeddedDocument": scope}, "_id": 1},
            "returnStoredSource": True,
        }
        try:
            rows = list(collection.aggregate([{"$search": {"index": "pickup", **stage}}]))
        except OperationFailure as exc:
            if exc.details.get("errmsg") in (
                f'"sort.{key}.embeddedDocument" is not currently supported on this cluster',
                "embeddedDocument-scoped sort is not currently supported on this cluster",
            ):
                return False
            raise
        assert [row["_id"] for row in rows] == ids, rows
        for owner in owners:
            assert direct_hits(client, owner.index_id, stage) == rows
    # Parent 417 splits these conditions across siblings. Parent 418 has two qualifying
    # children, so the count and both continuation directions must still see one parent.
    qualified = same_child("windows.openCopy")
    stage = {
        "computedFields": {"windows.openCopy": CHILD_FREE_PLACES},
        **qualified,
        "count": {"type": "total"},
    }
    meta = list(collection.aggregate([{"$searchMeta": {"index": "pickup", **stage}}]))
    assert meta[0]["count"]["total"] == 1, meta
    stage.update(
        sort={"windows.openCopy": {"order": 1, **qualified}, "_id": 1},
        returnStoredSource=True,
    )
    check_token_pages(collection, stage, [418])
    for owner in owners:
        assert [row["_id"] for row in direct_hits(client, owner.index_id, stage)] == [418]
    check_scoped_error_reachability(collection)
    return True


def check_scoped_error_reachability(collection):
    # The window with capacity 8 belongs to the excluded parent. Both windows of the
    # eligible parent contribute a positive key, and that parent belongs to two buckets.
    definitions = {"windows.key": {"$divide": [1, {"$subtract": ["$windows.capacity", 8]}]}}
    parent = {"equals": {"path": "capacity", "value": 12}}
    selected = {"range": {"path": "windows.key", "gt": 0}}
    child_query = {
        "index": "pickup",
        "computedFields": definitions,
        "returnScope": {"path": "windows"},
        "returnStoredSource": True,
        "scoreDetails": True,
        "compound": {"filter": [{"hasRoot": {"operator": parent}}, selected]},
    }
    details = list(
        collection.aggregate(
            [
                {"$search": child_query},
                {"$project": {"capacity": 1, "detail": {"$meta": "searchScoreDetails"}}},
            ]
        )
    )
    assert sorted(row["capacity"] for row in details) == [24, 26], details
    assert all("value" in row["detail"] for row in details), details

    scope = {"path": "windows", "operator": selected}
    metric = {
        "type": "string",
        "path": "channels",
        "aggregations": {
            "members": {"type": "count"},
            "firstCapacity": {"type": "first", "path": "capacity"},
            "lastCapacity": {"type": "last", "path": "capacity"},
        },
    }
    stage = {
        "index": "pickup",
        "computedFields": definitions,
        "sort": {"windows.key": {"order": 1, "embeddedDocument": scope}},
        "facet": {"operator": parent, "facets": {"channels": metric}},
    }
    threshold = {
        "compound": {
            "minimumShouldMatch": 2,
            "should": [
                {"range": {"path": "windows.key", "gt": bound}} for bound in (0, 0.01, 0.02)
            ],
        }
    }
    for selector in (selected, threshold):
        scope["operator"] = selector
        result = list(collection.aggregate([{"$searchMeta": stage}]))
        buckets = result[0]["facet"]["channels"]["buckets"]
        assert sorted(
            (b["_id"], b["members"], b["firstCapacity"], b["lastCapacity"]) for b in buckets
        ) == [
            ("counter", 1, 12, 12),
            ("locker", 1, 12, 12),
        ], result

    # Changing just the root filter makes the invalid window eligible during reduction.
    stage["facet"]["operator"] = {"equals": {"path": "capacity", "value": 24}}
    try:
        list(collection.aggregate([{"$searchMeta": stage}]))
    except OperationFailure as exc:
        assert "windows.key" in str(exc) and "zero" in str(exc).lower(), exc
    else:
        raise AssertionError("collecting the invalid window should fail")


def check_computed_scoped_facet(collection):
    # The hidden note matches one parent, the visible sign another. The wildcard should count
    # only the latter, just as an explicit qualifier on the unrelated physical sign does.
    for predicate in [
        {"text": {"path": {"wildcard": "windows.*"}, "query": "inside"}},
        {"queryString": {"defaultPath": "windows.sign", "query": "windows.sign:inside"}},
    ]:
        stage = {
            "index": "pickup",
            "computedFields": {"windows.note": 1},
            "facet": {
                "facets": {
                    "byCapacity": {
                        "type": "number",
                        "path": "windows.capacity",
                        "boundaries": [0, 30],
                        "embeddedDocument": {"path": "windows", "operator": predicate},
                    }
                },
            },
        }
        try:
            rows = list(collection.aggregate([{"$searchMeta": stage}]))
        except OperationFailure as exc:
            message = exc.details.get("errmsg", "")
            if (
                "embeddedDocument" in message
                and "not currently supported on this cluster" in message
                or "embeddedDocument-scoped facets are not enabled" in message
            ):
                return False
            raise
        assert rows[0]["facet"]["byCapacity"]["buckets"] == [{"_id": 0, "count": 1}], rows
    return True


def check_virtual_fields(client, collection, owners, physical_order, facet, expected_meta):
    check_indexed_token_scores(collection)
    if not check_computed_scoped_sort(client, collection, owners):
        print("Skipped embedded sort checks because scoped sorting is disabled", flush=True)
    if not check_computed_scoped_facet(collection):
        print("Skipped embedded facet checks because scoped facets are disabled", flush=True)
    # The standalone RPC installs a deadline. Its facet scorer must accept bounded leaf ranges.
    excluded = {
        "computedFields": {"marker": 1},
        "facet": {
            "operator": {
                "compound": {
                    "filter": [
                        {"range": {"path": "marker", "gte": 1}},
                        {"range": {"path": "capacity", "gte": 0, "doesNotAffect": ["sizes"]}},
                    ]
                }
            },
            "facets": {"sizes": {"type": "number", "path": "capacity", "boundaries": [0, 16, 30]}},
        },
        "count": {"type": "total"},
    }
    native_meta = next(collection.aggregate([{"$searchMeta": {"index": "pickup", **excluded}}]))
    assert native_meta == {
        "count": {"total": 3},
        "facet": {"sizes": {"buckets": [{"_id": 0, "count": 2}, {"_id": 16, "count": 1}]}},
    }, native_meta
    for owner in owners:
        reply = client.search_meta(
            api.SearchMetaRequest(target_index_id=owner.index_id, query_bson=encode_bson(excluded))
        )
        assert decode_bson(reply.metadata_bson) == native_meta

    # A fresh name checks virtual binding. Shadowing with opposite values detects a physical read.
    definitions = {
        "computedFields": {
            "slotsCopy": FREE_PLACES,
            "windows.openCopy": CHILD_FREE_PLACES,
            "available": {"$subtract": [0, "$capacity"]},
            "readyAt": READY_AT,
        }
    }
    shadow = {
        **definitions,
        "range": {"path": "available", "lt": -10},
        "sort": {"available": 1, "_id": 1},
        "returnStoredSource": True,
    }
    physical = {**AVAILABLE, "sort": physical_order, "returnStoredSource": True}
    expected = list(collection.aggregate([{"$search": {"index": "pickup", **shadow}}], batchSize=1))
    assert [(row["_id"], row["available"]) for row in expected] == [(417, 7), (418, 12)], expected
    downstream = list(
        collection.aggregate(
            [{"$search": {"index": "pickup", **shadow}}, {"$match": {"available": {"$gte": 10}}}]
        )
    )
    assert [row["_id"] for row in downstream] == [418], downstream

    virtual = {
        **definitions,
        "range": {"path": "slotsCopy", "gte": 7},
        "sort": {"readyAt": 1, "_id": 1},
        "returnStoredSource": True,
    }
    native = list(collection.aggregate([{"$search": {"index": "pickup", **virtual}}], batchSize=1))
    assert [row["_id"] for row in native] == [433, 417, 418], native
    check_token_pages(collection, virtual, [433, 417, 418])
    # A missing computed operand stays missing even when its declared name is physically present.
    by_reservation = {"computedFields": {"available": "$reserved"}}
    for predicate, expected_ids in [
        ({"exists": {"path": "available"}}, [417, 433]),
        ({"equals": {"path": "available", "value": None}}, [433]),
        ({"in": {"path": "available", "value": [17, 23]}}, [417]),
        ({"in": {"path": ["available", "capacity"], "value": [12, 17]}}, [417, 418]),
        ({"compound": {"mustNot": [{"exists": {"path": "available"}}]}}, [418]),
    ]:
        stage = {**by_reservation, **predicate, "sort": {"_id": 1}, "returnStoredSource": True}
        rows = list(collection.aggregate([{"$search": {"index": "pickup", **stage}}]))
        assert [row["_id"] for row in rows] == expected_ids, (predicate, rows)
        for owner in owners:
            assert direct_hits(client, owner.index_id, stage) == rows

    # In a self-join, declarations belong to the local request. The foreign key and
    # foreign predicate must still see the indexed value even when its name is shadowed.
    joined = {
        "computedFields": {"available": -1},
        "compound": {
            "filter": [
                {
                    "join": {
                        "localField": "capacity",
                        "foreignField": "available",
                        "operator": {"equals": {"path": "available", "value": 12}},
                    }
                }
            ]
        },
        "returnStoredSource": True,
    }
    # The pinned join searcher disables its query cache. Explaining this hit must
    # preserve the short circuit in the non-scoring group.
    scored_join = {
        **joined,
        "index": "pickup",
        "computedFields": {**joined["computedFields"], "invalidRatio": {"$divide": [1, 0]}},
        "scoreDetails": True,
        "compound": {
            "must": [{"exists": {"path": "capacity"}}],
            "filter": [
                *joined["compound"]["filter"],
                {
                    "compound": {
                        "should": [
                            {"exists": {"path": "capacity"}},
                            {"exists": {"path": "invalidRatio"}},
                        ]
                    }
                },
            ],
        },
    }
    project_scores = {
        "$project": {
            "score": {"$meta": "searchScore"},
            "detail": {"$meta": "searchScoreDetails"},
        }
    }
    explained = list(collection.aggregate([{"$search": scored_join}, project_scores]))
    assert [row["_id"] for row in explained] == [418], explained
    assert explained[0]["score"] == explained[0]["detail"]["value"], explained

    def confirmed(details):
        labels = [details["description"]] if details["description"].startswith("confirmed ") else []
        for child in details.get("details", []):
            labels.extend(confirmed(child))
        return labels

    assert confirmed(explained[0]["detail"]) == ["confirmed should[0]"], explained
    # The translator groups indexed paths after computed alternatives. Keep the
    # original index when a single path wins and identify a combined posting as a group.
    for paths, lower, label in [
        (["available", "capacity"], 0, "confirmed path[1]"),
        (["capacity", "available"], 0, "confirmed path[0]"),
        (["capacity", "available", "reserved"], 0, "confirmed indexed paths"),
        (["reserved", "available"], -2, "confirmed path[1]"),
    ]:
        stage = {
            **scored_join,
            "compound": {
                **scored_join["compound"],
                "filter": [*joined["compound"]["filter"], {"range": {"path": paths, "gt": lower}}],
            },
        }
        rows = list(collection.aggregate([{"$search": stage}, project_scores]))
        assert [row["_id"] for row in rows] == [418], rows
        assert rows[0]["score"] == rows[0]["detail"]["value"], rows
        assert confirmed(rows[0]["detail"]) == [label], rows

    filter_only = {
        "index": "pickup",
        **by_reservation,
        "compound": {"filter": [{"equals": {"path": "available", "value": 17}}]},
        "scoreDetails": True,
    }
    explained_filter = list(collection.aggregate([{"$search": filter_only}, project_scores]))
    assert [row["_id"] for row in explained_filter] == [417], explained_filter
    assert explained_filter[0]["score"] == explained_filter[0]["detail"]["value"] == 0

    rejected = {**joined, "computedFields": {"capacity": 1}}
    rows = list(collection.aggregate([{"$search": {"index": "pickup", **joined}}]))
    assert [row["_id"] for row in rows] == [418], rows
    foreign_range = {
        **joined["compound"]["filter"][0]["join"],
        "operator": {"range": {"path": "available", "gt": -0.0, "lte": 0.0}},
    }
    empty_join = {**joined, "compound": {"filter": [{"join": foreign_range}]}}
    assert list(collection.aggregate([{"$search": {"index": "pickup", **empty_join}}])) == []
    try:
        list(collection.aggregate([{"$search": {"index": "pickup", **rejected}}]))
    except OperationFailure as exc:
        assert "computed field capacity" in str(exc), exc
    else:
        raise AssertionError("Search accepted a virtual local join key")
    for owner in owners:
        assert direct_hits(client, owner.index_id, joined) == rows
        assert direct_hits(client, owner.index_id, empty_join) == []
        try:
            direct_hits(client, owner.index_id, rejected)
        except grpc.RpcError as exc:
            assert exc.code() == grpc.StatusCode.INVALID_ARGUMENT, exc
            assert "computed field capacity" in exc.details(), exc
        else:
            raise AssertionError("direct search accepted a virtual local join key")

    # Reverse the tie-break so that rounding adjacent int64 keys through double changes the order.
    precise = {
        "computedFields": {
            "dispatchKey": {
                "$cond": [
                    {"$gt": ["$capacity", 20]},
                    Int64(2**53 + 1),
                    {"$cond": [{"$lt": ["$capacity", 10]}, float(2**53), Int64(2**53 + 2)]},
                ]
            }
        },
        "exists": {"path": "capacity"},
        "sort": {"dispatchKey": 1, "_id": -1},
        "returnStoredSource": True,
    }
    check_token_pages(collection, precise, [433, 417, 418])
    for owner in owners:
        assert [row["_id"] for row in direct_hits(client, owner.index_id, precise)] == [
            433,
            417,
            418,
        ]

    # Both hits have the same root ID. A continuation must distinguish their child keys.
    siblings = {
        "returnScope": {"path": "windows"},
        "returnStoredSource": True,
        "hasRoot": {"operator": {"equals": {"path": "capacity", "value": 12}}},
    }
    for key in ("windows.freePlaces", "windows.openCopy"):
        stage = {**siblings, "sort": {key: 1}}
        if key == "windows.openCopy":
            stage["computedFields"] = {key: CHILD_FREE_PLACES}
        check_token_pages(collection, stage, [7, 9], identity="freePlaces")

    # Read a grandchild, its immediate ancestor and its root from three different Lucene IDs.
    # An identically numbered bay belongs to a different root and must stay excluded.
    bay = {
        "computedFields": {
            **definitions["computedFields"],
            "windows.bays.ordinal": {"$add": ["$windows.bays.number", 1]},
        },
        "returnScope": {"path": "windows.bays"},
        "returnStoredSource": True,
        "compound": {
            "filter": [
                {"hasRoot": {"operator": {"range": {"path": "available", "lt": -20}}}},
                {
                    "hasAncestor": {
                        "ancestorPath": "windows",
                        "operator": {"range": {"path": "windows.openCopy", "gte": 7}},
                    }
                },
                {"range": {"path": "windows.bays.ordinal", "gte": 3}},
            ]
        },
    }
    bay_rows = list(collection.aggregate([{"$search": {"index": "pickup", **bay}}]))
    assert [row["number"] for row in bay_rows] == [2], bay_rows
    for owner in owners:
        assert direct_hits(client, owner.index_id, bay) == bay_rows

    explanation = collection.database.command(
        "explain",
        {
            "aggregate": collection.name,
            "pipeline": [{"$search": {"index": "pickup", **bay}}],
            "cursor": {},
        },
        verbosity="executionStats",
    )

    def parent_joins(node):
        if isinstance(node, dict):
            if node.get("type") == "WrappedToChildBlockJoinQuery":
                yield node["args"]["query"]
            for value in node.values():
                yield from parent_joins(value)
        elif isinstance(node, list):
            for value in node:
                yield from parent_joins(value)

    assert len(list(parent_joins(explanation))) >= 2, explanation

    meta = {
        **definitions,
        **facet,
        "facet": {**facet["facet"], "operator": same_child("windows.openCopy")},
    }
    assert list(collection.aggregate([{"$searchMeta": {"index": "pickup", **meta}}])) == [
        expected_meta
    ]

    for owner in owners:
        page = client.search(
            api.QueryRequest(index_id=owner.index_id, query_bson=encode_bson(shadow), batch_size=1)
        )
        assert page.cursor_id, page
        first = decode_bson(page.batch_bson)["results"]
        assert [row["storedSource"] for row in first] == expected[:1], first
        # Interleave a different binding and a plain query while the first cursor is pinned.
        rebound = {
            "computedFields": {"available": "$capacity"},
            "range": {"path": "available", "gt": 22},
            "returnStoredSource": True,
        }
        assert [row["_id"] for row in direct_hits(client, owner.index_id, rebound)] == [417]
        assert direct_hits(client, owner.index_id, virtual) == native
        assert [row["_id"] for row in direct_hits(client, owner.index_id, physical)] == [
            418,
            433,
            417,
        ]
        rest = []
        while page.cursor_id:
            page = client.get_more(api.GetMoreRequest(cursor_id=page.cursor_id, batch_size=1))
            rest.extend(row["storedSource"] for row in decode_bson(page.batch_bson)["results"])
        assert rest == expected[1:], rest
        reply = client.search_meta(
            api.SearchMetaRequest(target_index_id=owner.index_id, query_bson=encode_bson(meta))
        )
        assert decode_bson(reply.metadata_bson) == expected_meta


def check_field_compatibility(client, collection, wait_for, *, computed_fields=False):
    collection.insert_many(DOCUMENTS)
    collection.create_search_index({"name": "pickup", "definition": DEFINITION})
    wait_for(
        "pickup search index and replicated rows",
        lambda: list(
            collection.aggregate(
                [
                    {
                        "$searchMeta": {
                            "index": "pickup",
                            "exists": {"path": "capacity"},
                            "count": {"type": "total"},
                        }
                    }
                ]
            )
        ),
        lambda rows: bool(rows) and rows[0]["count"]["total"] == len(DOCUMENTS),
    )
    index = next(
        i
        for i in client.list_indexes(api.ListIndexesRequest()).indexes
        if i.namespace.database == collection.database.name
        and i.namespace.collection_name == collection.name
        and i.name == "pickup"
    )
    push = client.create_index(
        api.CreateIndexRequest(
            name="pickup-control",
            type=api.INDEX_TYPE_SEARCH,
            definition_bson=encode_bson(DEFINITION),
        )
    )
    wait_for(
        "push pickup index",
        lambda: client.get_index(api.GetIndexRequest(index_id=push.index_id)).queryable,
    )
    client.upsert_many(push.index_id, DOCUMENTS, concern="visible")
    before = {owner.index_id: catalog_state(client, owner.index_id) for owner in (index, push)}

    oracle = list(
        collection.aggregate(
            [
                {"$project": {"expected": FREE_PLACES, "available": 1}},
                {"$match": {"$expr": {"$ne": ["$available", "$expected"]}}},
            ]
        )
    )
    assert not oracle, oracle
    ready_order = list(
        collection.aggregate([{"$set": {"readyAt": READY_AT}}, {"$sort": {"readyAt": 1, "_id": 1}}])
    )
    assert [row["_id"] for row in ready_order] == [433, 417, 418], ready_order
    order = {"available": -1, "opensAt": 1, "_id": 1}
    cases = [
        ("sorted by physical number and date", AVAILABLE, [418, 433, 417]),
        ("same child and parent deduplication", SAME_CHILD, [418]),
        ("explicit null", {"equals": {"path": "reserved", "value": None}}, [433]),
        ("presence including null", {"exists": {"path": "reserved"}}, [433, 417]),
        ("numeric membership", {"in": {"path": "available", "value": [7]}}, [433, 417]),
        (
            "indexed field outside stored source",
            {"text": {"path": "label", "query": "pickup"}},
            [418, 433, 417],
        ),
    ]
    for label, operator, expected in cases:
        body = {**operator, "sort": order, "returnStoredSource": True}
        native = list(collection.aggregate([{"$search": {"index": "pickup", **body}}], batchSize=1))
        assert [row["_id"] for row in native] == expected, (label, native)
        assert all("label" not in row for row in native), (label, native)
        assert all(row["dispatchNote"] == "east" for row in native if row["_id"] == 417)
        for owner in (index, push):
            assert direct_hits(client, owner.index_id, body) == native, (label, owner.index_id)
        if computed_fields:
            unused = {**body, "computedFields": {"slotsCopy": FREE_PLACES}}
            assert (
                list(collection.aggregate([{"$search": {"index": "pickup", **unused}}])) == native
            )
            for owner in (index, push):
                assert direct_hits(client, owner.index_id, unused) == native, (
                    label,
                    owner.index_id,
                )

    check_token_pages(collection, {**AVAILABLE, "sort": order}, [418, 433, 417])

    meta = {
        "facet": {
            "operator": SAME_CHILD,
            "facets": {
                "byOpening": {"type": "date", "path": "opensAt", "boundaries": [OPEN, LATE]},
            },
        },
        "count": {"type": "total"},
    }
    expected_meta = {
        "count": {"total": Int64(1)},
        "facet": {
            "byOpening": {
                "buckets": [
                    {"_id": OPEN, "count": Int64(1)},
                ]
            }
        },
    }
    native_meta = list(collection.aggregate([{"$searchMeta": {"index": "pickup", **meta}}]))
    assert native_meta == [expected_meta], native_meta
    if computed_fields:
        check_virtual_fields(client, collection, (index, push), order, meta, expected_meta)
    for owner in (index, push):
        reply = client.search_meta(
            api.SearchMetaRequest(target_index_id=owner.index_id, query_bson=encode_bson(meta))
        )
        result = decode_bson(reply.metadata_bson)
        assert result == expected_meta and isinstance(result["count"]["total"], Int64), result
        generation, revision, _ = before[owner.index_id]
        assert catalog_state(client, owner.index_id) == before[owner.index_id]
        exported = client.get_index_mappings(
            api.GetIndexMappingsRequest(index_id=owner.index_id, generation_id=generation)
        )
        assert (exported.generation_id, exported.active_revision) == (generation, revision)
        mapping = json.loads(exported.mappings_json)
        assert "available" in mapping["fields"], mapping
        assert {"slotsCopy", "readyAt", "dispatchNote"}.isdisjoint(mapping["fields"]), mapping
        assert "openCopy" not in mapping["fields"]["windows"]["fields"], mapping
        fields = wait_for(
            "physical pickup field statistics",
            lambda owner=owner: client.get_index_field_stats(
                api.GetIndexFieldStatsRequest(
                    index_id=owner.index_id,
                    paths=["available", "dispatchNote", "slotsCopy", "readyAt", "windows.openCopy"],
                )
            ),
            lambda stats: stats.state == api.STATS_COLLECTION_STATE_READY,
        )
        assert [(f.path, f.configured, f.observed) for f in fields.fields] == [
            ("available", True, True)
        ], fields
        assert (
            fields.index_stats.document_count == 3
            and fields.index_stats.lucene_document_count == 11
        ), fields

    # The write selector shares operator translation. Only take a preview on the push-owned copy.
    preview = client.delete_by_query(
        api.DeleteByQueryRequest(
            index_id=push.index_id,
            search_query_bson=encode_bson(SAME_CHILD),
            dry_run=True,
        )
    )
    assert preview.dry_run and preview.matched_count == 1 and preview.processed_count == 0, preview
    try:
        client.delete_by_query(
            api.DeleteByQueryRequest(
                index_id=push.index_id,
                dry_run=True,
                search_query_bson=encode_bson(
                    {"computedFields": {"slotsCopy": FREE_PLACES}, **SAME_CHILD}
                ),
            )
        )
    except grpc.RpcError as error:
        assert error.code() == grpc.StatusCode.INVALID_ARGUMENT, error
    else:
        raise AssertionError("Delete selector accepted a Search stage option")

    collection.update_one(
        {"_id": 417}, {"$set": {"windows": [{"capacity": 24, "reserved": 16, "freePlaces": 8}]}}
    )
    body = {**SAME_CHILD, "returnStoredSource": True, "sort": order}
    wait_for(
        "changed child block becomes visible",
        lambda: [r["_id"] for r in direct_hits(client, index.index_id, body)],
        lambda ids: ids == [418, 417],
    )
    assert [r["_id"] for r in direct_hits(client, push.index_id, body)] == [418]
    child_source = {
        "returnScope": {"path": "windows"},
        "equals": {"path": "windows.capacity", "value": 26},
        "returnStoredSource": True,
    }

    def child_reservations(owner):
        return [r["reserved"] for r in direct_hits(client, owner.index_id, child_source)]

    assert child_reservations(index) == child_reservations(push) == [17]
    collection.update_one({"_id": 418}, {"$set": {"windows.1.reserved": 25}})
    wait_for(
        "stored-only change visible in returned child",
        lambda: child_reservations(index),
        lambda reservations: reservations == [25],
    )
    assert child_reservations(push) == [17]
    if computed_fields:
        computed_child = {
            "computedFields": {"windows.openCopy": CHILD_FREE_PLACES},
            **same_child("windows.openCopy"),
            "returnStoredSource": True,
            "sort": order,
        }
        assert [r["_id"] for r in direct_hits(client, index.index_id, computed_child)] == [418, 417]
        # The first window still qualifies. Changing only its stored input now removes the parent.
        collection.update_one({"_id": 418}, {"$set": {"windows.0.reserved": 23}})
        wait_for(
            "stored-only child updates reach computed queries",
            lambda: [r["_id"] for r in direct_hits(client, index.index_id, computed_child)],
            lambda ids: ids == [417],
        )
        assert [r["_id"] for r in direct_hits(client, index.index_id, body)] == [418, 417]
        assert [r["_id"] for r in direct_hits(client, push.index_id, computed_child)] == [418]
        check_late_cursor_failure(client, wait_for)
        check_sorted_computed_scores(collection, wait_for)
