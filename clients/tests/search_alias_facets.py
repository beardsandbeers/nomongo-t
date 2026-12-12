"""Numeric facets over both BSON spellings of a dotted path, compared across index layouts."""

from time import monotonic, sleep

from bson import Int64
from pymongo.errors import OperationFailure

INT64 = {"type": "number", "representation": "int64"}
DOUBLE = {"type": "number"}
DOUBLE_AND_FACET = [{"type": "number"}, {"type": "numberFacet"}]
INT64_AND_FACET = [INT64, {"type": "numberFacet", "representation": "int64"}]
# Each mapping co-declares an identical number and numberFacet on one spelling. The first and
# third used to lose every document whose value came from the co-declared spelling.
ORIENTATIONS = [
    (INT64, DOUBLE_AND_FACET),
    (DOUBLE_AND_FACET, INT64),
    (DOUBLE, INT64_AND_FACET),
    (INT64_AND_FACET, DOUBLE),
]
B = 2**53


def check_alias_facets(collection):
    """Rows A-F have int32 IDs; a split at _id 0 puts rows from both partitions on each shard."""
    collection.insert_many(
        [
            {"_id": -1, "a.b": 2, "m": 1, "p.q": Int64(B)},
            {"_id": 3, "a": {"b": 3}, "m": 3, "p": {"q": float(B + 2)}},
            {"_id": -3, "a.b": 1, "a": {"b": 4}, "m": 100},
            {"_id": 1, "a": {"b": 8}, "a.b": 4, "m": 200},
            {"_id": 5, "a": {"b": 8}, "m": 7},
            {"_id": -4, "m": 9},
        ]
    )
    for partitions in (1, 2):
        for number, (literal, nested) in enumerate(ORIENTATIONS):
            index = f"aliases{partitions}_{number}"
            fields = {
                "_id": INT64,
                "m": DOUBLE,
                "a.b": literal,
                "a": {"type": "document", "fields": {"b": nested}},
                "p.q": literal,
                "p": {"type": "document", "fields": {"q": nested}},
            }
            definition = {
                "numPartitions": partitions,
                "mappings": {"dynamic": False, "fields": fields},
            }
            collection.database.command(
                {
                    "createSearchIndexes": collection.name,
                    "indexes": [{"name": index, "definition": definition}],
                }
            )
            wait_for_rows(collection, index, 6)
            check_index(collection, index)


def wait_for_rows(collection, index, count):
    deadline = monotonic() + 120
    while True:
        try:
            stage = {"index": index, "range": {"path": "m", "gte": 0}}
            if len(list(collection.aggregate([{"$search": stage}]))) == count:
                return
        except OperationFailure as exc:
            if not any(s in str(exc) for s in ("UNKNOWN", "INITIAL_SYNC", "NOT_STARTED")):
                raise
        if monotonic() >= deadline:
            raise TimeoutError(f"{index} did not return all fixture documents")
        sleep(0.5)


def check_index(collection, index):
    def meta(facets, operator=None, *, search=False):
        stage = {"index": index, "count": {"type": "total"}, "facet": {"facets": facets}}
        if operator:
            stage["facet"]["operator"] = operator
        if search:
            pipeline = [{"$search": stage}, {"$limit": 1}, {"$replaceWith": "$$SEARCH_META"}]
        else:
            pipeline = [{"$searchMeta": stage}]
        (result,) = collection.aggregate(pipeline)
        return result

    def facet(path, boundaries, **rest):
        return {
            "type": "number",
            "path": path,
            "boundaries": boundaries,
            "default": "other",
            **rest,
        }

    edges = [0, 5, 10]
    count = {"type": "count"}
    buckets = meta({"f": facet("a.b", edges)})["facet"]["f"]["buckets"]
    assert [(b["_id"], b["count"]) for b in buckets] == [(0, 4), (5, 2), ("other", 1)], buckets

    # Rows C and D have two grouping values, so sum and average skip them.
    metrics = {"n": count, "s": {"type": "sum", "path": "m"}, "v": {"type": "avg", "path": "m"}}
    buckets = meta({"f": facet("a.b", edges, aggregations=metrics)})["facet"]["f"]["buckets"]
    assert [(b["_id"], b["n"], b["s"], b["v"]) for b in buckets] == [
        (0, 4, 4, 2),
        (5, 2, 7, 7),
        ("other", 1, 9, 9),
    ], buckets

    leaf = facet("a.b", edges, aggregations={"n": count})
    parents = {
        "type": "number",
        "path": "_id",
        "boundaries": [-10, 0, 10],
        "facets": {"leaf": leaf},
    }
    for search in (False, True):
        result = meta({"f": parents}, search=search)
        assert result["count"]["total"] == 6, result
        nested = [
            (b["_id"], b["count"]["total"], [(c["_id"], c["n"]) for c in b["leaf"]["buckets"]])
            for b in result["facet"]["f"]["buckets"]
        ]
        assert nested == [
            (-10, 3, [(0, 2), (5, 0), ("other", 1)]),
            (0, 3, [(0, 2), (5, 2), ("other", 0)]),
        ], (search, nested)

    for operator, expected in (
        ({"range": {"path": "_id", "lt": 0}}, [2, 0, 1]),
        ({"range": {"path": "_id", "gte": 0}}, [2, 2, 0]),
    ):
        buckets = meta({"f": leaf}, operator)["facet"]["f"]["buckets"]
        assert [b["n"] for b in buckets] == expected, (operator, buckets)

    # An int64 key at 2^53 and a double at 2^53+2 land in the first bucket and the default.
    # The router builds these keys before any shard binds the index.
    large = [Int64(B), Int64(B + 1), Int64(B + 2)]
    only_large = {"in": {"path": "_id", "value": [-1, 3]}}
    for aggregations, key in (({}, "count"), ({"aggregations": {"n": count}}, "n")):
        result = meta({"f": facet("p.q", large, **aggregations)}, only_large)
        buckets = result["facet"]["f"]["buckets"]
        assert [(b["_id"], b[key]) for b in buckets] == [(B, 1), (B + 1, 0), ("other", 1)], buckets
        assert [type(b["_id"]) for b in buckets] == [Int64, Int64, str], buckets
