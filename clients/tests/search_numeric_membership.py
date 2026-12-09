"""Compare Search numeric filters and counts with MongoDB on the same stored BSON values."""

from datetime import datetime
from time import monotonic, sleep

from bson import Int64
from pymongo.errors import OperationFailure


def check_numeric_membership(collection):
    gap = 2**53
    lo, hi = -(2**63), 2**63 - 1
    integers = [lo, -gap - 1, -1, 0, 1, gap, gap + 1, gap + 2, hi]
    doubles = [
        float("-inf"),
        -float(gap),
        -1.5,
        -0.0,
        0.0,
        float(gap),
        float(gap + 2),
        float("inf"),
        float("nan"),
    ]
    collection.insert_many(
        [
            {"_id": i - 4, "i": Int64(n), "d": d, "factor": 3, "unit": 1.0}
            for i, (n, d) in enumerate(zip(integers, doubles))
        ]
    )
    number = {"type": "number", "representation": "int64"}
    fields = {"i": number, "d": {"type": "number", "representation": "double"}, "_id": number}
    for partitions in (1, 2):
        index = f"numbers{partitions}"
        definition = {
            "numPartitions": partitions,
            "storedSource": True,
            "mappings": {"dynamic": False, "fields": fields},
        }
        collection.database.command(
            {
                "createSearchIndexes": collection.name,
                "indexes": [{"name": index, "definition": definition}],
            }
        )

        def ids(pipeline):
            return sorted(doc["_id"] for doc in collection.aggregate(pipeline, batchSize=1))

        deadline = monotonic() + 120
        while True:
            try:
                if len(ids([{"$search": {"index": index, "exists": {"path": "_id"}}}])) == len(
                    integers
                ):
                    break
            except OperationFailure as exc:
                if not any(
                    state in str(exc) for state in ("UNKNOWN", "NOT_STARTED", "INITIAL_SYNC")
                ):
                    raise
            if monotonic() >= deadline:
                raise TimeoutError(f"{index} did not return all fixture documents")
            sleep(0.5)

        def check(operator, predicate, *, index=index, **options):
            stage = {"index": index, **options, **operator, "count": {"type": "total"}}
            expected = ids([{"$match": {"$expr": predicate}}])
            hits = ids([{"$search": stage}])
            metadata = list(collection.aggregate([{"$searchMeta": stage}]))
            assert hits == expected, (stage, hits, expected)
            assert metadata[0]["count"]["total"] == len(expected), (stage, metadata, expected)

        for column, operands in (
            ("i", [1.5, -1.5, 0.5, -0.5, 1.0, float(gap), float("inf"), float("nan")]),
            ("d", [Int64(gap + 1), Int64(lo), Int64(hi), float("inf"), float("nan")]),
        ):
            for operand in operands:
                for path, declarations in [
                    (column, {}),
                    ("v", {"computedFields": {"v": "$" + column}}),
                ]:
                    check(
                        {"in": {"path": path, "value": [operand]}},
                        {"$in": ["$" + column, [operand]]},
                        **declarations,
                    )
                    check(
                        {"equals": {"path": path, "value": operand}},
                        {"$eq": ["$" + column, operand]},
                        **declarations,
                    )

        for column, boundary in [
            ("i", float(gap)),
            ("i", -float(gap)),
            ("i", float(hi)),
            ("d", Int64(gap + 1)),
            ("d", Int64(-gap - 1)),
            ("d", Int64(hi)),
        ]:
            for op in ("gt", "gte", "lt", "lte"):
                # The physical Search range has a distinct native NaN ordering.
                eligible = {"$ne": ["$" + column, float("nan")]}
                check(
                    {
                        "compound": {
                            "filter": [{"range": {"path": column, op: boundary}}],
                            "mustNot": [{"equals": {"path": column, "value": float("nan")}}],
                        }
                    },
                    {"$and": [eligible, {"$" + op: ["$" + column, boundary]}]},
                )

        for zero in (0, 0.0, -0.0):
            check(
                {"range": {"path": "v", "gte": float("nan"), "lte": zero}},
                {"$lte": ["$d", zero]},
                computedFields={"v": "$d"},
            )
        finite_or_infinite = {
            "$and": [{"$gte": ["$d", float("-inf")]}, {"$lte": ["$d", float("inf")]}]
        }
        halves = [
            {"range": {"path": "d", "gte": float("-inf")}},
            {"range": {"path": "d", "lte": float("inf")}},
        ]
        for ordered in (halves, list(reversed(halves))):
            for declarations in ({}, {"computedFields": {"unused": 1}}):
                check({"compound": {"filter": ordered}}, finite_or_infinite, **declarations)

        expression = {"$multiply": ["$i", "$factor", "$unit"]}
        product = next(
            collection.aggregate(
                [{"$match": {"i": Int64(gap + 1)}}, {"$project": {"v": expression}}]
            )
        )["v"]
        for op in ("equals", "range"):
            args = {"value": product} if op == "equals" else {"gte": product, "lte": product}
            check(
                {op: {"path": "product", **args}},
                {"$eq": [expression, product]},
                computedFields={"product": expression},
            )
        for null_expr in (
            {"$multiply": [None, "$i"]},
            {"$divide": [None, "$i"]},
            {"$subtract": [None, datetime(2030, 1, 1)]},
        ):
            check(
                {"range": {"path": "v", "gte": datetime(2030, 1, 1)}},
                {"$gte": [null_expr, datetime(2030, 1, 1)]},
                computedFields={"v": null_expr},
            )
