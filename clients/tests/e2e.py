#!/usr/bin/env python3
"""Exercise every RPC through each native client against a real standalone process.

Run with the Python client installed. Builds are explicit: this suite never downloads tools.
"""

import argparse
import base64
import hashlib
import json
import os
import re
import secrets
import selectors
import shlex
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path

import bson
import grpc
from bson import Int64
from bson.json_util import loads
from mongot_standalone import Client, api

ROOT = Path(__file__).resolve().parents[2]
PROTO = ROOT / "src/proto/standalone/v1/standalone.proto"
CLIENT_VERSION = json.loads((ROOT / "clients/node/package.json").read_text())["version"]
RPC_NAMES = set(re.findall(r"\brpc (\w+)\(", PROTO.read_text()))


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def encoded(document):
    return base64.b64encode(bson.encode(document)).decode("ascii")


def decoded(value):
    return bson.decode(base64.b64decode(value))


class Driver:
    def __init__(self, language, environment, logs):
        self.language = language
        self.called = set()
        commands = {
            "python": [sys.executable, "-m", "mongot_standalone.cli"],
            "java": [
                "java",
                "-jar",
                str(ROOT / f"clients/java/target/standalone-client-{CLIENT_VERSION}.jar"),
            ],
            "node": ["node", str(ROOT / "clients/node/dist/cli.js")],
            "rust": [str(ROOT / "clients/rust/target/debug/mongot-standalone-client")],
        }
        override = os.environ.get("MONGOT_" + language.upper() + "_COMMAND")
        command = shlex.split(override) if override else commands[language]
        self.stderr = (logs / (language + "-" + uuid.uuid4().hex + ".log")).open("w")
        self.process = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.stderr,
            env=environment,
            text=True,
            bufsize=1,
        )
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)

    def call(self, method, request=None, error=None):
        check(method in RPC_NAMES, f"Unknown RPC {method}")
        self.called.add(method)
        # These functional scenarios query immediately after mutation. Exercise explicit visibility.
        if method in ("Upsert", "Delete", "DeleteByQuery"):
            request = dict(request or {})
            request.setdefault("writeConcern", "DOCUMENT_WRITE_CONCERN_VISIBLE")
        self.process.stdin.write(json.dumps({"method": method, "request": request or {}}) + "\n")
        self.process.stdin.flush()
        if not self.selector.select(timeout=45):
            raise TimeoutError(
                f"{self.language} {method} produced no response; inspect {self.stderr.name}"
            )
        line = self.process.stdout.readline()
        check(
            bool(line),
            f"{self.language} exited ({self.process.poll()}); inspect {self.stderr.name}",
        )
        result = json.loads(line)
        if error:
            check(
                result.get("error", {}).get("code") == error,
                f"{self.language} {method}: expected {error}, got {result}",
            )
            return result["error"]
        check("response" in result, f"{self.language} {method}: {result}")
        return result["response"]

    def close(self):
        self.selector.close()
        self.process.stdin.close()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        self.process.stdout.close()
        self.stderr.close()
        check(
            self.process.returncode == 0, f"{self.language} exited with {self.process.returncode}"
        )

    def __enter__(self):
        return self

    def __exit__(self, *_):
        try:
            self.close()
        except Exception:
            if not _ or _[0] is None:
                raise


class Server:
    def __init__(self, launcher, directory, plaintext):
        self.launcher = str(Path(launcher).resolve())
        packaged_schema = Path(self.launcher).parent / "standalone.proto"
        if packaged_schema.exists():
            check(
                packaged_schema.read_bytes() == PROTO.read_bytes(),
                "Packaged server schema differs from the clients' schema",
            )
        self.directory = directory
        self.process = None
        self.log = None
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            self.address = f"127.0.0.1:{probe.getsockname()[1]}"
        self.environment = dict(os.environ, MONGOT_ADDRESS=self.address, MONGOT_TIMEOUT="20")
        for key in ("MONGOT_CA", "MONGOT_TOKEN_FILE"):
            self.environment.pop(key, None)
        transport = ""
        if not plaintext:
            ca = directory / "server.crt"
            key = directory / "server.key"
            token = directory / "admin.token"
            token.write_text(secrets.token_hex(32) + "\n")
            token.chmod(0o600)
            subprocess.run(
                [
                    "openssl",
                    "req",
                    "-x509",
                    "-newkey",
                    "rsa:2048",
                    "-nodes",
                    "-keyout",
                    str(key),
                    "-out",
                    str(ca),
                    "-days",
                    "2",
                    "-subj",
                    "/CN=localhost",
                    "-addext",
                    "subjectAltName=DNS:localhost,IP:127.0.0.1",
                    "-addext",
                    "basicConstraints=critical,CA:FALSE",
                    "-addext",
                    "keyUsage=critical,digitalSignature,keyEncipherment",
                    "-addext",
                    "extendedKeyUsage=serverAuth",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.environment.update(MONGOT_CA=str(ca), MONGOT_TOKEN_FILE=str(token))
            transport = f"""    tls:
      certificate: {json.dumps(str(ca))}
      privateKey: {json.dumps(str(key))}
    principals:
      - name: admin
        tokenFile: {json.dumps(str(token))}
        roles: [catalog, write, query]
        indexes: ['*']
"""
        self.config = directory / "standalone.yaml"
        self.config.write_text(f"""mode: standalone
storage:
  dataPath: {json.dumps(str(directory / "data"))}
server:
  grpc:
    address: {self.address}
{transport}ingestion:
  commitIntervalMillis: 100
querying:
  refreshIntervalMillis: 100
""")

    def start(self):
        self.log = (self.directory / ("server-" + uuid.uuid4().hex + ".log")).open("w")
        environment = dict(os.environ, JAVA_TOOL_OPTIONS="-Xms128m -Xmx2g")
        self.process = subprocess.Popen(
            [self.launcher, "--config", str(self.config)],
            stdout=self.log,
            stderr=subprocess.STDOUT,
            env=environment,
        )
        deadline = time.monotonic() + 90
        with Client(
            self.address,
            ca_file=self.environment.get("MONGOT_CA"),
            token_file=self.environment.get("MONGOT_TOKEN_FILE"),
            timeout=2,
        ) as client:
            while time.monotonic() < deadline:
                check(self.process.poll() is None, f"Server exited; inspect {self.log.name}")
                try:
                    if client.get_status(api.GetStatusRequest()).management_ready:
                        return
                except grpc.RpcError:
                    pass
                time.sleep(0.1)
        raise TimeoutError(f"Server did not become ready; inspect {self.log.name}")

    def stop(self):
        if self.process is not None and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=5)
                raise TimeoutError("Server failed to shut down cleanly")
        if self.log:
            self.log.close()

    def __enter__(self):
        try:
            self.start()
        except BaseException:
            self.stop()
            raise
        return self

    def __exit__(self, *_):
        self.stop()


def ready(client, index_id, revision=1):
    until = time.monotonic() + 60
    while time.monotonic() < until:
        index = client.call("GetIndex", {"indexId": index_id})
        check(not index.get("failureMessage"), f"Index failed: {index}")
        if (
            index.get("lifecycleState") == "READY"
            and int(index.get("activeRevision", 0)) == revision
        ):
            return index
        time.sleep(0.05)
    raise TimeoutError(f"Index {index_id} did not reach revision {revision}")


def batch_results(response):
    return decoded(response["batchBson"])["results"]


def search(client, index, term, path="title", *, stored=False, size=100, generation=None):
    expression = {"text": {"path": path, "query": term}}
    if stored:
        expression["returnStoredSource"] = True
    request = {"indexId": index["indexId"], "batchSize": size, "queryBson": encoded(expression)}
    if generation:
        request["generationId"] = generation
    return client.call("Search", request)


def all_results(client, response):
    generation = response["generationId"]
    results = batch_results(response)
    while int(response.get("cursorId", 0)):
        response = client.call("GetMore", {"cursorId": str(response["cursorId"]), "batchSize": 1})
        check(response["generationId"] == generation, "Cursor changed generation")
        results.extend(batch_results(response))
    return results


def ids(results):
    return {row["_id"] if "_id" in row else row["storedSource"]["_id"] for row in results}


def field_stats(client, index_id, *, page_size=100, paths=None):
    request = {"indexId": index_id, "pageSize": page_size, "paths": paths or []}
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        response = client.call("GetIndexFieldStats", request)
        if response.get("state") == "STATS_COLLECTION_STATE_READY":
            return response
        time.sleep(0.05)
    raise TimeoutError("Field statistics did not finish")


def verify_stats(client, index, expected_docs):
    response = client.call("GetIndexStats", {"indexId": index["indexId"], "refresh": True})
    check(int(response.get("documentCount", "0")) == expected_docs, "Wrong logical document count")
    size = int(response.get("indexSizeBytes", "0"))
    check(size > 0, "No snapshot storage bytes reported")
    check(
        abs(response["averageIndexBytesPerDocument"] - size / expected_docs) < 0.000001,
        "Incorrect average bytes per document",
    )
    fields = field_stats(client, index["indexId"])
    total = int(fields.get("totalAttributedDiskBytes", "0"))
    shared = int(fields.get("sharedDiskBytes", "0"))
    unknown = int(fields.get("unattributedDiskBytes", "0"))
    check(
        total + shared + unknown == int(fields["indexStats"]["indexSizeBytes"]),
        "Storage ledger does not reconcile",
    )
    check(
        sum(int(row["attributedDiskBytes"].get("value", "0")) for row in fields.get("fields", []))
        == total,
        "Field attributed totals do not match global attributed bytes",
    )
    first = field_stats(client, index["indexId"], page_size=1)
    check(bool(first.get("nextPageToken")), "Field statistics did not paginate")
    next_page = client.call(
        "GetIndexFieldStats",
        {"indexId": index["indexId"], "pageSize": 1, "pageToken": first["nextPageToken"]},
    )
    check(
        next_page["indexStats"]["snapshotId"] == first["indexStats"]["snapshotId"],
        "Pagination changed snapshot",
    )
    client.call(
        "GetIndexFieldStats",
        {"indexId": index["indexId"], "pageSize": 2, "pageToken": first["nextPageToken"]},
        error="INVALID_ARGUMENT",
    )
    selected = field_stats(client, index["indexId"], paths=["title"])
    check(
        [row["path"] for row in selected.get("fields", [])] == ["title"], "Field path filter failed"
    )
    check(
        selected.get("totalAttributedDiskBytes", "0")
        == fields.get("totalAttributedDiskBytes", "0"),
        "Filtering changed the global storage ledger",
    )
    return first["nextPageToken"]


def exercise_joins(client, name):
    account_definition = {
        "numPartitions": 2,
        "mappings": {
            "dynamic": False,
            "fields": {
                "accountKey": {"type": "token"},
                "managerKey": {"type": "token"},
                "region": {"type": "token"},
            },
        },
    }
    contact_definition = {
        "numPartitions": 2,
        "storedSource": True,
        "mappings": {
            "dynamic": False,
            "fields": {"parent": {"type": "token"}, "title": {"type": "string"}},
        },
    }
    account_request = {
        "name": name + "-accounts",
        "type": "INDEX_TYPE_SEARCH",
        "definitionBson": encoded(account_definition),
    }
    accounts = ready(client, client.call("CreateIndex", account_request)["indexId"])
    contacts = ready(
        client,
        client.call(
            "CreateIndex",
            {
                "name": name + "-contacts",
                "type": "INDEX_TYPE_SEARCH",
                "definitionBson": encoded(contact_definition),
            },
        )["indexId"],
    )
    account_docs = [
        {"_id": "a1", "accountKey": "a1", "region": "Berlin"},
        {"_id": "a2", "accountKey": "a2", "managerKey": "a1", "region": "Paris"},
    ]
    contact_docs = [
        {"_id": "c1", "parent": "a1", "title": "Principal Architect"},
        {"_id": "c2", "parent": ["a1", "a2"], "title": "Cloud Architect"},
        {"_id": "c3", "parent": "a2", "title": "Solutions Architect"},
        {"_id": "c4", "title": "Software Architect"},
    ]
    client.call(
        "Upsert",
        {"indexId": accounts["indexId"], "documentsBson": [encoded(d) for d in account_docs]},
    )
    client.call(
        "Upsert",
        {"indexId": contacts["indexId"], "documentsBson": [encoded(d) for d in contact_docs]},
    )
    join = {
        "join": {
            "from": account_request["name"],
            "localField": "parent",
            "foreignField": "accountKey",
            "operator": {"equals": {"path": "region", "value": "Berlin"}},
        }
    }
    query = {
        "compound": {
            "must": [{"text": {"path": "title", "query": "architect"}}],
            "filter": [join],
        },
        "returnStoredSource": True,
        "count": {"type": "total"},
    }
    request = {"indexId": contacts["indexId"], "queryBson": encoded(query), "batchSize": 1}
    first = client.call("Search", request)
    check(int(first.get("cursorId", 0)) != 0, "Join did not retain a paged cursor")
    check(decoded(first["metadataBson"])["count"]["total"] == 2, "Wrong join total count")
    client.call(
        "Upsert",
        {
            "indexId": accounts["indexId"],
            "documentsBson": [encoded(dict(account_docs[0], region="Paris"))],
        },
    )
    check(ids(all_results(client, first)) == {"c1", "c2"}, "Join paging changed membership")
    check(not all_results(client, client.call("Search", request)), "Foreign update was invisible")
    client.call(
        "Upsert",
        {"indexId": accounts["indexId"], "documentsBson": [encoded(account_docs[0])]},
    )
    exclusion = dict(query, compound={"must": query["compound"]["must"], "mustNot": [join]})
    check(
        ids(all_results(client, client.call("Search", dict(request, queryBson=encoded(exclusion)))))
        == {"c3", "c4"},
        "Join exclusion lost missing or orphaned keys",
    )
    self_query = {
        "compound": {
            "filter": [
                {
                    "join": {
                        "localField": "managerKey",
                        "foreignField": "accountKey",
                        "operator": {"equals": {"path": "region", "value": "Berlin"}},
                    }
                }
            ]
        }
    }
    check(
        ids(
            all_results(
                client,
                client.call(
                    "Search", {"indexId": accounts["indexId"], "queryBson": encoded(self_query)}
                ),
            )
        )
        == {"a2"},
        "Same-index join failed",
    )
    first = client.call("Search", request)
    client.call("DropIndex", {"indexId": accounts["indexId"], "expectedRevision": "1"})
    client.call("GetMore", {"cursorId": str(first["cursorId"])}, error="NOT_FOUND")
    replacement = ready(client, client.call("CreateIndex", account_request)["indexId"])
    check(replacement["indexId"] != accounts["indexId"], "Recreated join target retained ID")
    check(not all_results(client, client.call("Search", request)), "Recreated target reused keys")
    accounts = replacement
    for index, documents in ((accounts, account_docs), (contacts, contact_docs)):
        payload = {"indexId": index["indexId"], "documentsBson": [encoded(d) for d in documents]}
        client.call("Upsert", dict(payload, writeConcern="DOCUMENT_WRITE_CONCERN_COMMITTED"))
        client.call("Upsert", payload)
    check(
        ids(all_results(client, client.call("Search", request))) == {"c1", "c2"},
        "Reingested join target did not match",
    )
    return {"accounts": accounts, "contacts": contacts, "query": query}


def verify_explain(client, method, index, expression, expected_ids):
    request = {"indexId": index["indexId"], "queryBson": encoded(expression), "batchSize": 1}
    planner = client.call(method, dict(request, explainVerbosity="EXPLAIN_VERBOSITY_QUERY_PLANNER"))
    plan = decoded(planner["explainBson"])
    check("query" in plan, f"{method} planner omitted the query plan")
    check(not batch_results(planner), "Planner returned document hits")
    check(int(planner.get("cursorId", 0)) == 0, "Planner retained a cursor")
    check("resourceUsage" not in plan, "Planner returned execution resource usage")
    for verbosity in (
        "EXPLAIN_VERBOSITY_EXECUTION_STATS",
        "EXPLAIN_VERBOSITY_ALL_PLANS_EXECUTION",
    ):
        response = client.call(method, dict(request, explainVerbosity=verbosity))
        results = []
        batches = 0
        while True:
            batches += 1
            explain = decoded(response["explainBson"])
            check("query" in explain, f"{method} execution omitted the query plan")
            check(
                explain["resourceUsage"]["numBatches"] == batches,
                f"{method} did not restore cumulative explain state",
            )
            results.extend(batch_results(response))
            if not int(response.get("cursorId", 0)):
                break
            response = client.call(
                "GetMore", {"cursorId": str(response["cursorId"]), "batchSize": 1}
            )
        check(ids(results) == expected_ids, f"{method} tracing changed the result set")
    ordinary = client.call(method, request)
    check(not ordinary.get("explainBson"), "Explain leaked into an ordinary request")
    all_results(client, ordinary)


def exercise_delete_by_query(client, index):
    documents = [
        {"_id": "delete-1", "title": "coffee"},
        {"_id": "delete-2", "title": "coffee"},
        {"_id": "keep", "title": "tea"},
    ]
    client.call(
        "Upsert",
        {"indexId": index["indexId"], "documentsBson": [encoded(d) for d in documents]},
    )
    request = {
        "indexId": index["indexId"],
        "generationId": index["generationId"],
        "searchQueryBson": encoded({"text": {"path": "title", "query": "coffee"}}),
    }
    preview = client.call("DeleteByQuery", dict(request, dryRun=True))
    check(int(preview["matchedCount"]) == 2, "Delete preview missed matching documents")
    check(int(preview.get("processedCount", 0)) == 0, "Delete preview processed documents")
    check(preview["dryRun"], "Delete preview omitted its dry-run status")
    check(
        ids(all_results(client, search(client, index, "coffee"))) == {"delete-1", "delete-2"},
        "Delete preview changed index contents",
    )
    deleted = client.call("DeleteByQuery", request)
    check(int(deleted["matchedCount"]) == 2, "Delete query missed matching documents")
    check(int(deleted["processedCount"]) == 2, "Delete query did not process both matches")
    check(
        not all_results(client, search(client, index, "coffee")), "Deleted matches remain visible"
    )
    check(
        ids(all_results(client, search(client, index, "tea"))) == {"keep"},
        "Delete query removed a nonmatching document",
    )


def exercise_search_meta_facets(client, name):
    index = client.call(
        "CreateIndex",
        {
            "name": name + "-facets",
            "type": "INDEX_TYPE_SEARCH",
            "definitionBson": encoded(
                {
                    "numPartitions": 2,
                    "mappings": {
                        "dynamic": False,
                        "fields": {
                            "title": {"type": "string"},
                            "brand": {"type": "token"},
                            "created": {"type": "date"},
                        },
                    },
                }
            ),
        },
    )
    index = ready(client, index["indexId"])
    try:
        documents = [
            {
                "_id": "a",
                "title": "coffee",
                "brand": ["Acme", "Acme"],
                "created": datetime(2024, 1, 2),
            },
            {"_id": "b", "title": "coffee", "brand": "Acme", "created": datetime(2024, 1, 3)},
            {"_id": "c", "title": "coffee", "brand": "Brew", "created": datetime(2024, 2, 2)},
            {"_id": "d", "title": "tea", "brand": "Other", "created": datetime(2024, 2, 3)},
        ]
        client.call(
            "Upsert",
            {"indexId": index["indexId"], "documentsBson": [encoded(d) for d in documents]},
        )
        # This is the unchanged body of a coupled $searchMeta stage, including BSON dates.
        stage_body = {
            "index": index["name"],
            "facet": {
                "operator": {"text": {"path": "title", "query": "coffee"}},
                "facets": {
                    "brands": {"type": "string", "path": "brand", "numBuckets": 2},
                    "dates": {
                        "type": "date",
                        "path": "created",
                        "boundaries": [
                            datetime(2024, 1, 1),
                            datetime(2024, 2, 1),
                            datetime(2024, 3, 1),
                        ],
                    },
                },
            },
            "count": {"type": "total"},
        }
        response = client.call("SearchMeta", {"queryBson": encoded(stage_body)})
        metadata = decoded(response["metadataBson"])
        check(
            metadata
            == {
                "count": {"total": Int64(3)},
                "facet": {
                    "brands": {
                        "buckets": [
                            {"_id": "Acme", "count": Int64(2)},
                            {"_id": "Brew", "count": Int64(1)},
                        ]
                    },
                    "dates": {
                        "buckets": [
                            {"_id": datetime(2024, 1, 1), "count": Int64(2)},
                            {"_id": datetime(2024, 2, 1), "count": Int64(1)},
                        ]
                    },
                },
            },
            f"SearchMeta returned the wrong partitioned facets: {metadata}",
        )
        check(isinstance(metadata["count"]["total"], Int64), "SearchMeta lost the BSON count type")
        check(response["generationId"] == index["generationId"], "SearchMeta changed generations")
    finally:
        client.call(
            "DropIndex",
            {"indexId": index["indexId"], "expectedRevision": index["desiredRevision"]},
        )


def raw_definition(client, index):
    exported = client.call(
        "GetIndexMappings",
        {
            "indexId": index["indexId"],
            "generationId": index["generationId"],
            "returnDefinitionBson": True,
        },
    )
    check(exported["generationId"] == index["generationId"], "Export changed generation")
    check(exported["activeVersion"] == index["activeVersion"], "Export changed version")
    check(
        not any(exported.get(k) for k in ("definitionJson", "mappingsJson", "vectorFieldsJson")),
        "BSON export duplicated the JSON payload",
    )
    return exported["definitionBson"]


def exercise_raw_mapping_replay(client, name):
    # Extended JSON interprets "$date" as a type tag. JS objects enumerate "2" before "10".
    fields = {
        "10": {"type": "number"},
        "2": {"type": "number"},
        "p": {"type": "document", "fields": {"$date": {"type": "number"}}},
    }
    priority = {"10": 1, "2": -1}
    definition = {"mappings": {"dynamic": True, "fields": fields}, "sort": priority}
    docs = [
        encoded({"_id": i, "10": a, "2": b, "p": {"$date": 20}, "title": "coffee"})
        for i, a, b in [(1, 2, 1), (2, 1, 0), (3, 1, 3)]
    ]
    with ExitStack() as cleanup:
        body = encoded(definition)
        for suffix in ("-ordered", "-replay"):
            created = client.call(
                "CreateIndex",
                {"name": name + suffix, "type": "INDEX_TYPE_SEARCH", "definitionBson": body},
            )
            index_id = created["indexId"]
            cleanup.callback(
                client.call, "DropIndex", {"indexId": index_id, "expectedRevision": "1"}
            )
            index = ready(client, index_id)
            client.call("Upsert", {"indexId": index_id, "documentsBson": docs})
            query = {"equals": {"path": "p.$date", "value": 20}, "sort": priority}
            response = client.call("Search", {"indexId": index_id, "queryBson": encoded(query)})
            actual = [hit["_id"] for hit in all_results(client, response)]
            check(actual == [3, 2, 1], f"Literal field query on {suffix} returned {actual}")

            # Inspect the bytes independently and pass the original bytes back to CreateIndex.
            body = raw_definition(client, index)
            exported = decoded(body)
            check(list(exported["sort"]) == ["10", "2"], "Export changed sort priority")
            mapping = exported["mappings"]
            check(mapping["dynamic"] is False, "Raw export kept the dynamic mapping")
            check(mapping["fields"]["title"]["type"] == "string", "Missing observed field")
            check("$date" in mapping["fields"]["p"]["fields"], "Missing literal field")


def exercise(client):
    checks = []
    name = client.language + "-" + uuid.uuid4().hex
    check(client.call("GetStatus")["managementReady"], "Management is not ready")
    request = {
        "name": name,
        "type": "INDEX_TYPE_SEARCH",
        "definitionBson": encoded({"mappings": {"dynamic": True}, "storedSource": True}),
    }
    text = client.call("CreateIndex", request)
    check(
        client.call("CreateIndex", request)["indexId"] == text["indexId"],
        "Equivalent create changed identity",
    )
    text = ready(client, text["indexId"])
    other = client.call("CreateIndex", dict(request, name=name + "-other"))
    other = ready(client, other["indexId"])
    docs = [{"_id": str(i), "title": "coffee", "amount": Int64(2**60 + 1)} for i in range(3)]
    written = client.call(
        "Upsert", {"indexId": text["indexId"], "documentsBson": [encoded(d) for d in docs]}
    )
    check(int(written["indexedCount"]) == 3, "Wrong indexed count")
    check(
        ids(all_results(client, search(client, text, "coffee", stored=True, size=1)))
        == {"0", "1", "2"},
        "Wrong text results",
    )
    check(
        not all_results(client, search(client, other, "coffee")), "Writes leaked into another index"
    )
    checks.append("direct text writes, cursor pagination, BSON preservation, index isolation")
    meta = client.call(
        "SearchMeta",
        {
            "indexId": text["indexId"],
            "queryBson": encoded(
                {
                    "index": text["name"],
                    "text": {"path": "title", "query": "coffee"},
                    "count": {"type": "total"},
                }
            ),
        },
    )
    check(
        decoded(meta["metadataBson"]) == {"count": {"total": Int64(3)}},
        "SearchMeta returned the wrong count",
    )
    check(meta["generationId"] == text["generationId"], "SearchMeta used the wrong generation")
    checks.append("metadata-only search with unchanged stage syntax and identity fence")
    exercise_search_meta_facets(client, name)
    checks.append(
        "metadata-only partitioned string/date facets with BSON types and no stored source"
    )
    exercise_delete_by_query(client, other)
    checks.append("delete-by-query preview, visible deletion, and preservation of nonmatches")
    verify_explain(
        client,
        "Search",
        text,
        {"text": {"path": "title", "query": "coffee"}},
        {"0", "1", "2"},
    )
    checks.append("query plans, execution tracing, cumulative GetMore statistics")
    metadata = client.call(
        "SearchMeta",
        {
            "targetIndexId": text["indexId"],
            "queryBson": encoded(
                {"text": {"path": "title", "query": "coffee"}, "count": {"type": "total"}}
            ),
        },
    )
    check(
        decoded(metadata["metadataBson"])["count"]["total"] == 3,
        "Explicit SearchMeta target or read-contract acknowledgment failed",
    )
    first_page = client.call(
        "ListIndexes", {"ownership": "INDEX_OWNERSHIP_STANDALONE", "pageSize": 1}
    )
    check(len(first_page["indexes"]) == 1 and first_page.get("nextPageToken"), "Missing index page")
    second_page = client.call(
        "ListIndexes",
        {
            "ownership": "INDEX_OWNERSHIP_STANDALONE",
            "pageSize": 1,
            "pageToken": first_page["nextPageToken"],
        },
    )
    check(
        second_page["indexes"][0]["indexId"] != first_page["indexes"][0]["indexId"],
        "Index pagination repeated an entry",
    )
    checks.append(
        "all-index read contract, explicit SearchMeta targets, ownership filters, pagination"
    )
    verify_stats(client, text, 3)
    checks.append(
        "per-index stats, bytes per document, field ledger, filtered immutable pagination"
    )
    exported = client.call(
        "GetIndexMappings",
        {"indexId": text["indexId"], "generationId": text["generationId"]},
    )
    mapping = json.loads(exported["mappingsJson"])
    check(mapping["dynamic"] is False, "Exported mapping is not static")
    check(mapping["fields"]["amount"]["type"] == "number", "Numeric mapping missing")
    check(mapping["fields"]["title"]["type"] == "string", "String mapping missing")
    check(exported["generationId"] == text["generationId"], "Exported wrong generation")
    static = client.call(
        "CreateIndex",
        {
            "name": name + "-static",
            "type": "INDEX_TYPE_SEARCH",
            "definitionBson": encoded(loads(exported["definitionJson"])),
        },
    )
    static = ready(client, static["indexId"])
    client.call("Upsert", {"indexId": static["indexId"], "documentsBson": [encoded(docs[0])]})
    check(
        ids(all_results(client, search(client, static, "coffee"))) == {"0"},
        "Export was not reusable",
    )
    client.call("DropIndex", {"indexId": static["indexId"], "expectedRevision": "1"})
    checks.append("dynamic mapping export reused to create and query a static index")
    exercise_raw_mapping_replay(client, name)
    checks.append("raw BSON replay preserves literal field names and compound sort priority")
    response = search(client, text, "coffee", size=1)
    cursor = response["cursorId"]
    client.call("KillCursor", {"cursorId": str(cursor)})
    client.call("GetMore", {"cursorId": str(cursor)}, error="NOT_FOUND")
    client.call(
        "Delete",
        {
            "indexId": text["indexId"],
            "idsBson": [encoded({"_id": "1"}), encoded({"_id": "missing"})],
        },
    )
    check(ids(all_results(client, search(client, text, "coffee"))) == {"0", "2"}, "Delete failed")
    client.call(
        "Upsert",
        {"indexId": text["indexId"], "documentsBson": [encoded({"_id": "0", "title": "tea"})]},
    )
    check(
        ids(all_results(client, search(client, text, "coffee"))) == {"2"},
        "Replacement retained old terms",
    )
    client.call(
        "Upsert",
        {"indexId": text["indexId"], "documentsBson": [encoded({"missing": "id"})]},
        error="INVALID_ARGUMENT",
    )
    listed = client.call("ListIndexes").get("indexes", [])
    check(text["indexId"] in {i["indexId"] for i in listed}, "ListIndexes lost index")
    checks.append("replacement and deletion semantics; invalid input; cursor release")
    old_generation = text["generationId"]
    client.call(
        "UpdateIndex",
        {
            "indexId": text["indexId"],
            "expectedRevision": "1",
            "updateMode": "INDEX_UPDATE_MODE_REBUILD_EMPTY",
            "definitionBson": request["definitionBson"],
        },
    )
    text = ready(client, text["indexId"], 2)
    check(text["generationId"] != old_generation, "Mapping rebuild retained generation")
    check(
        not all_results(client, search(client, text, "coffee")),
        "Mapping rebuild replayed old content",
    )
    client.call(
        "Upsert",
        {
            "indexId": text["indexId"],
            "generationId": old_generation,
            "documentsBson": [encoded(docs[0])],
        },
        error="FAILED_PRECONDITION",
    )
    client.call(
        "UpdateIndex",
        {
            "indexId": text["indexId"],
            "expectedRevision": "1",
            "updateMode": "INDEX_UPDATE_MODE_REBUILD_EMPTY",
            "definitionBson": request["definitionBson"],
        },
        error="ABORTED",
    )
    client.call(
        "Upsert",
        {
            "indexId": text["indexId"],
            "documentsBson": [encoded(docs[0])],
            "writeConcern": "DOCUMENT_WRITE_CONCERN_COMMITTED",
        },
    )
    client.call("Upsert", {"indexId": text["indexId"], "documentsBson": [encoded(docs[0])]})
    checks.append(
        "schema update starts empty; explicit reingestion; revision and generation fences"
    )
    original_mapping = {"mappings": {"dynamic": False, "fields": {"title": {"type": "string"}}}}
    preserved = client.call(
        "CreateIndex",
        {
            "name": name + "-preserved",
            "type": "INDEX_TYPE_SEARCH",
            "definitionBson": encoded(original_mapping),
        },
    )
    preserved = ready(client, preserved["indexId"], 1)
    original_generation = preserved["generationId"]
    unchanged = client.call(
        "UpdateIndex",
        {
            "indexId": preserved["indexId"],
            "expectedRevision": "1",
            "definitionBson": encoded(original_mapping),
        },
    )
    check(int(unchanged["desiredRevision"]) == 1, "No-op advanced the revision")
    check(unchanged["generationId"] == original_generation, "No-op changed the generation")
    preserved_document = {"_id": "retained", "title": "coffee", "category": "books"}
    client.call(
        "Upsert", {"indexId": preserved["indexId"], "documentsBson": [encoded(preserved_document)]}
    )
    new_mapping = {
        "mappings": {
            "dynamic": False,
            "fields": {
                "title": {"type": "string"},
                "category": {"type": "token"},
            },
        }
    }
    client.call(
        "UpdateIndex",
        {
            "indexId": preserved["indexId"],
            "expectedRevision": "1",
            "definitionBson": encoded(new_mapping),
            "updateMode": "INDEX_UPDATE_MODE_REQUIRE_PRESERVE",
        },
    )
    preserved = ready(client, preserved["indexId"], 2)
    check(
        preserved["generationId"] == original_generation,
        "Compatible schema update replaced physical storage",
    )
    check(
        len(all_results(client, search(client, preserved, "coffee"))) == 1,
        "Additive update lost content",
    )
    category_query = {
        "indexId": preserved["indexId"],
        "queryBson": encoded(
            {
                "equals": {"path": "category", "value": "books"},
            }
        ),
    }
    check(
        not all_results(client, client.call("Search", category_query)),
        "New field was implicitly backfilled",
    )
    client.call(
        "Upsert", {"indexId": preserved["indexId"], "documentsBson": [encoded(preserved_document)]}
    )
    check(
        len(all_results(client, client.call("Search", category_query))) == 1,
        "New field was not indexed on re-upsert",
    )
    client.call(
        "UpdateIndex",
        {
            "indexId": preserved["indexId"],
            "expectedRevision": "2",
            "definitionBson": encoded(original_mapping),
            "updateMode": "INDEX_UPDATE_MODE_REQUIRE_PRESERVE",
        },
        error="FAILED_PRECONDITION",
    )
    client.call("DropIndex", {"indexId": preserved["indexId"], "expectedRevision": "2"})
    checks.append(
        "no-op revisions; in-place schema publication with stable physical identity; explicit backfill; incompatible preservation rejection"
    )
    vector = client.call(
        "CreateIndex",
        {
            "name": name + "-vectors",
            "type": "INDEX_TYPE_VECTOR_SEARCH",
            "definitionBson": encoded(
                {
                    "fields": [
                        {
                            "type": "vector",
                            "path": "embedding",
                            "numDimensions": 3,
                            "similarity": "cosine",
                        }
                    ]
                }
            ),
        },
    )
    vector = ready(client, vector["indexId"])
    vector_definition = decoded(raw_definition(client, vector))
    check(vector_definition["fields"][0]["path"] == "embedding", "Missing vector mapping")
    client.call(
        "Upsert",
        {
            "indexId": vector["indexId"],
            "documentsBson": [encoded({"_id": "near", "embedding": [1.0, 0.0, 0.0]})],
            "writeConcern": "DOCUMENT_WRITE_CONCERN_COMMITTED",
        },
    )
    # The visible concern explicitly refreshes after a committed write.
    client.call(
        "Upsert",
        {
            "indexId": vector["indexId"],
            "documentsBson": [encoded({"_id": "near", "embedding": [1.0, 0.0, 0.0]})],
        },
    )
    vector_query = {
        "indexId": vector["indexId"],
        "queryBson": encoded(
            {"path": "embedding", "queryVector": [1.0, 0.0, 0.0], "exact": True, "limit": 1}
        ),
    }
    check(
        ids(all_results(client, client.call("VectorSearch", vector_query))) == {"near"},
        "Vector ingestion failed",
    )
    verify_explain(
        client,
        "VectorSearch",
        vector,
        {"path": "embedding", "queryVector": [1.0, 0.0, 0.0], "exact": True, "limit": 1},
        {"near"},
    )
    checks.append("vector query plans and execution tracing")
    client.call("DropIndex", {"indexId": other["indexId"], "expectedRevision": "1"})
    client.call("GetIndex", {"indexId": other["indexId"]}, error="NOT_FOUND")
    vector_stats = client.call("GetIndexStats", {"indexId": vector["indexId"], "refresh": True})
    check(int(vector_stats["documentCount"]) == 1, "Wrong vector document count")
    vector_fields = field_stats(client, vector["indexId"])
    embedding = next(row for row in vector_fields["fields"] if row["path"] == "embedding")
    check(
        int(embedding["desiredVectorOffHeapBytes"]["value"]) > 0,
        "Vector working-set bytes unavailable",
    )
    joins = exercise_joins(client, name)
    checks.append(
        "cross-index and self joins, array keys, exclusion, counts, stable paging, "
        "foreign updates, dependency drop/recreation"
    )
    meta = client.call(
        "SearchMeta",
        {
            "queryBson": encoded(
                {
                    "index": "__search_meta_missing__",
                    "text": {"path": "title", "query": "coffee"},
                }
            )
        },
    )
    check(
        decoded(meta["metadataBson"]) == {"count": {"total": Int64(0)}},
        "SearchMeta did not preserve the coupled missing-index metadata",
    )

    check(client.called == RPC_NAMES, f"Missing RPC coverage: {RPC_NAMES - client.called}")
    checks.append("vector writes and queries; index drop; every RPC")
    return {
        "language": client.language,
        "text": text,
        "vector": vector,
        "vectorQuery": vector_query,
        "joins": joins,
        "checks": checks,
        "rpcs": sorted(client.called),
    }


def verify_restart(client, state):
    joins = state["joins"]
    ready(client, joins["accounts"]["indexId"])
    ready(client, joins["contacts"]["indexId"])
    check(
        ids(
            all_results(
                client,
                client.call(
                    "Search",
                    {"indexId": joins["contacts"]["indexId"], "queryBson": encoded(joins["query"])},
                ),
            )
        )
        == {"c1", "c2"},
        "Committed join documents did not survive crash restart",
    )
    text = ready(client, state["text"]["indexId"], 2)
    check(text["generationId"] == state["text"]["generationId"], "Restart changed generation")
    response = all_results(client, search(client, text, "coffee", stored=True))
    check(ids(response) == {"0"}, "Committed text disappeared after restart")
    check(response[0]["storedSource"]["amount"] == Int64(2**60 + 1), "BSON type/value changed")
    ready(client, state["vector"]["indexId"])
    check(
        ids(all_results(client, client.call("VectorSearch", state["vectorQuery"]))) == {"near"},
        "Committed vectors disappeared",
    )
    stats = client.call("GetIndexStats", {"indexId": text["indexId"], "refresh": True})
    check(
        int(stats["documentCount"]) == 1 and int(stats["indexSizeBytes"]) > 0,
        "Index stats did not recover after restart",
    )
    state["checks"].append("crash restart preserves committed Lucene content and index definitions")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--launcher")
    source.add_argument("--address")
    parser.add_argument(
        "--languages",
        nargs="+",
        choices=["python", "java", "node", "rust"],
        default=["python", "java", "node", "rust"],
    )
    parser.add_argument("--plaintext", action="store_true")
    parser.add_argument("--output", type=Path, default=Path("/tmp/mongot-push-e2e.json"))
    args = parser.parse_args()
    directory = Path(tempfile.mkdtemp(prefix="mongot-push-e2e-"))
    print(f"Logs and isolated state: {directory}", flush=True)
    report = {
        "schemaSha256": hashlib.sha256(PROTO.read_bytes()).hexdigest(),
        "results": [],
        "passed": False,
    }
    try:
        with ExitStack() as stack:
            server = (
                stack.enter_context(Server(args.launcher, directory, args.plaintext))
                if args.launcher
                else None
            )
            environment = (
                server.environment if server else dict(os.environ, MONGOT_ADDRESS=args.address)
            )
            report["transport"] = "tls" if environment.get("MONGOT_CA") else "plaintext"
            states = []
            for language in args.languages:
                with Driver(language, environment, directory) as client:
                    state = exercise(client)
                if environment.get("MONGOT_CA"):
                    token = directory / "wrong.token"
                    token.write_text(secrets.token_hex(32))
                    with Driver(
                        language, dict(environment, MONGOT_TOKEN_FILE=str(token)), directory
                    ) as client:
                        client.call("GetStatus", error="UNAUTHENTICATED")
                    state["checks"].append("TLS bearer authentication rejects invalid tokens")
                states.append(state)
                report["results"].append(state)
                print(f"{language}: all {len(RPC_NAMES)} RPCs passed", flush=True)
            if server:
                # A hard kill proves COMMITTED data survives without any source replay path.
                server.process.kill()
                server.process.wait(timeout=15)
                server.log.close()
                reader_token = directory / "reader.token"
                stats_token = directory / "stats.token"
                if environment.get("MONGOT_CA"):
                    reader_token.write_text(secrets.token_hex(32))
                    stats_token.write_text(secrets.token_hex(32))
                    yaml = server.config.read_text()
                    yaml = yaml.replace(
                        "        indexes: ['*']",
                        "        indexes: ['*']\n"
                        + "      - name: reader\n"
                        + f"        tokenFile: {json.dumps(str(reader_token))}\n"
                        + "        roles: [query]\n"
                        + f"        indexes: ['{states[0]['text']['indexId']}', "
                        + f"'{states[0]['joins']['contacts']['indexId']}']\n"
                        + "      - name: stats\n"
                        + f"        tokenFile: {json.dumps(str(stats_token))}\n"
                        + "        roles: [catalog]\n"
                        + f"        indexes: ['{states[0]['text']['indexId']}']",
                    )
                    server.config.write_text(yaml)
                server.start()
                for state in states:
                    with Driver(state["language"], environment, directory) as client:
                        verify_restart(client, state)
                    print(f"{state['language']}: crash restart passed", flush=True)
                if environment.get("MONGOT_CA"):
                    for language in args.languages:
                        with Driver(
                            language,
                            dict(environment, MONGOT_TOKEN_FILE=str(reader_token)),
                            directory,
                        ) as reader:
                            check(
                                ids(
                                    all_results(reader, search(reader, states[0]["text"], "coffee"))
                                )
                                == {"0"},
                                "Reader cannot query its granted index",
                            )
                            explained = reader.call(
                                "Search",
                                {
                                    "indexId": states[0]["text"]["indexId"],
                                    "queryBson": encoded(
                                        {"text": {"path": "title", "query": "coffee"}}
                                    ),
                                    "explainVerbosity": "EXPLAIN_VERBOSITY_QUERY_PLANNER",
                                },
                            )
                            check(
                                "query" in decoded(explained["explainBson"]),
                                "Reader cannot explain its granted index",
                            )
                            reader.call(
                                "Search",
                                {
                                    "indexId": states[0]["vector"]["indexId"],
                                    "explainVerbosity": "EXPLAIN_VERBOSITY_QUERY_PLANNER",
                                    "queryBson": encoded(
                                        {"text": {"path": "title", "query": "coffee"}}
                                    ),
                                },
                                error="PERMISSION_DENIED",
                            )
                            reader.call(
                                "Upsert",
                                {
                                    "indexId": states[0]["text"]["indexId"],
                                    "documentsBson": [encoded({"_id": "no-write"})],
                                },
                                error="PERMISSION_DENIED",
                            )
                            reader.call(
                                "Search",
                                {
                                    "indexId": states[0]["joins"]["contacts"]["indexId"],
                                    "queryBson": encoded(states[0]["joins"]["query"]),
                                    "explainVerbosity": "EXPLAIN_VERBOSITY_EXECUTION_STATS",
                                },
                                error="PERMISSION_DENIED",
                            )
                            reader.call("GetStatus", error="PERMISSION_DENIED")
                            reader.call(
                                "GetIndexStats",
                                {"indexId": states[0]["text"]["indexId"]},
                                error="PERMISSION_DENIED",
                            )
                            reader.call(
                                "GetIndexFieldStats",
                                {"indexId": states[0]["text"]["indexId"]},
                                error="PERMISSION_DENIED",
                            )
                            reader.call(
                                "GetIndexMappings",
                                {"indexId": states[0]["text"]["indexId"]},
                                error="PERMISSION_DENIED",
                            )
                if environment.get("MONGOT_CA"):
                    for language in args.languages:
                        with Driver(
                            language,
                            dict(environment, MONGOT_TOKEN_FILE=str(stats_token)),
                            directory,
                        ) as scoped:
                            stats = scoped.call(
                                "GetIndexStats",
                                {"indexId": states[0]["text"]["indexId"], "refresh": True},
                            )
                            check(
                                int(stats["documentCount"]) == 1,
                                "Scoped principal cannot inspect its index",
                            )
                            field_stats(scoped, states[0]["text"]["indexId"])
                            scoped.call(
                                "GetIndexStats",
                                {"indexId": states[0]["vector"]["indexId"]},
                                error="PERMISSION_DENIED",
                            )
                            scoped.call(
                                "GetIndexFieldStats",
                                {"indexId": states[0]["vector"]["indexId"]},
                                error="PERMISSION_DENIED",
                            )
                            scoped.call("GetStatus", error="PERMISSION_DENIED")
                # Catalog/journal writes atomically replace files via transient siblings. Inspect
                # the persistent inventory only after the background reconciler has stopped.
                server.stop()
                data = directory / "data"
                check(not (data / "standalone.sqlite").exists(), "Unexpected source database")
                allowed = {
                    "standalone.lock",
                    "standalone-owned-ids.json",
                    "indexes.json",
                    "configJournal.json",
                    "dynamicFeatureFlags.json",
                }
                inventory = {p.name for p in data.iterdir() if p.is_file()}
                check(inventory <= allowed, f"Unexpected content sidecar: {inventory - allowed}")
            report["passed"] = True
    except BaseException as error:
        report["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"PASS: {args.output}", flush=True)


if __name__ == "__main__":
    main()
