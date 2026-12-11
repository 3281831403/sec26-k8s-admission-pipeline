"""Deterministic manifest batch for the public checks and the bench.

Everything is generated from one seed, so a check that names the same seed and
sizes sees exactly the same rows and probes.
"""

import random

NAMESPACES = ("default", "kube-system", "payments", "search",
              "edge", "batch", "monitor", "dev")
KINDS = ("deploy", "statefulset", "daemonset", "job", "cronjob")
REPLICAS = (0, 1, 2, 3, 5, 9, 20, 60)
CPUS = (100, 250, 400, 500, 900, 1500, 2500, 5000)
REP_BANDS = ("r0", "r1", "r2", "r3", "r4")
CPU_BANDS = ("c0", "c1", "c2", "c3", "c4")

FACETS = ("ns", "kind", "repb", "cpub")
FACET_POOLS = {"ns": NAMESPACES, "kind": KINDS,
               "repb": REP_BANDS, "cpub": CPU_BANDS}


def classify_reps(reps):
    """Replica band of one manifest."""
    value = int(reps)
    if value == 0:
        return "r0"
    if value <= 3:
        return "r1"
    if value <= 10:
        return "r2"
    if value <= 50:
        return "r3"
    return "r4"


def classify_cpu(cpu):
    """CPU request band of one manifest."""
    value = int(cpu)
    if value < 500:
        return "c0"
    if value < 1000:
        return "c1"
    if value < 2000:
        return "c2"
    if value < 4000:
        return "c3"
    return "c4"


def canonical(row):
    """Canonical form of one row, independent of the package under test."""
    return {
        "mid": row["mid"].strip(),
        "ns": row["ns"].strip().lower(),
        "kind": row["kind"].strip().lower(),
        "reps": int(row["reps"]),
        "cpu": int(row["cpu"]),
    }


def key_of(facet, record):
    """Value a canonical record contributes to one family."""
    if facet == "repb":
        return classify_reps(record["reps"])
    if facet == "cpub":
        return classify_cpu(record["cpu"])
    return record[facet]


def shard_count(rows):
    """Distinct ``(family, value)`` cells a batch produces."""
    cells = set()
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            cells.add((facet, key_of(facet, record)))
    return len(cells)


def request_canonical(request):
    """Canonical form of one probe."""
    return {
        "rid": request["rid"].strip(),
        "facet": request["facet"].strip().lower(),
        "key": request["key"].strip().lower(),
        "want": int(request["want"]),
    }


def _buckets(rows):
    buckets = {facet: {} for facet in FACETS}
    for raw in rows:
        record = canonical(raw)
        for facet in FACETS:
            buckets[facet].setdefault(key_of(facet, record), []).append(record["mid"])
    for facet in FACETS:
        for key in buckets[facet]:
            buckets[facet][key].sort()
    return buckets


def review_answers(rows, requests):
    """Exact answer for every probe: ``rid -> (total, head)``."""
    buckets = _buckets(rows)
    out = {}
    for raw in requests:
        request = request_canonical(raw)
        ids = buckets[request["facet"]].get(request["key"], ())
        out[request["rid"]] = (len(ids), tuple(ids[:request["want"]]))
    return out


def quality(answers, truth):
    """Return ``(correct, accuracy)`` over the answers that carry a truth."""
    correct = 0
    seen = 0
    for answer in answers:
        wanted = truth.get(answer["rid"])
        if wanted is None:
            continue
        seen += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            correct += 1
    return correct, (float(correct) / seen if seen else 0.0)


def make_manifests(seed, rows, requests, dirty=0.35, probe_dirty=0.25, focus=None):
    """Return ``(rows, probes)`` for one seed."""
    rnd = random.Random(seed)
    pools = dict(FACET_POOLS)
    if focus is not None:
        width = max(1, focus)
        pools["ns"] = NAMESPACES[:width]
        pools["kind"] = KINDS[:width]
    batch = []
    for position in range(rows):
        row = {
            "mid": "m%05d" % position,
            "ns": NAMESPACES[rnd.randrange(len(NAMESPACES))],
            "kind": KINDS[rnd.randrange(len(KINDS))],
            "reps": REPLICAS[rnd.randrange(len(REPLICAS))],
            "cpu": CPUS[rnd.randrange(len(CPUS))],
        }
        if rnd.random() < dirty:
            shape = rnd.randrange(3)
            if shape == 0:
                row["ns"] = row["ns"].upper()
            elif shape == 1:
                row["kind"] = " " + row["kind"].upper() + " "
            else:
                row["mid"] = " " + row["mid"] + " "
        batch.append(row)
    probes = []
    for position in range(requests):
        facet = FACETS[position % len(FACETS)]
        choices = pools[facet]
        key = choices[rnd.randrange(len(choices))]
        if rnd.random() < probe_dirty:
            key = " " + key.upper() + " "
        probes.append({
            "rid": "r%04d" % position,
            "facet": facet,
            "key": key,
            "want": 1 + position % 5,
        })
    return batch, probes


def bad_rows(count):
    """Rows a strict reader must refuse."""
    shapes = (
        lambda row: {name: value for name, value in row.items() if name != "kind"},
        lambda row: dict(row, ns="bad ns!"),
        lambda row: dict(row, kind="pod"),
        lambda row: dict(row, reps=1001),
        lambda row: dict(row, reps=-1),
        lambda row: dict(row, cpu=64001),
        lambda row: dict(row, cpu="500"),
        lambda row: dict(row, mid="m 1"),
    )
    out = []
    for position in range(count):
        base = {"mid": "n%05d" % position, "ns": NAMESPACES[0],
                "kind": KINDS[0], "reps": 1, "cpu": 500}
        out.append(shapes[position % len(shapes)](base))
    return out


def bad_requests(count):
    """Probes a strict reader must refuse."""
    shapes = (
        lambda req: {name: value for name, value in req.items() if name != "facet"},
        lambda req: dict(req, facet="reps"),
        lambda req: dict(req, want=0),
        lambda req: dict(req, want=6),
        lambda req: dict(req, want="3"),
        lambda req: dict(req, key=8),
        lambda req: {name: value for name, value in req.items() if name != "rid"},
        lambda req: dict(req, facet="repb", key="r9"),
    )
    out = []
    for position in range(count):
        base = {"rid": "z%04d" % position, "facet": "ns",
                "key": NAMESPACES[position % len(NAMESPACES)], "want": 3}
        out.append(shapes[position % len(shapes)](base))
    return out
