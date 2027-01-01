"""Resource-based admission for non-preempting managed workers."""
from collections import defaultdict
from contextlib import ExitStack, contextmanager
from decimal import Decimal
import fcntl
import json
from pathlib import Path
import time

from leases import Failure, Journal, Manager
from sdk_client import Client
from sky_backend import SkyBackend, read, parse_quantity

TAG = "code.openclaw.local/capacity-v1"
RESOURCES = ("cpu", "memory", "ephemeral-storage")
# Three missed 20-second refreshes plus collection time.
MAX_AGE = 75


def sizes(spec):
    return (int(Decimal(str(spec["cpus"])) * 1000),
            int(Decimal(str(spec["memoryGb"])) * 10**9),
            spec.get("scratchGb", 0) * 10**9)


def cost(spec, state):
    cpu, memory, scratch = sizes(spec)
    return (cpu, memory, scratch or state["diskRequest"], scratch or state["diskLimit"], 1)


def fits(need, available):
    return all(r <= a for r, a in zip(need, available))


def pod_usage(pods):
    """Only worker namespace pods are visible. Never return their labels to clients."""
    result = []
    for pod in pods:
        if pod["status"]["phase"] in ("Failed", "Succeeded"):
            continue
        spec = pod["spec"]
        if (len(spec["containers"]) != 1 or spec.get("initContainers") or
                spec.get("overhead") or spec.get("resources")):
            raise ValueError("unexpected worker shape")
        resources = spec["containers"][0]["resources"]
        def amount(kind, key):
            return int(parse_quantity(resources[kind].get(key, "0")) * (1000 if key == "cpu" else 1))
        vectors = ("requests", "limits")
        usage = (max(amount(k, "cpu") for k in vectors), max(amount(k, "memory") for k in vectors),
                 *(amount(k, "ephemeral-storage") for k in vectors), 1)
        labels = pod["metadata"].get("labels", {})
        result.append((labels.get("oc-lease"), labels.get("oc-run"), usage))
    return result


def debit(state, claims):
    # Count each request from ticket to journal to pod once. Quota status
    # can lag either a create or a delete. Use the higher accounting.
    pending = dict(claims)
    booked = [0] * 5
    for name, tag, usage in state["_pods"]:
        if name in pending and tag == pending[name][0]:
            promised = cost(pending.pop(name)[1], state)
            usage = tuple(map(max, promised, usage))
        booked = list(map(sum, zip(booked, usage)))
    for _, spec in pending.values():
        booked = list(map(sum, zip(booked, cost(spec, state))))
    free = tuple(max(0, a - max(used, reserved)) for a, used, reserved in
                 zip(state["_pool"], state["_used"], booked))
    cpu, memory, request, limit, pods = free
    state.update(_free=free, state="free" if min(cpu, memory, pods) > 0 else "busy",
                 cpuMillis=cpu, memoryBytes=memory, scratchBytes=min(request, limit),
                 podHeadroom=pods, defaultDiskFits=(request >= state["diskRequest"]
                                                  and limit >= state["diskLimit"]))


def site(quota, config, now, pods=()):
    """Intersect scheduler headroom with both request and limit quota."""
    if quota["metadata"]["uid"] != config["uid"]:
        raise Failure("invalid_config", "preflight")
    raw = quota["metadata"].get("annotations", {}).get(TAG)
    if not raw:
        return {"state": "missing"}
    sample = json.loads(raw)
    age = now - sample["at"]
    if not -5 <= age <= MAX_AGE:
        return {"state": "stale", "ageSeconds": age}
    if sample["ready"] != 1:
        return {"state": "unavailable", "ageSeconds": age}
    hard, used = quota["status"]["hard"], quota["status"]["used"]
    if hard != quota["spec"]["hard"] or quota["spec"].get("scopes") or quota["spec"].get("scopeSelector"):
        raise Failure("invalid_config", "preflight")
    def vector(values, combine, count):
        def amount(kind, key):
            return int(parse_quantity(values[kind + "." + key]) * (1000 if key == "cpu" else 1))
        vectors = ("requests", "limits")
        return (combine(amount(k, "cpu") for k in vectors),
                combine(amount(k, "memory") for k in vectors),
                *(amount(k, "ephemeral-storage") for k in vectors),
                int(values["pods"]) if "pods" in hard else count)
    quota_max = vector(hard, min, int(sample["allocatable"]["pods"]))
    def physical(row):
        for key in (*RESOURCES, "pods"):
            if type(row[key]) is not int or row[key] < 0:
                raise ValueError("invalid sample")
        # The scheduler charges disk requests. The distinct limit is
        # charged against the namespace limit, never the node twice.
        return (row["cpu"], row["memory"], row["ephemeral-storage"], quota_max[3], row["pods"])
    total, pool = physical(sample["allocatable"]), physical(sample["pool"])
    if not fits(pool, total):
        raise ValueError("inconsistent sample")
    state = dict(ageSeconds=age, diskRequest=config["diskRequest"], diskLimit=config["diskLimit"],
                 _max=tuple(map(min, total, quota_max)), _pool=tuple(map(min, pool, quota_max)),
                 _used=vector(used, max, 0), _pods=pod_usage(pods))
    if min(*state["_used"], *quota_max) < 0:
        raise Failure("invalid_config", "preflight")
    debit(state, {})
    return state


def survey(backend, sites):
    if list(sites) != backend.contexts:
        raise Failure("invalid_config", "preflight")
    result = {}
    for context, settings in sites.items():
        try:
            quota, = read(context, backend.namespace, "resourcequota")
            pods = read(context, backend.namespace, "pods")
            result[context] = site(quota, settings, int(time.time()), pods)
        except Failure as exc:
            if exc.code != "offline":
                raise
            result[context] = {"state": "offline"}
        except (KeyError, ValueError, TypeError, ArithmeticError):
            result[context] = {"state": "invalid"}
    return result


def match(jobs, sites, slots=None, *, eligibility=None, priority=()):
    """Choose scarce placements first. A larger dominant share wins ties."""
    free = {ctx: s["_free"]
            for ctx, s in sites.items() if s["state"] == "free"}
    if slots is None:
        slots = sum(v[-1] for v in free.values())
    pool = [max((s[k] for s in sites.values() if s["state"] == "free"), default=0)
            for k in ("cpuMillis", "memoryBytes", "scratchBytes")]
    ranked, result = [], {}
    for order, (key, spec) in enumerate(jobs.items()):
        need = sizes(spec)
        permitted = eligibility.get(key) if eligibility else None
        choices = [ctx for ctx, v in free.items()
                   if (permitted is None or ctx in permitted)
                   and fits(cost(spec, sites[ctx]), v)]
        share = max(r / max(1, a) for r, a in zip(need, pool))
        ranked.append((key not in priority, len(choices), -share, order, key, choices))
    for _, _, _, _, key, choices in sorted(ranked):
        chosen = next((s for s in choices if fits(cost(jobs[key], sites[s]), free[s])),
                      None) if slots > 0 else None
        result[key] = {"eligible": choices, "site": chosen}
        if chosen:
            free[chosen] = tuple(a - r for a, r in zip(free[chosen], cost(jobs[key], sites[chosen])))
            slots -= 1
    return result


def write_ticket(handle, ticket):
    handle.seek(0)
    handle.truncate()
    json.dump(ticket, handle)
    handle.flush()


@contextmanager
def waiting(journal, name, spec):
    # Manager already holds the per-lease lock. The open file lock protects
    # only an in-flight claim. A crashed process cannot leave a live ticket.
    path = journal.root / ("placing-" + name)
    with journal.lock("placement", wait=True):
        handle = path.open("w+")
        fcntl.flock(handle, fcntl.LOCK_EX)
        ticket = dict(id=name, at=time.time_ns(), spec=spec)
        write_ticket(handle, ticket)
    try:
        yield handle, ticket
    finally:
        with journal.lock("placement", wait=True):
            path.unlink(missing_ok=True)
            handle.close()


def pending(journal):
    for path in journal.root.glob("placing-oc-*"):
        with path.open() as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield json.load(handle)


def inventory(journal, sites, limit="capacity", seen=None):
    active, held, queue = set(), {ctx: {} for ctx in sites}, {}
    for path in journal.root.glob("oc-*.json"):
        lease = journal.read(path.stem)
        if lease.closed:
            continue
        active.add(lease.id)
        if seen is not None:
            seen[sizes(lease.spec)].append(path.stat().st_mtime_ns // 1_000_000)
        contexts = [lease.identity["context"]] if lease.identity else lease.contexts
        for ctx in contexts:
            held[ctx][lease.id] = (lease.tag, lease.spec)
    for p in sorted(pending(journal), key=lambda t: t["at"]):
        if p["id"] in active:
            continue
        if seen is not None:
            seen[sizes(p["spec"])].append(p["at"] // 1_000_000)
        if "site" in p:
            active.add(p["id"])
            held[p["site"]][p["id"]] = (None, p["spec"])
        else:
            queue[p["id"]] = p["spec"]
    for ctx, s in sites.items():
        if "_pool" in s:
            debit(s, held[ctx])
    slots = sum(s.get("podHeadroom", 0) for s in sites.values())
    if limit != "capacity":
        slots = min(slots, max(0, limit - len(active)))
    return queue, slots


def unrecorded(starting, seen):
    # Keep the dispatcher and controller clocks synchronized. Account for
    # in-flight native calls before their tickets appear, then match each
    # observation at most once. A pre-existing worker of the same size
    # cannot stand in for a new request. Only the locked journal admits.
    for times in seen.values():
        times.sort()
    holds = {}
    for i, spec in enumerate(sorted(starting, key=lambda v: -v["sinceMs"])):
        times = seen[sizes(spec)]
        if times and times[-1] >= spec["sinceMs"]:
            times.pop()
        else:
            holds["starting-" + str(i)] = spec
    return holds


def survey_control(backend, sites, sample):
    report = backend.survey() if isinstance(backend, Client) else survey(backend, sites)
    control = sample() if sample else {}
    # The host reporter already accounts for the controller's standing
    # Kubernetes request. Deduct just its additional live memory usage.
    local = next((report[k] for k, v in sites.items() if v.get("local")), {})
    if "_pool" in local and control.get("extraBytes"):
        cpu, memory, *rest = local["_pool"]
        local["_pool"] = (cpu, max(0, memory - control["extraBytes"]), *rest)
    return report, control


class ResourceJournal(Journal):
    def reserve(self, lease, limit):
        if limit != "capacity":
            return super().reserve(lease, limit)
        # Admission already debited the exact request under the placement
        # lock. Keep the locked ticket visible through the durable rename.
        with self.lock("placement", wait=True):
            ticket, = (p for p in pending(self) if p["id"] == lease.id)
            if list(lease.contexts) != [ticket.get("site")] or lease.spec != ticket["spec"]:
                raise Failure("conflict")
            self.save(lease)


class PlacementBackend(SkyBackend):
    control = None

    def eligibility(self, spec):
        return super().admit(spec)

    def admit(self, spec):
        # Only fresh leases enter this path. Retries keep their original
        # context, request ID and receipt, including after controller restarts.
        handle, ticket = self.stack.enter_context(waiting(self.journal, self.name, spec))
        eligible = self.eligibility(spec)
        sites, _ = survey_control(self, self.sites, self.control)
        with self.journal.lock("placement", wait=True):
            jobs, slots = inventory(self.journal, sites, self.limit)
            # Base admission checked this job's quota and context restrictions
            # only. Other waiting jobs can still fit on a different site.
            plan = match(jobs, sites, slots, eligibility={self.name: eligible})
            chosen = plan[self.name]["site"]
            if not chosen:
                code = "offline" if all(v["state"] in ("offline", "missing", "stale", "invalid")
                                        for v in sites.values()) else "capacity"
                raise Failure(code, "preflight")
            write_ticket(handle, dict(ticket, site=chosen))
            # A launch must stay on the site charged for it. Re-plan a
            # fresh operation if that site becomes unavailable.
            return {chosen: eligible[chosen]}


class ConnectedBackend(Client, PlacementBackend):
    """Placement and lease ownership stay in the deadline-bound SSH child."""

    def __init__(self, channel):
        Client.__init__(self, channel)
        # Keep the original configuration and local API check on every
        # command. The metadata-only path avoids importing the SDK here.
        SkyBackend.__init__(self, preview=True)


def execute(request, start, sites, control=None, channel=None):
    journal = ResourceJournal(Path.home() / ".oc-leases")
    backend = (ConnectedBackend(channel) if channel is not None
               else PlacementBackend(preview=request["action"] == "capacity"))
    if request["action"] == "capacity":
        report, headroom = survey_control(backend, sites, control)
        with journal.lock("placement", wait=True):
            seen = defaultdict(list)
            jobs, slots = inventory(journal, report, seen=seen)
            holds = unrecorded(request.get("starting", []), seen)
            jobs.update(holds)
            priority = set(jobs)
            # A recovered operation must reconcile its existing lease even
            # when that lease is using all the otherwise available capacity.
            prior = {i for i, name in enumerate(request.get("leaseIds", []))
                     if journal.read(name) is not None}
            jobs.update((i, spec) for i, spec in enumerate(request["jobs"]) if i not in prior)
            planned = match(jobs, report, slots, priority=priority)
            # Keep total placements distinct from temporary launch memory.
            # Existing locked placement tickets have already paid this cost.
            starts = (headroom["freeBytes"] // headroom["launchBytes"]
                      if headroom.get("freeBytes") is not None else slots)
            starts -= sum(1 for k in holds if planned[k]["site"])
            for rank, (key, choice) in enumerate(planned.items()):
                choice["rank"] = rank
                if key in priority or not choice["site"]:
                    continue
                if starts <= 0:
                    choice.update(wait="controller", plannedSite=choice["site"], site=None)
                else:
                    starts -= 1
        for i, spec in enumerate(request["jobs"]):
            if i in prior:
                planned[i] = dict(site=None, possible=True, eligible=[], replay=True, rank=-1)
                continue
            # Missing telemetry is not evidence that a size can never fit.
            planned[i]["possible"] = any("_max" not in s or fits(cost(spec, s), s["_max"])
                                         for s in report.values())
        public = {k: {f: v for f, v in s.items() if not f.startswith("_")} for k, s in report.items()}
        return dict(status="capacity", sites=public, slots=slots, controller=headroom,
                    jobs=[planned[i] for i in range(len(request["jobs"]))])
    with ExitStack() as stack:
        backend.control = control
        backend.stack, backend.journal = stack, journal
        backend.name, backend.limit, backend.sites = request["id"], request.get("maxActive"), sites
        return Manager(journal, backend).execute(request, start)
