import logging
import re
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import lru_cache

import dtlpy as dl
from langsmith.run_trees import RunTree
from langsmith.utils import LangSmithConflictError, LangSmithNotFoundError

logger = logging.getLogger("pipeline-tracer")
# the LangSmith client reports a failed batch to its error callback instead of raising
send_errors = []

OVERLAP_SECONDS = 60
LOG_WAIT_SECONDS = 60
LOG_LINES = 2000
IDLE_SECONDS = 3600
# cycles read in parallel and sent to LangSmith together: the batch size bounds the memory held by their logs
BATCH_CYCLES = 100
WORKERS = 8
CYCLE_DONE = {"success", "failed", "terminated"}
EXECUTION_DONE = {"success", "failed", "canceled", "aborted", "system-failure", "terminated"}
LOG_TIMESTAMP = r"^\d{4}-\d\d-\d\dT(\d\d:\d\d:\d\d\.\d{3})\d*\+00:00: "


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def ts(timestamp):
    return datetime.fromisoformat(timestamp)


def run_id(key):
    return uuid.uuid5(uuid.NAMESPACE_URL, f"dataloop/{key}")


def outputs(value):
    return value if isinstance(value, dict) else {"output": value}


def request(method, path, body=None):
    success, response = dl.client_api.gen_request(req_type=method, path=path, json_req=body)
    if not success:
        raise dl.exceptions.PlatformException(response)
    return response.json()


def query(path, filters):
    # numbered pages repeat and skip documents while these change, so each request continues from the creation time of the last document
    filters.sort_by(field="createdAt")
    known = set()
    while True:
        # raw queries because the SDK entities drop fields such as taskNodeItemCount
        page = request("post", path, filters.prepare())
        new = [item for item in page["items"] if item["id"] not in known]
        yield from new
        if not new or not page.get("hasNextPage"):
            return
        known.update(item["id"] for item in new)
        filters.add(field="createdAt", values=new[-1]["createdAt"], operator=dl.FiltersOperations.GREATER_THAN_OR_EQUAL)


def changed_cycles(pipeline_id, since, after):
    filters = dl.Filters(resource=dl.FiltersResource.PIPELINE_EXECUTION, field="pipelineId", values=pipeline_id)
    filters.add(field="createdAt", values=since, operator=dl.FiltersOperations.GREATER_THAN)
    filters.add(field="updatedAt", values=after, operator=dl.FiltersOperations.GREATER_THAN_OR_EQUAL)
    return query("/pipelines/query", filters)


def changed_executions(pipeline_id, after):
    filters = dl.Filters(resource=dl.FiltersResource.EXECUTION, use_defaults=False, field="pipeline.id", values=pipeline_id)
    filters.add(field="updatedAt", values=after, operator=dl.FiltersOperations.GREATER_THAN_OR_EQUAL)
    return query("/query/faas", filters)


def cycle_executions(cycle_id):
    return list(query("/query/faas", dl.Filters(resource=dl.FiltersResource.EXECUTION, use_defaults=False, field="pipeline.executionId", values=cycle_id)))


@lru_cache
def service(service_id):
    return dl.services.get(service_id=service_id)


def execution_logs(execution):
    # pipeline-utils is Dataloop's system service for storage/task/split/merge nodes, its logs are not readable
    if execution["packageName"] == "pipeline-utils":
        return []
    lines = deque(service(execution["serviceId"]).log(execution_id=execution["id"], start=execution["attempt"][0]["timestamp"], view=False), maxlen=LOG_LINES)
    return re.sub(LOG_TIMESTAMP, r"\1 ", "\n".join(lines), flags=re.MULTILINE).splitlines()


def attempts(executions):
    result = []
    for execution in executions:
        # a rerun keeps the execution id and appends to its statusLog, which can be out of order
        log = sorted(execution["statusLog"], key=lambda s: s["timestamp"])
        starts = [i for i, s in enumerate(log) if i == 0 or s["status"] == "rerun"]
        parts = [log[a:b] for a, b in zip(starts, starts[1:] + [len(log)])]
        for index, attempt in enumerate(parts):
            if attempt[-1]["status"] not in EXECUTION_DONE and index + 1 < len(parts):
                # an attempt without a final status is over once it was rerun
                attempt = [*attempt, {"status": "canceled", "timestamp": parts[index + 1][0]["timestamp"], "message": "superseded by a rerun"}]
            result.append({**execution, "attempt": attempt, "key": f"{execution['id']}/{index}" if index else execution["id"]})
    return sorted(result, key=started_at)


def status(execution):
    return execution["attempt"][-1]["status"]


def started_at(execution):
    return execution["attempt"][0]["timestamp"]


def ended_at(execution):
    return execution["attempt"][-1]["timestamp"]


def node_status(node, cycle, executions, last):
    # Dataloop stops updating node statuses once a cycle failed, but still counts task items: above 1 means the item got its status
    if node["type"] == "task" and last and cycle["status"] != "terminated":
        counts = (cycle.get("taskNodeItemCount") or {}).get(node["id"])
        if node["status"] == "in-progress" and isinstance(counts, dict) and counts and all(count > 1 for count in counts.values()):
            return "success"
        return node["status"]
    statuses = [status(e) for e in executions if e["pipeline"]["nodeId"] == node["id"]]
    if not statuses:
        return None
    if any(s not in EXECUTION_DONE for s in statuses):
        return "in-progress"
    return "success" if all(s == "success" for s in statuses) else "failed"


def sync(client, project, pipeline, entry, executions):
    cycle, runs, ended = entry["cycle"], dict(entry["runs"]), set(entry["ended"])
    created, closed, traced = [], [], []
    nodes = {n["id"]: n for n in cycle["nodes"]}

    def start(key, name, run_type, parent, inputs, started, metadata):
        if key not in runs:
            fields = {"name": name, "run_type": run_type, "inputs": inputs, "start_time": ts(started), "extra": {"metadata": metadata}}
            runs[key] = runs[parent].create_child(run_id=run_id(key), **fields) if parent else RunTree(id=run_id(key), project_name=project, ls_client=client, **fields)
            created.append(runs[key])

    def end(key, result, error, finished, metadata=None):
        if key not in ended:
            runs[key].end(outputs=outputs(result), error=error, end_time=ts(finished), metadata=metadata)
            closed.append(runs[key])
            ended.add(key)

    attempted = attempts(executions)
    # a rerun opens a new trace when nothing else in the cycle was running at that moment
    reruns = sorted({started_at(r) for r in attempted if r["attempt"][0]["status"] == "rerun" and not any(
        started_at(o) < started_at(r) and (status(o) not in EXECUTION_DONE or ended_at(o) > started_at(r)) for o in attempted)})
    waiting = False
    for rerun, (lower, upper) in enumerate(zip(["", *reruns], [*reruns, "9"])):
        last = rerun == len(reruns)
        members = [r for r in attempted if lower <= started_at(r) < upper]
        base = f"{cycle['id']}/rerun-{rerun}" if rerun else cycle["id"]
        if not members or base in ended:
            continue
        start(base, f"{pipeline['name']} (rerun {rerun})" if rerun else pipeline["name"], "chain", None, members[0]["input"],
              started_at(members[0]) if rerun else cycle["createdAt"],
              {"dataloop_pipeline_id": pipeline["id"], "dataloop_project_id": pipeline["projectId"], "dataloop_cycle_id": cycle["id"], "dataloop_rerun": rerun})
        by_node = {}
        for execution in members:
            node = nodes[execution["pipeline"]["nodeId"]]
            node_key, key = f"{base}/{node['id']}", f"{base}/{execution['key']}"
            by_node.setdefault(node["id"], []).append(execution)
            start(node_key, node["name"], "chain", base, execution["input"], started_at(execution),
                  {"dataloop_node_id": node["id"], "dataloop_node_type": node["type"]})
            start(key, execution["functionName"], "tool", node_key, execution["input"], started_at(execution),
                  {"dataloop_execution_id": execution["id"], "dataloop_service_id": execution["serviceId"], "dataloop_attempts": execution["attempts"]})
            if key in ended or status(execution) not in EXECUTION_DONE:
                continue
            # logs ship after the execution ends, so the run is closed only once they arrived or the wait is over
            logs = execution_logs(execution)
            settled = execution["packageName"] == "pipeline-utils" or any("[Done] Execution finished" in line for line in logs)
            if not settled and (datetime.now(timezone.utc) - ts(ended_at(execution))).total_seconds() < LOG_WAIT_SECONDS:
                waiting = True
                continue
            final = execution["attempt"][-1]
            running = min((s["timestamp"] for s in execution["attempt"] if s["status"] == "in-progress"), default=None)
            end(key, {**outputs(final.get("output")), "logs": logs}, None if final["status"] == "success" else str(final.get("error") or final.get("message")), ended_at(execution), {
                "dataloop_queued_seconds": round((ts(running or ended_at(execution)) - ts(started_at(execution))).total_seconds(), 3),
                "dataloop_run_seconds": round((ts(ended_at(execution)) - ts(running)).total_seconds(), 3) if running else None})

        # node and cycle statuses are written before the execution status, and a failed cycle keeps nodes in progress, e.g. an item waiting in a labeling task
        statuses = {n["id"]: node_status(n, cycle, members, last) for n in cycle["nodes"]}
        if any(f"{base}/{e['key']}" not in ended for e in members) or (last and (cycle["status"] not in CYCLE_DONE or "in-progress" in statuses.values())):
            continue
        # node runs stay open until the cycle ends because a task node can send items downstream again later
        for node_id, node_executions in by_node.items():
            failed = [e for e in node_executions if status(e) != "success"]
            end(f"{base}/{node_id}", node_executions[-1]["attempt"][-1].get("output"),
                f"{len(failed)} of {len(node_executions)} execution(s) failed" if failed else None,
                cycle["updatedAt"] if last and nodes[node_id]["type"] == "task" else max(ended_at(e) for e in node_executions))
        failed_nodes = [nodes[node_id]["name"] for node_id, node_executions in by_node.items() if any(status(e) != "success" for e in node_executions)]
        final = max(members, key=ended_at)
        end(base, final["attempt"][-1].get("output"),
            "cycle terminated" if last and cycle["status"] == "terminated" else f"failed nodes: {', '.join(failed_nodes)}" if failed_nodes
            else "cycle failed" if last and cycle["status"] == "failed" else None,
            cycle["updatedAt"] if last else ended_at(final))
        traced.append((base, len(members)))
    return {"runs": runs, "ended": ended, "created": created, "closed": closed, "traced": traced, "waiting": waiting,
            "done": cycle["status"] in CYCLE_DONE and set(runs) <= ended}


def poll(client, pipeline, state):
    after = (ts(state["watermark"]) - timedelta(seconds=OVERLAP_SECONDS)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    cycles = {c["id"]: c for c in changed_cycles(pipeline["id"], state["since"], after)}
    executions = {e["id"]: (e["updatedAt"], e["pipeline"]["executionId"]) for e in changed_executions(pipeline["id"], after)}
    seen, cache = state["seen"], state["cycles"]
    changed = {cycle_id for cycle_id, c in cycles.items() if seen.get(cycle_id) != c["updatedAt"]}
    changed |= {cycle_id for execution_id, (updated, cycle_id) in executions.items() if seen.get(execution_id) != updated}
    for cycle_id in changed:
        cache.setdefault(cycle_id, {"cycle": None, "runs": {}, "ended": set()})["touched"] = time.monotonic()
    todo = sorted(changed | state["retry"] & set(cache))
    state["retry"], error = set(todo), None

    def work(cycle_id):
        entry = cache[cycle_id]
        entry["cycle"] = cycles.get(cycle_id) or entry["cycle"] or request("get", f"/pipelines/{pipeline['id']}/executions/{cycle_id}")
        if entry["cycle"]["createdAt"] <= state["since"]:
            return {"created": [], "closed": [], "traced": [], "waiting": False, "done": True}
        return sync(client, f"DDOE Tracing - {pipeline['projectId']}", pipeline, entry, cycle_executions(cycle_id))

    for first in range(0, len(todo), BATCH_CYCLES):
        with ThreadPoolExecutor(WORKERS) as pool:
            futures = {cycle_id: pool.submit(work, cycle_id) for cycle_id in todo[first:first + BATCH_CYCLES]}
        results = {}
        for cycle_id, future in futures.items():
            try:
                results[cycle_id] = future.result()
            except Exception as e:
                error = f"{type(e).__name__}: {e}"
                if error != state["error"]:
                    logger.exception(f"{cycle_id}: sync failed, retrying on the next poll")
                state["error"] = error
        fields = {"exclude": {"child_runs"}, "exclude_none": True}
        send_errors.clear()
        # one batch would merge a run's end into its creation, and LangSmith ignores the creation of a run it already has
        client.batch_ingest_runs(create=[run.model_dump(**fields) for result in results.values() for run in result["created"]])
        client.batch_ingest_runs(update=[run.model_dump(**fields) for result in results.values() for run in result["closed"]])
        if send_errors:
            raise send_errors[-1]
        # a cycle counts as sent only now: after a failed batch everything is built and sent again, LangSmith ignores what it already has
        for cycle_id, result in results.items():
            for base, executed in result["traced"]:
                # late writes make Dataloop report a finished cycle as changed again, which sends its trace again
                if base not in state["counted"]:
                    logger.info(f"{base}: traced {executed} execution(s) of {pipeline['name']}")
                    state["counted"][base] = cycle_id
                    # runs sent again after a restart were counted before it
                    if cache[cycle_id]["cycle"]["updatedAt"] > state["resumed"]:
                        state["traced"] += 1
                        state["last"] = max(state["last"] or "", cache[cycle_id]["cycle"]["updatedAt"])
            if result["done"]:
                del cache[cycle_id]
            else:
                cache[cycle_id].update(runs=result["runs"], ended=result["ended"])
            if not result["waiting"]:
                state["retry"].discard(cycle_id)
    state["error"] = error
    state["seen"] = {**{cycle_id: c["updatedAt"] for cycle_id, c in cycles.items()}, **{execution_id: updated for execution_id, (updated, _) in executions.items()}}
    state["watermark"] = max([state["watermark"], *state["seen"].values()])
    # a restart continues from the saved position, which stays behind every cycle that still has to be sent
    state["saved"] = min([state["watermark"], *(cache[cycle_id]["cycle"]["updatedAt"] for cycle_id in state["retry"] if cache[cycle_id]["cycle"])])
    current = set(cycles) | {cycle_id for _, cycle_id in executions.values()} | set(cache)
    state["counted"] = {base: cycle_id for base, cycle_id in state["counted"].items() if cycle_id in current}
    # the cache only saves repeated sends: a dropped cycle is rebuilt from Dataloop the next time it changes
    for cycle_id in [i for i, entry in cache.items() if time.monotonic() - entry["touched"] > IDLE_SECONDS]:
        del cache[cycle_id]


def close(client, pipeline, state, error):
    open_runs = [run.id for entry in state["cycles"].values() for key, run in entry["runs"].items() if key not in entry["ended"]]
    try:
        # runs opened before a restart or dropped from the cache are only known to LangSmith
        open_runs += [run.id for run in client.list_runs(
            project_name=f"DDOE Tracing - {pipeline['projectId']}", select=["id"],
            filter=f'and(eq(status, "pending"), eq(metadata_key, "dataloop_pipeline_id"), eq(metadata_value, "{pipeline["id"]}"))')]
    except LangSmithNotFoundError:
        pass
    finished = datetime.now(timezone.utc)
    for run in open_runs:
        try:
            client.update_run(run, error=error, end_time=finished)
        except LangSmithConflictError:
            pass
