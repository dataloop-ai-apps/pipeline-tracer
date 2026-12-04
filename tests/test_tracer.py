import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import tracer

PIPELINE = {"id": "pipe", "name": "Docs", "projectId": "proj"}
NODES = [{"id": "n1", "name": "Parse", "type": "code", "status": "success"}, {"id": "n2", "name": "Export", "type": "code", "status": "success"}]


def at(second):
    return f"2026-01-01T00:{second // 60:02d}:{second % 60:02d}.000Z"


def cycle(status, updated=90):
    return {"id": "c1", "status": status, "createdAt": at(0), "updatedAt": at(updated), "nodes": NODES}


def execution(execution_id, node, *log):
    return {"id": execution_id, "functionName": f"run_{node}", "packageName": "pkg", "serviceId": "svc", "attempts": 0, "input": {"item": "i1"},
            "updatedAt": at(max(second for _, second in log)), "pipeline": {"id": "pipe", "executionId": "c1", "nodeId": node},
            "statusLog": [{"status": status, "timestamp": at(second), "output": {"ok": status == "success"}, "message": f"{status} message"} for status, second in log]}


class Client:
    def __init__(self):
        self.batches, self.failure = [], None

    def batch_ingest_runs(self, create=(), update=()):
        if self.failure:
            tracer.send_errors.append(self.failure)
        elif create or update:
            self.batches.append(([run["name"] for run in create], [run.get("error") or "success" for run in update]))


class SyncTest(unittest.TestCase):
    def setUp(self):
        self.entry, self.created, self.closed = {"runs": {}, "ended": set()}, [], []
        patch = mock.patch.object(tracer, "execution_logs", return_value=["00:00:01.000 hello", "[Done] Execution finished"])
        patch.start()
        self.addCleanup(patch.stop)

    def sync(self, cycle_json, *executions):
        self.entry["cycle"] = cycle_json
        result = tracer.sync(Client(), "LangSmith project", PIPELINE, self.entry, list(executions))
        self.entry.update(runs=result["runs"], ended=result["ended"])
        self.created += result["created"]
        self.closed += result["closed"]
        return result["done"], result["waiting"]

    def names(self):
        return [run.name for run in self.created]

    def results(self):
        return [run.error or "success" for run in self.closed]

    def test_traces_a_cycle_from_start_to_end(self):
        first = execution("e1", "n1", ("created", 1), ("in-progress", 2))
        self.assertEqual(self.sync(cycle("in-progress"), first), (False, False))
        self.assertEqual((self.names(), self.results()), (["Docs", "Parse", "run_n1"], []))
        done = [execution("e1", "n1", ("created", 1), ("in-progress", 2), ("success", 30)), execution("e2", "n2", ("created", 31), ("in-progress", 32), ("success", 60))]
        self.assertEqual(self.sync(cycle("success"), *done), (True, False))
        self.assertEqual(self.names(), ["Docs", "Parse", "run_n1", "Export", "run_n2"])
        self.assertEqual(self.results(), ["success"] * 5)
        root = self.closed[-1]
        self.assertEqual((root.name, root.end_time, root.outputs), ("Docs", tracer.ts(at(90)), {"ok": True}))
        run = self.closed[0].model_dump(exclude={"child_runs"}, exclude_none=True)
        self.assertEqual((run["outputs"]["logs"][0], run["extra"]["metadata"]["dataloop_queued_seconds"], run["extra"]["metadata"]["dataloop_run_seconds"]), ("00:00:01.000 hello", 1.0, 28.0))
        self.assertEqual((run["extra"]["metadata"]["dataloop_pipeline_id"], run["extra"]["metadata"]["dataloop_execution_id"], run["parent_run_id"], run["trace_id"]),
                         ("pipe", "e1", tracer.run_id("c1/n1"), tracer.run_id("c1")))
        self.assertEqual(run["dotted_order"].count("."), 2)

    def test_sends_everything_again_after_a_restart(self):
        done = execution("e1", "n1", ("created", 1), ("in-progress", 2), ("success", 30))
        self.sync(cycle("success"), done)
        first = [(run.id, run.dotted_order) for run in self.created], [run.id for run in self.closed]
        self.entry, self.created, self.closed = {"runs": {}, "ended": set()}, [], []
        self.assertEqual(self.sync(cycle("success"), done), (True, False))
        self.assertEqual(([(run.id, run.dotted_order) for run in self.created], [run.id for run in self.closed]), first)

    def test_does_not_change_the_cache_entry_before_the_batch_was_sent(self):
        self.entry["cycle"] = cycle("success")
        tracer.sync(Client(), "LangSmith project", PIPELINE, self.entry, [execution("e1", "n1", ("created", 1), ("in-progress", 2), ("success", 30))])
        self.assertEqual((self.entry["runs"], self.entry["ended"]), ({}, set()))

    def test_failed_execution_fails_its_node_and_the_trace(self):
        self.sync(cycle("failed"), execution("e1", "n1", ("created", 1), ("in-progress", 2), ("failed", 30)))
        self.assertEqual(self.results(), ["failed message", "1 of 1 execution(s) failed", "failed nodes: Parse"])

    def test_failed_cycle_fails_the_trace_even_when_every_execution_succeeded(self):
        self.sync(cycle("failed"), execution("e1", "n1", ("created", 1), ("in-progress", 2), ("success", 30)))
        self.assertEqual(self.results(), ["success", "success", "cycle failed"])

    def test_rerun_of_a_finished_cycle_is_a_new_trace(self):
        rerun = execution("e1", "n1", ("created", 1), ("in-progress", 2), ("failed", 30), ("rerun", 100), ("in-progress", 101), ("success", 120))
        self.assertEqual(self.sync(cycle("success", updated=125), rerun), (True, False))
        self.assertEqual(self.names(), ["Docs", "Parse", "run_n1", "Docs (rerun 1)", "Parse", "run_n1"])
        roots = [run for run in self.closed if run.name.startswith("Docs")]
        self.assertEqual([(r.error, r.end_time) for r in roots], [("failed nodes: Parse", tracer.ts(at(30))), (None, tracer.ts(at(125)))])

    def test_attempt_without_a_final_status_ends_when_it_is_rerun(self):
        stuck = execution("e1", "n1", ("created", 1), ("rerun", 50), ("in-progress", 51))
        self.assertEqual(self.sync(cycle("in-progress"), stuck), (False, False))
        self.assertEqual(self.results(), ["superseded by a rerun", "1 of 1 execution(s) failed", "failed nodes: Parse"])
        self.assertEqual(self.names()[3:], ["Docs (rerun 1)", "Parse", "run_n1"])

    def test_terminated_cycle_closes_once_its_executions_ended(self):
        self.assertEqual(self.sync(cycle("terminated"), execution("e1", "n1", ("created", 1), ("in-progress", 2))), (False, False))
        self.assertEqual(self.results(), [])
        self.assertEqual(self.sync(cycle("terminated"), execution("e1", "n1", ("created", 1), ("in-progress", 2), ("success", 120))), (True, False))
        self.assertEqual(self.results(), ["success", "success", "cycle terminated"])

    def test_waits_for_the_logs_of_a_fresh_execution(self):
        recent = tracer.now()
        fresh = execution("e1", "n1", ("created", 1), ("success", 2))
        fresh["statusLog"][-1]["timestamp"] = recent
        tracer.execution_logs.return_value = ["still shipping"]
        self.assertEqual(self.sync({**cycle("success"), "updatedAt": recent}, fresh), (False, True))
        self.assertEqual(self.results(), [])


class QueryTest(unittest.TestCase):
    def test_continues_after_the_last_document_and_drops_repeated_ones(self):
        documents = [{"id": f"d{i}", "createdAt": at(i // 2)} for i in range(7)]
        bodies = []

        def request(method, path, body):
            bodies.append(body)
            after = max([condition["createdAt"]["$gte"] for condition in body["filter"]["$and"] if "createdAt" in condition], default="")
            matching = [d for d in documents if d["createdAt"] >= after]
            return {"items": matching[:3], "hasNextPage": len(matching) > 3}

        with mock.patch.object(tracer, "request", side_effect=request):
            found = list(tracer.query("/query/faas", tracer.dl.Filters(resource=tracer.dl.FiltersResource.EXECUTION, use_defaults=False, field="pipeline.id", values="pipe")))
        self.assertEqual(([d["id"] for d in found], bodies[0]["sort"], {body["page"] for body in bodies}), ([f"d{i}" for i in range(7)], {"createdAt": "ascending"}, {0}))


class PollTest(unittest.TestCase):
    def setUp(self):
        self.client, self.cycles, self.executions = Client(), [cycle("in-progress")], [execution("e1", "n1", ("created", 1), ("in-progress", 2))]
        for name, value in (("changed_cycles", lambda *a: self.cycles), ("changed_executions", lambda *a: self.executions),
                            ("cycle_executions", lambda cycle_id: self.executions), ("execution_logs", lambda e: self.logs)):
            patch = mock.patch.object(tracer, name, side_effect=value)
            patch.start()
            self.addCleanup(patch.stop)
        start = "2025-12-31T00:00:00.000Z"
        self.state = {"since": start, "watermark": start, "saved": start, "resumed": start, "cycles": {}, "seen": {}, "retry": set(), "counted": {}, "traced": 0, "last": None, "error": None}
        self.logs = ["[Done] Execution finished"]

    def finish(self):
        self.cycles, self.executions = [cycle("success", updated=95)], [execution("e1", "n1", ("created", 1), ("in-progress", 2), ("success", 95))]

    def test_sends_only_when_a_cycle_changed(self):
        tracer.poll(self.client, PIPELINE, self.state)
        tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((self.client.batches, self.state["watermark"], self.state["saved"], list(self.state["cycles"])), ([(["Docs", "Parse", "run_n1"], [])], at(90), at(90), ["c1"]))
        self.finish()
        with self.assertLogs("pipeline-tracer", "INFO") as logs:
            tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((self.client.batches[1], self.state["watermark"], self.state["cycles"]), (([], ["success"] * 3), at(95), {}))
        self.assertEqual((logs.output, self.state["traced"], self.state["last"]), (["INFO:pipeline-tracer:c1: traced 1 execution(s) of Docs"], 1, at(95)))

    def test_sends_creations_and_ends_in_separate_batches(self):
        self.finish()
        tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((self.client.batches, self.state["cycles"]), ([(["Docs", "Parse", "run_n1"], []), ([], ["success"] * 3)], {}))

    def test_counts_a_trace_once_when_the_cycle_is_reported_as_changed_again(self):
        self.finish()
        tracer.poll(self.client, PIPELINE, self.state)
        self.executions[0]["updatedAt"] = at(94)
        tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((len(self.client.batches), self.state["traced"], self.state["counted"]), (4, 1, {"c1": "c1"}))

    def test_does_not_count_runs_that_are_sent_again_after_a_restart(self):
        self.finish()
        self.state["resumed"] = at(95)
        tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((len(self.client.batches), self.state["traced"], self.state["last"]), (2, 0, None))

    def test_failed_batch_stops_the_poll_and_everything_is_sent_again(self):
        self.finish()
        self.client.failure = tracer.LangSmithNotFoundError("LangSmith is down")
        with self.assertRaises(tracer.LangSmithNotFoundError):
            tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((self.state["retry"], self.state["watermark"], self.state["saved"], self.state["seen"], self.state["cycles"]["c1"]["runs"]),
                         ({"c1"}, "2025-12-31T00:00:00.000Z", "2025-12-31T00:00:00.000Z", {}, {}))
        self.client.failure = None
        tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((len(self.client.batches), self.state["retry"], self.state["cycles"]), (2, set(), {}))

    def test_retries_a_failed_or_waiting_cycle_and_keeps_the_saved_position_behind_it(self):
        self.finish()
        with mock.patch.object(tracer, "sync", side_effect=KeyError("unexpected")), self.assertLogs("pipeline-tracer", "ERROR"):
            tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((self.state["error"], self.state["retry"], self.state["watermark"], self.client.batches), ("KeyError: 'unexpected'", {"c1"}, at(95), []))
        self.executions[0]["statusLog"][-1]["timestamp"] = tracer.now()
        self.logs = ["still shipping"]
        self.cycles.append({**cycle("in-progress", updated=200), "id": "c2"})
        with mock.patch.object(tracer, "cycle_executions", side_effect=lambda cycle_id: self.executions if cycle_id == "c1" else []):
            tracer.poll(self.client, PIPELINE, self.state)
            self.assertEqual((self.state["error"], self.state["retry"], self.state["watermark"], self.state["saved"]), (None, {"c1"}, at(200), at(95)))
            self.logs = ["[Done] Execution finished"]
            tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((self.state["retry"], self.client.batches[-1], self.state["saved"], list(self.state["cycles"])), (set(), ([], ["success"] * 3), at(200), ["c2"]))

    def test_sends_a_burst_in_several_batches(self):
        self.cycles = [{**cycle("in-progress"), "id": f"c{i}"} for i in range(tracer.BATCH_CYCLES + 1)]
        self.executions = []
        with mock.patch.object(tracer, "cycle_executions", side_effect=lambda cycle_id: [
                {**execution(f"e-{cycle_id}", "n1", ("created", 1)), "pipeline": {"id": "pipe", "executionId": cycle_id, "nodeId": "n1"}}]):
            tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual([len(names) for names, _ in self.client.batches], [3 * tracer.BATCH_CYCLES, 3])

    def test_ignores_cycles_created_before_tracing_started(self):
        self.state["since"] = at(5)
        self.cycles = []
        with mock.patch.object(tracer, "request", return_value=cycle("in-progress")):
            tracer.poll(self.client, PIPELINE, self.state)
        self.assertEqual((self.client.batches, self.state["cycles"]), ([], {}))


if __name__ == "__main__":
    unittest.main()
