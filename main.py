import json
import logging
import os
import tempfile
import threading
import time

import dtlpy as dl
import psutil
import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from langsmith import Client

import tracer

logger = logging.getLogger("pipeline-tracer")

ROOT = os.path.dirname(os.path.abspath(__file__))
POLL_SECONDS = 5
SAVE_SECONDS = 60
STATE_FILE = "tracked.json"

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origin_regex=r"https://[a-z0-9.-]+\.dataloop\.ai", allow_methods=["GET"])
tracked = {}
runtime = {"project": None, "polled": time.monotonic(), "saved": None}


def new_state(pipeline, since, watermark, traced=0, last=None):
    return {"pipeline": pipeline, "since": since, "watermark": watermark, "saved": watermark, "resumed": last or watermark, "cycles": {}, "seen": {}, "retry": set(),
            "counted": {}, "traced": traced, "last": last, "error": None, "stopped": False}


def save():
    state = json.dumps([{"pipeline": s["pipeline"], "since": s["since"], "watermark": s["saved"], "traced": s["traced"], "last": s["last"]}
                        for s in list(tracked.values()) if not s["stopped"]])
    if state == runtime["saved"]:
        return
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, STATE_FILE)
        with open(path, "w", encoding="utf-8") as f:
            f.write(state)
        runtime["project"].artifacts.upload(filepath=path, package_name="pipeline-tracer", overwrite=True)
    runtime["saved"] = state


def loop(client):
    saved = time.monotonic()
    while True:
        for pipeline_id, state in list(tracked.items()):
            try:
                if state["stopped"]:
                    tracer.close(client, state["pipeline"], state, "tracing stopped")
                    del tracked[pipeline_id]
                    continue
                tracer.poll(client, state["pipeline"], state)
            except Exception as e:
                error = f"{type(e).__name__}: {e}"
                if error != state["error"]:
                    logger.exception(f"{state['pipeline']['name']}: poll failed, retrying every {POLL_SECONDS} s")
                state["error"] = error
        if time.monotonic() - saved > SAVE_SECONDS:
            try:
                names = {p.id: p.name for p in runtime["project"].pipelines.list().all()}
                for pipeline_id, state in list(tracked.items()):
                    state["pipeline"]["name"] = names.get(pipeline_id, state["pipeline"]["name"])
                    state["stopped"] = state["stopped"] or pipeline_id not in names
                save()
                saved = time.monotonic()
            except Exception:
                logger.exception("saving the tracer state failed, retrying on the next poll")
        runtime["polled"] = time.monotonic()
        time.sleep(POLL_SECONDS)


def start():
    # the poll sends its own batches: a failed one reaches the callback and fails the poll, background batching would only log it
    client = Client(auto_batch_tracing=False, tracing_error_callback=tracer.send_errors.append)
    # the client warns about every failed batch, the poll already logs each new error once
    logging.getLogger("langsmith.client").setLevel(logging.ERROR)
    runtime["project"] = dl.projects.get(project_id=os.environ["PROJECT_ID"])
    try:
        saved = json.load(runtime["project"].artifacts.download(artifact_name=STATE_FILE, package_name="pipeline-tracer", save_locally=False))
    except dl.exceptions.NotFound:
        saved = []
    for entry in saved:
        tracked[entry["pipeline"]["id"]] = new_state(**entry)
    logger.info(f"tracing {[s['pipeline']['name'] for s in tracked.values()]} into {client.api_url}")
    return client


@app.get("/api/pipelines")
def pipelines():
    result = []
    for pipeline in runtime["project"].pipelines.list().all():
        state = tracked.get(pipeline.id)
        on = state is not None and not state["stopped"]
        result.append({"id": pipeline.id, "name": pipeline.name, "status": pipeline.status, "tracked": on,
                       "open": len(state["cycles"]) if on else 0, "traced": state["traced"] if on else 0, "last": state["last"] if on else None,
                       "error": state["error"] if on else None})
    return {"pipelines": sorted(result, key=lambda p: p["name"].lower()), "stalled": time.monotonic() - runtime["polled"] > 300}


@app.post("/api/pipelines/{pipeline_id}/track")
def track(pipeline_id: str):
    if pipeline_id in tracked:
        tracked[pipeline_id]["stopped"] = False
    else:
        pipeline = dl.pipelines.get(pipeline_id=pipeline_id)
        since = tracer.now()
        tracked[pipeline_id] = new_state({"id": pipeline.id, "name": pipeline.name, "projectId": pipeline.project_id}, since, since)
    save()
    return {"tracked": True}


@app.delete("/api/pipelines/{pipeline_id}/track")
def untrack(pipeline_id: str):
    if pipeline_id in tracked:
        tracked[pipeline_id]["stopped"] = True
        save()
    return {"tracked": False}


@app.get("/api/health")
def health():
    return {"seconds_since_poll": round(time.monotonic() - runtime["polled"]), "tracked": len(tracked), "open": sum(len(s["cycles"]) for s in list(tracked.values())),
            "memory_mb": round(psutil.Process().memory_info().rss / 2 ** 20)}


@app.get("/")
def index():
    return RedirectResponse("/tracer/")


@app.get("/tracer/dataloop.json")
def dev_manifest():
    return FileResponse(os.path.join(ROOT, "dataloop_dev.json"))


app.mount("/tracer", StaticFiles(directory=os.path.join(ROOT, "panels", "tracer"), html=True), name="tracer")


class Runner(dl.BaseServiceRunner):
    def __init__(self):
        dl.client_api.verbose.disable_progress_bar = True
        logging.getLogger("dtlpy").setLevel(logging.WARNING)
        client = start()
        # a service pod carries thousands of environment variables and requests scans them all for proxy settings on every call
        dl.client_api.session.trust_env = False
        threading.Thread(target=uvicorn.run, args=(app,), kwargs={"host": "0.0.0.0", "port": 3000, "timeout_keep_alive": 60, "access_log": False}, daemon=True).start()
        # the loop never returns: only the thread that runs __init__ writes regular service logs, other threads write system logs
        loop(client)

    def run(self):
        pass


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    threading.Thread(target=loop, args=(start(),), daemon=True).start()
    uvicorn.run(app, host="0.0.0.0", port=3017, ssl_keyfile=os.path.join(ROOT, "certs", "local.key"), ssl_certfile=os.path.join(ROOT, "certs", "local.crt"))
