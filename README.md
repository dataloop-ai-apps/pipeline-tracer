# Pipeline Tracer

**Pipeline Tracer** follows the pipelines of a **DDOE** project and sends every pipeline run to **[LangSmith](https://docs.langchain.com/langsmith/home)** as one trace, live. You pick the pipelines in a panel; each run then shows up in LangSmith with its nodes, executions, inputs, outputs, logs and timings.

## Features

- **One trace per pipeline run**: the run is the root, each node is a step, each execution is a step under its node.
- **Live**: a trace appears when the run starts and fills in as executions start and finish.
- **Everything needed to debug a run**: execution input and output, the error, the execution log, and how long it queued and ran.
- **Reruns kept apart**: rerunning a finished run creates a new trace named `<pipeline> (rerun N)`, the original stays as it was.
- **Survives restarts**: the selection and the position are stored in the project, and after a restart the tracer continues where it stopped without duplicating or losing runs.
- **Built for bursts**: runs are read in parallel and written to LangSmith in batches, so a burst of a thousand executions is traced within about a minute.

## Prerequisites

- **LangSmith API key**: create one in LangSmith under *Settings → API keys*.
- **DDOE integrations** (type *Key Value*), selected when installing the app:
  - **LangSmith API key** (required): the key above.
  - **LangSmith endpoint** (optional): the API URL of the workspace region, for example `https://eu.api.smith.langchain.com`. Without it the US region `https://api.smith.langchain.com` is used. The region is the one in the address of the LangSmith UI (`eu.smith.langchain.com` is EU); an API key does not show it.

## Usage

Open **Pipeline Tracer** in the project's side menu and switch **Trace** on for a pipeline.

- Tracing starts with the next run. Runs that started before the switch are not traced.
- Traces go to the LangSmith project `DDOE Tracing - <DDOE project ID>`.
- Switching **Trace** off closes the runs that are still open in LangSmith with the error `tracing stopped`.
- The row shows the last error when a poll failed, for example a rejected API key or an endpoint of the wrong region (`403 Forbidden`). The tracer retries on every poll.

| Column | Meaning |
| --- | --- |
| Running | Pipeline runs that are being traced right now |
| Traced | Runs written to LangSmith since tracing was switched on. Around a restart of the service the number can be off by a few runs |
| Last trace | When the most recent traced run finished |

### What a trace contains

| LangSmith run | Source | Content |
| --- | --- | --- |
| Root (`chain`) | Pipeline run (cycle) | Input of the first execution, output of the last one, `failed nodes: ...` when the run failed |
| Node (`chain`) | Pipeline node | Closed when the run ends, failed when one of its executions failed |
| Execution (`tool`) | Execution of the node's function | Input, output, error, `logs`, `dataloop_queued_seconds`, `dataloop_run_seconds` |

Every run carries `dataloop_pipeline_id` in its metadata, the root also `dataloop_cycle_id`, `dataloop_project_id` and `dataloop_rerun`, so traces can be filtered in LangSmith.

## Behavior and limits

- **Logs**: an execution is closed in LangSmith once its log is complete, or 60 seconds after it ended. The last 2000 log lines are kept.
- **Terminated runs**: executions of a terminated run keep running in DDOE; the trace closes with `cycle terminated` when they have ended.
- **Waiting runs**: a run that waits, for example on a labeling task, stays open in LangSmith and continues when it moves on.
- **Throughput**: pipelines are polled every 5 seconds, one after another. Changed runs are read 8 at a time and sent to LangSmith 100 runs per batch; about 17 runs per second were measured on a `regular-s` pod. Nothing is dropped during a burst. The panel shows a notice while the tracer is more than 5 minutes behind.
- **Outages**: when DDOE or LangSmith cannot be reached, the tracer retries every 5 seconds and catches up afterwards.
- **Restarts**: the selection, the position and the counters are stored every minute in `tracked.json`, an artifact of the package `pipeline-tracer` in the project's Binaries dataset. After a restart the tracer sends again what changed shortly before it stopped; LangSmith ignores what it already has.
- **Service log**: one line per finished trace and one per new error. DDOE can drop some of these lines when hundreds are written in the same second.
- **Health**: `GET /api/health` on the service returns the seconds since the last poll, the open runs and the memory in use.
- **One replica**: the service must run with exactly one replica, as configured in the manifest.

## Runner image

The service runs on `gcr.io/viewo-g/piper/agent/cpu/pipeline-tracer:0.0.1`, built from the `Dockerfile` in this repository:

```
docker build -t gcr.io/viewo-g/piper/agent/cpu/pipeline-tracer:0.0.1 .
docker push gcr.io/viewo-g/piper/agent/cpu/pipeline-tracer:0.0.1
```

When the image name or tag changes, update `runnerImage` in `dataloop.json`.

## Development

The panel can be developed inside the console from a local machine:

```
set PROJECT_ID=<DDOE project ID>
set LANGSMITH_API_KEY=<key>
python main.py
```

This serves the panel over HTTPS on port 3017 with the certificate in `certs/` (not in the repository). Install it as a dev app from `https://local.dataloop.ai:3017/tracer/dataloop.json`.

## Tests

```
python -m unittest discover -s tests
```

The tests run without DDOE or LangSmith access.

## Acknowledgments

This project sends traces to **[LangSmith](https://www.langchain.com/langsmith)**, a product of LangChain. Use of LangSmith is subject to LangChain's terms and to the plan of the workspace that owns the API key.
