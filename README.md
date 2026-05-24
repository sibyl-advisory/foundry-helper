# foundry-helper

Small utilities for working with Palantir Foundry from outside the platform.

## `fetch_pipeline.py`

Pull a Pipeline Builder (Eddie / Pepin) pipeline and convert it through three stages:

1. **Fetch** — `GET {stack}/eddie/api/pipelines-v2/{rid}/all-information`
2. **Convert JSON shape** — reshape the response into the `builder-copy-v2` clipboard payload the Pipeline Builder UI uses
3. **Convert to PySpark** *(optional)* — send the `builder-copy-v2` JSON to Claude and emit a runnable `transforms-python` module

Each stage is a standalone function in `fetch_pipeline.py`; the CLI wires them together.

### Install

```bash
pip install httpx anthropic
```

### Auth

- Foundry: pass a bearer token via `--token`. Short-lived user tokens work fine for local use.
- Anthropic (only needed for stage 3): export `ANTHROPIC_API_KEY`.

### Usage

```bash
# Stages 1 + 2 only
python fetch_pipeline.py \
  --stack https://<your-stack>.palantirfoundry.com \
  --pipeline-rid ri.eddie.main.pipeline.<uuid> \
  --token "$FOUNDRY_TOKEN" \
  --out pipeline_builder_copy.json

# All three stages
export ANTHROPIC_API_KEY=sk-ant-...
python fetch_pipeline.py \
  --stack https://<your-stack>.palantirfoundry.com \
  --pipeline-rid ri.eddie.main.pipeline.<uuid> \
  --token "$FOUNDRY_TOKEN" \
  --out pipeline_builder_copy.json \
  --pyspark-out pipeline_transforms.py
```

Flags:

| Flag | Purpose |
|---|---|
| `--stack` | Foundry stack URL |
| `--pipeline-rid` | The `ri.eddie.main.pipeline.…` to fetch |
| `--token` | Foundry bearer token |
| `--out` | Stage 2 output path (`builder-copy-v2` JSON) |
| `--raw-out` | Optional: also save the raw `/all-information` response |
| `--pyspark-out` | Run stage 3 and write PySpark to this path |
| `--model` | Anthropic model for stage 3 (default `claude-opus-4-7`) |
| `--skip-compass` | Skip Compass display-name lookups (faster, less pretty output) |

### How stage 3 works

The system prompt that describes the `builder-copy-v2` schema and the transform/expression vocabulary is **static**, so it's marked with `cache_control: {type: "ephemeral"}`. Repeated runs hit the prompt cache and pay roughly 0.1× for the prefix instead of full input rate.

The user message carries only the per-pipeline JSON.
