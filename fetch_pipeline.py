"""
foundry-helper · fetch_pipeline.py

Pull a Foundry Pipeline Builder (Eddie / Pepin) pipeline and convert it into:
  (1) the raw `/all-information` JSON           — STEP 1
  (2) the "builder-copy-v2" clipboard shape     — STEP 2 (pure Python)
  (3) a runnable PySpark transforms module      — STEP 3 (Anthropic LLM call)

Each step is a separate function and can be invoked independently. The CLI
wires them together.

Usage:
  export ANTHROPIC_API_KEY=sk-ant-...
  python fetch_pipeline.py \
      --stack https://<your-stack>.palantirfoundry.com \
      --pipeline-rid ri.eddie.main.pipeline.<uuid> \
      --token <bearer> \
      --out pipeline_builder_copy.json \
      --pyspark-out pipeline_transforms.py
"""
import argparse
import json
import math
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import httpx

CUSTOM_METADATA = {
    "BUILDER_QUICK_PREVIEW_FOUNDRY_FIELD_SCHEMA_CUSTOM_METADATA_KEY": {},
    "BUILDER_FOUNDRY_FIELD_SCHEMA_CUSTOM_METADATA_KEY": {},
}


# ============================================================================
# STEP 1 — FETCH FROM FOUNDRY
# Hit the Pipeline Builder API and pull the full pipeline definition.
# Endpoint mirrors the pattern used in our Foundry-API-setup repo:
#   GET {stack}/eddie/api/pipelines-v2/{rid}/all-information
# ============================================================================

def step1_fetch_pipeline_from_foundry(
    client: httpx.Client, stack: str, pipeline_rid: str
) -> dict:
    """Fetch a pipeline's full `/all-information` payload."""
    url = f"{stack}/eddie/api/pipelines-v2/{pipeline_rid}/all-information"
    resp = client.get(url, timeout=60)
    resp.raise_for_status()
    return resp.json()


def lookup_resource_name(
    client: httpx.Client, stack: str, rid: str
) -> Optional[str]:
    """Look up a Compass resource's display name. Returns None on failure."""
    for path in (
        f"/compass/api/resources/{rid}",
        f"/compass/api/v2/resources/{rid}",
    ):
        try:
            r = client.get(f"{stack}{path}", timeout=30)
            if r.status_code != 200:
                continue
            data = r.json()
            for key in ("name", "displayName"):
                if data.get(key):
                    return data[key]
        except Exception:  # noqa: BLE001
            continue
    return None


# ============================================================================
# STEP 2 — CONVERT JSON SHAPE (pure Python, no LLM)
# The Foundry endpoint returns {pipeline, sandbox, snapshot, display, ...}.
# This step reshapes that into the same "builder-copy-v2" payload that the
# Pipeline Builder UI puts on your clipboard when you copy a subgraph.
# ============================================================================

def _column_type_string(col: dict) -> str:
    """Extract the type-string like DOUBLE / INTEGER / STRING / LONG from a column."""
    try:
        physical = col["type"]["types"][0]["physicalType"]
        return physical["type"].upper()
    except (KeyError, IndexError, TypeError):
        return "UNKNOWN"


def _schema(columns: List[dict]) -> List[dict]:
    return [
        {
            "name": c["name"],
            "type": _column_type_string(c),
            "customMetadata": CUSTOM_METADATA,
        }
        for c in columns
    ]


def _safe_position(p: Optional[dict]) -> Optional[dict]:
    """Drop NaN positions (transforms whose layout was never set)."""
    if not p:
        return None
    x = p.get("xPosition")
    y = p.get("yPosition")
    try:
        if isinstance(x, str) and x == "NaN":
            return None
        if isinstance(y, str) and y == "NaN":
            return None
        if isinstance(x, float) and math.isnan(x):
            return None
        if isinstance(y, float) and math.isnan(y):
            return None
    except Exception:  # noqa: BLE001
        return None
    return {"x": x, "y": y}


def step2_convert_to_builder_copy_v2(
    all_info: dict,
    resource_name_lookup: Optional[Dict[str, str]] = None,
) -> dict:
    """Reshape `/all-information` into the builder-copy-v2 clipboard payload."""
    snap = all_info.get("snapshot", {}) or {}
    disp = all_info.get("display", {}) or {}
    resource_name_lookup = resource_name_lookup or {}

    instantiated_transforms = snap.get("transforms", []) or []

    clusters_disp = disp.get("clusters", []) or []
    clusters = [{"id": c["id"], "name": c.get("name", "")} for c in clusters_disp]

    transform_id_to_cluster_id: Dict[str, str] = {}
    for t in disp.get("transforms", []) or []:
        tid = t.get("transform")
        cid = t.get("cluster")
        if tid and cid:
            transform_id_to_cluster_id[tid] = cid

    targets_out: List[dict] = []
    primary_tables: Dict[str, dict] = {}
    dataset_target_id_to_resource_name: Dict[str, str] = {}

    for tgt in snap.get("targets", []) or []:
        tgt_id = tgt["id"]
        dataset_block = (tgt.get("target", {}) or {}).get("dataset", {}) or {}
        columns = dataset_block.get("columns", []) or []
        backing_rid = dataset_block.get("datasetRid")
        relative_path = dataset_block.get("relativePathToCreateAt")

        target_record: Dict[str, Any] = {"id": tgt_id, "dataset": {}}
        if backing_rid:
            target_record["dataset"]["backingDatasetRid"] = backing_rid
            target_record["dataset"]["schema"] = _schema(columns)
            target_record["dataset"]["expectationChecks"] = []
            target_record["dataset"]["isStream"] = False
            target_record["type"] = "builtDataset"
            name = resource_name_lookup.get(backing_rid)
            if name:
                dataset_target_id_to_resource_name[tgt_id] = name
        else:
            target_record["dataset"]["relativePath"] = relative_path or ""
            target_record["dataset"]["schema"] = _schema(columns)
            target_record["dataset"]["expectationChecks"] = []
            target_record["dataset"]["isStream"] = False
            target_record["type"] = "unbuiltDataset"

        targets_out.append(target_record)

        source = tgt.get("source", {}) or {}
        if source.get("type") == "transform":
            tinfo = source.get("transform", {}) or {}
            primary_tables[tgt_id] = {
                "id": tinfo.get("instantiatedTransformId"),
                "outputId": tinfo.get("outputParameterId"),
                "type": "transform",
            }

    dataset_nodes: List[dict] = []
    for ds in disp.get("datasets", []) or []:
        rid = ds.get("rid")
        if not rid:
            continue
        read_mode = ds.get("readMode", {}) or {}
        default_read_mode = (read_mode.get("type") or "snapshot").upper()
        dataset_nodes.append(
            {
                "rid": rid,
                "displayName": resource_name_lookup.get(rid, rid),
                "defaultReadMode": default_read_mode,
                "type": "tabular",
            }
        )

    node_positions: Dict[str, dict] = {}
    for c in clusters_disp:
        pos = _safe_position(c.get("position"))
        if pos:
            node_positions[c["id"]] = pos
    for ds in disp.get("datasets", []) or []:
        pos = _safe_position(ds.get("position"))
        if pos and ds.get("rid"):
            node_positions[ds["rid"]] = pos
    for tg in disp.get("targets", []) or []:
        pos = _safe_position(tg.get("position"))
        if pos and tg.get("target"):
            node_positions[tg["target"]] = pos
    for t in disp.get("transforms", []) or []:
        pos = _safe_position(t.get("position"))
        if pos and t.get("transform"):
            node_positions[t["transform"]] = pos

    return {
        "instantiatedTransforms": instantiated_transforms,
        "clusters": clusters,
        "localGroups": snap.get("groups", []) or [],
        "groupedExpressions": snap.get("groupedExpressions", []) or [],
        "pipelineParameters": [],
        "transformIdToClusterId": transform_id_to_cluster_id,
        "targets": targets_out,
        "primaryTables": primary_tables,
        "datasetTargetIdToResourceName": dataset_target_id_to_resource_name,
        "datasetNodes": dataset_nodes,
        "nodePositions": node_positions,
        "nodeIdToLegendColorId": {},
        "legendColors": [],
        "type": "builder-copy-v2",
    }


# ============================================================================
# STEP 3 — CONVERT JSON → PYSPARK (Anthropic LLM call)
# Send the builder-copy-v2 payload to Claude and ask it to emit a runnable
# transforms-python module. The system prompt is static across calls and is
# cached via `cache_control: {type: "ephemeral"}` so subsequent runs hit the
# cache and pay ~0.1x for the prefix instead of 1x.
# ============================================================================

PYSPARK_CONVERSION_SYSTEM_PROMPT = """You convert Foundry Pipeline Builder JSON (the "builder-copy-v2" clipboard format) into a runnable PySpark transforms-python module.

## Input shape
A JSON object with these top-level keys:
- `instantiatedTransforms`: [{id, transformId, transformVersion, arguments}, ...]
- `clusters`: [{id, name}, ...]
- `transformIdToClusterId`: {transform_id: cluster_id}
- `targets`: [{id, dataset: {backingDatasetRid | relativePath, schema}, type: "builtDataset" | "unbuiltDataset"}, ...]
- `primaryTables`: {target_id: {id: transform_id, outputId: "dataset", type: "transform"}}
- `datasetTargetIdToResourceName`: {target_id: human_display_name}
- `datasetNodes`: [{rid, displayName, defaultReadMode, type: "tabular"}, ...]
- `nodePositions`, `nodeIdToLegendColorId`, `legendColors`, `localGroups`, `groupedExpressions`, `pipelineParameters`: ignore for codegen
- `type`: always "builder-copy-v2"

## Transform vocabulary (transformId → PySpark)
- `drop`: `.drop(*columnsToDrop)`
- `applyExpression`: `.withColumn(alias, expr)` (alias comes from the wrapping `alias` expression if present)
- `filter`: `.filter(predicate)`
- `select`: `.select(*columns)`
- `join`: `left.join(right, on=condition, how=joinType)`
- `union`: `df1.unionByName(df2, allowMissingColumns=True)`
- `groupBy` + `aggregate`: `.groupBy(*keys).agg(*aggExprs)`
- `rename`: `.withColumnRenamed(old, new)` chained
- `cast`: `.withColumn(col, F.col(col).cast(type))`
- Unknown transformId: emit a `# TODO(<transformId>): unsupported` comment and pass the DataFrame through.

## Expression vocabulary
- `column`: `F.col("<name>")`
- `literal`: `F.lit(<value>)` (cast to LongType for `long` type)
- `alias`: `<inner>.alias("<alias>")`
- `abs`: `F.abs(<expr>)`
- `naturalRandom(minValue, maxValue)`: `(F.floor(F.rand() * F.lit(<max>-<min>+1)) + F.lit(<min>)).cast(T.LongType())` — inclusive on both ends.
- Arithmetic/logical ops: use standard PySpark column operators.

## Code generation rules
1. **One `@transform_df` function per target** — not per instantiatedTransform. Chain DataFrame operations inside the function body so the transform graph collapses to its final form.
2. **Built targets** (`type: "builtDataset"`) → `Output("/path/to/<displayName from datasetTargetIdToResourceName, falling back to backingDatasetRid>")`.
3. **Unbuilt targets** (`type: "unbuiltDataset"`) → `Output("/path/to/<relativePath>")`.
4. **Inputs**: each dataset in `datasetNodes` becomes one `Input("<rid>")` keyword arg on the relevant function (parameter name = lowercased, snake-cased displayName).
5. **Orphaned transforms** (not connected to any target via `primaryTables` and the transitive `arguments.dataset.transformOutput` chain) → drop them entirely. Don't emit dead code.
6. **Cluster comments**: above each `@transform_df` function, add a single-line comment naming the target and listing the clusters the transforms came from.
7. **Imports**: `from transforms.api import transform_df, Input, Output`, `from pyspark.sql import functions as F`, `from pyspark.sql import types as T`. Nothing else unless required.
8. **Output ONLY the Python module text.** No markdown fences, no commentary, no preface. The file should be ready to save as a `.py` and run.
"""


def step3_convert_builder_copy_v2_to_pyspark(
    builder_copy: dict,
    *,
    model: str = "claude-opus-4-7",
    max_tokens: int = 16000,
) -> str:
    """Use Claude to convert a builder-copy-v2 JSON into a PySpark module.

    Requires `ANTHROPIC_API_KEY` in the environment. Returns the generated
    Python source as a string (no markdown fences).
    """
    try:
        import anthropic
    except ImportError as e:  # noqa: BLE001
        raise SystemExit(
            "Step 3 requires the anthropic SDK. Install with: pip install anthropic"
        ) from e

    client = anthropic.Anthropic()

    user_payload = json.dumps(builder_copy, indent=2, sort_keys=True)

    with client.messages.stream(
        model=model,
        max_tokens=max_tokens,
        system=[
            {
                "type": "text",
                "text": PYSPARK_CONVERSION_SYSTEM_PROMPT,
                "cache_control": {"type": "ephemeral"},
            }
        ],
        messages=[
            {
                "role": "user",
                "content": (
                    "Convert the following builder-copy-v2 JSON into a PySpark "
                    "transforms-python module. Output only the Python source — "
                    "no fences, no commentary.\n\n"
                    f"{user_payload}"
                ),
            }
        ],
    ) as stream:
        message = stream.get_final_message()

    pyspark_source = "".join(
        b.text for b in message.content if getattr(b, "type", None) == "text"
    )

    usage = getattr(message, "usage", None)
    if usage is not None:
        print(
            f"  llm: input={usage.input_tokens} "
            f"cache_read={getattr(usage, 'cache_read_input_tokens', 0)} "
            f"cache_write={getattr(usage, 'cache_creation_input_tokens', 0)} "
            f"output={usage.output_tokens}",
            file=sys.stderr,
        )

    return pyspark_source


# ============================================================================
# CLI
# ============================================================================

def main() -> int:
    p = argparse.ArgumentParser(description="Fetch a Foundry Pipeline Builder pipeline and (optionally) convert it to PySpark.")
    p.add_argument("--stack", required=True, help="e.g. https://<your-stack>.palantirfoundry.com")
    p.add_argument("--pipeline-rid", required=True)
    p.add_argument("--token", required=True, help="Bearer token")
    p.add_argument("--out", default="pipeline_builder_copy.json", help="Step 2 output (builder-copy-v2 JSON)")
    p.add_argument("--raw-out", default=None, help="Optional: also save the raw /all-information response")
    p.add_argument("--pyspark-out", default=None, help="If set, run Step 3 and write PySpark module here")
    p.add_argument("--model", default="claude-opus-4-7", help="Anthropic model for Step 3")
    p.add_argument("--skip-compass", action="store_true", help="Skip Compass display-name lookups")
    args = p.parse_args()

    stack = args.stack.rstrip("/")
    headers = {
        "Authorization": f"Bearer {args.token}",
        "Accept": "application/json",
        "User-Agent": "foundry-helper/fetch_pipeline.py",
    }
    client = httpx.Client(http2=False, headers=headers, follow_redirects=True)

    # Step 1
    print(f"[1] Fetching pipeline {args.pipeline_rid}")
    all_info = step1_fetch_pipeline_from_foundry(client, stack, args.pipeline_rid)
    if args.raw_out:
        Path(args.raw_out).write_text(json.dumps(all_info, indent=2))
        print(f"    raw response saved to {args.raw_out}")

    # Compass display-name lookups (best-effort)
    rids_to_lookup: List[str] = []
    for ds in (all_info.get("display") or {}).get("datasets", []) or []:
        if ds.get("rid"):
            rids_to_lookup.append(ds["rid"])
    for tgt in (all_info.get("snapshot") or {}).get("targets", []) or []:
        rid = ((tgt.get("target") or {}).get("dataset") or {}).get("datasetRid")
        if rid:
            rids_to_lookup.append(rid)

    name_lookup: Dict[str, str] = {}
    if not args.skip_compass:
        for rid in set(rids_to_lookup):
            name = lookup_resource_name(client, stack, rid)
            if name:
                name_lookup[rid] = name

    # Step 2
    print("[2] Converting to builder-copy-v2 shape")
    builder_copy = step2_convert_to_builder_copy_v2(all_info, name_lookup)
    Path(args.out).write_text(json.dumps(builder_copy, indent=2))
    print(
        f"    wrote {args.out}: "
        f"{len(builder_copy['instantiatedTransforms'])} transforms, "
        f"{len(builder_copy['clusters'])} clusters, "
        f"{len(builder_copy['targets'])} targets, "
        f"{len(builder_copy['datasetNodes'])} input datasets"
    )

    # Step 3 (optional)
    if args.pyspark_out:
        if not os.environ.get("ANTHROPIC_API_KEY"):
            print("    ERROR: --pyspark-out requires ANTHROPIC_API_KEY in env", file=sys.stderr)
            return 2
        print(f"[3] Converting to PySpark via {args.model}")
        pyspark_source = step3_convert_builder_copy_v2_to_pyspark(
            builder_copy, model=args.model
        )
        Path(args.pyspark_out).write_text(pyspark_source)
        print(f"    wrote {args.pyspark_out} ({len(pyspark_source)} chars)")

    return 0


if __name__ == "__main__":
    sys.exit(main())
