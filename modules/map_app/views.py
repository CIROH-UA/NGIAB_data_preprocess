import json
import logging
import os
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import numpy as np
import pyarrow as pa
import pyarrow.ipc as ipc
import pyproj
import xarray as xr
from data_processing.create_configs import create_modular_configs
from data_processing.create_realization import (
    MODEL_REGISTRY,
    create_modular_realization,
    missing_requirements,
    validate_models,
)
from data_processing.dataset_utils import save_and_clip_dataset
from data_processing.datasets import load_aorc_zarr, load_v3_retrospective_zarr
from data_processing.file_paths import FilePaths
from data_processing.forcings import create_forcings
from data_processing.gpkg_utils import gage_id_from_input, get_cat_from_gage_id
from data_processing.graph_utils import get_graph, get_network_graph, get_upstream_ids
from data_processing.hydrofabric_patches import (
    PatchError,
    check_gage_moves,
    check_new_nexuses,
    check_reversals,
    drains_into,
    load_patch_log,
    next_nexus_ids,
    validate_patches,
    write_patch_log,
)
from data_processing.subset import subset
from flask import Blueprint, Response, jsonify, render_template, request
from flask_sock import Sock

main = Blueprint("main", __name__)
sock = Sock()
intra_module_db = {}

logger = logging.getLogger(__name__)

LOG_FILE = Path.home() / ".ngiab" / "app.log"


# Model chains offered in the Model panel, in the order the models run (the
# same chains the CLI's --models takes). The first is the default, matching the
# CLI's default when --models isn't given.
MODEL_PRESETS = [
    ("NOAH-OWP + CFE (Default)", ["sloth", "nom", "cfe"]),
    ("NOAH-OWP + CASAM", ["sloth", "nom", "casam"]),
    ("SNOW17 + NOAH-OWP + CFE", ["sloth", "snow17", "nom", "cfe"]),
    ("SNOW17 + NOAH-OWP + SAC-SMA", ["snow17", "nom", "sac-sma"]),
    ("LSTM Python", ["lstm"]),
    ("LSTM Rust", ["lstm_rust"]),
    ("dHBV2 MTS", ["dhbv2"]),
    ("dHBV2 Daily", ["dhbv2_daily"]),
    ("SUMMA", ["summa"]),
]
DEFAULT_MODELS = MODEL_PRESETS[0][1]

# Descriptions shown next to each --models name in the model picker.
MODEL_DESCRIPTIONS = {
    "sloth": "SLoTH: supplies placeholder inputs other models need",
    "nom": "NOAH-OWP-Modular land surface model",
    "cfe": "Conceptual Functional Equivalent runoff",
    "casam": "CASAM runoff",
    "snow17": "Snow17 snow accumulation and melt",
    "sac-sma": "Sacramento Soil Moisture Accounting runoff",
    "lstm": "LSTM streamflow (Python)",
    "lstm_rust": "LSTM streamflow (Rust)",
    "dhbv2": "dHBV2 differentiable HBV",
    "dhbv2_daily": "dHBV2 differentiable HBV, daily",
    "summa": "SUMMA land model",
}


@main.route("/")
def index():
    return render_template(
        "index.html",
        model_presets=MODEL_PRESETS,
        model_names=list(MODEL_REGISTRY),
        model_info={
            name: {"description": MODEL_DESCRIPTIONS.get(name, ""), "routable": spec.routable}
            for name, spec in MODEL_REGISTRY.items()
        },
    )


def requested_models(data: dict) -> tuple[list[str], bool, list[str]]:
    """The model chain and routing flag from a request body, and any
    validate_models warnings. Raises ValueError for unknown models."""
    models = data.get("models") or DEFAULT_MODELS
    if isinstance(models, str):
        models = models.split()
    routing = bool(data.get("routing", True))
    return models, routing, validate_models(models, routing)


def only_fixable_warnings(models: list[str], routing: bool) -> bool:
    """True if every warning for the chain can be fixed by adding models, i.e. it
    doesn't couple a standalone model with physics models."""
    fixable = {req["message"] for req in missing_requirements(models)}
    return all(warning in fixable for warning in validate_models(models, routing))


# Check a model chain without building anything, so the Model panel can show
# dependency warnings as the user picks models, and offer to add the models
# that are missing ("requirements": see missing_requirements).
@main.route("/validate_models", methods=["POST"])
def validate_models_endpoint():
    try:
        models, routing, warnings = requested_models(json.loads(request.data.decode("utf-8")))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    requirements = missing_requirements(models)
    if routing and not MODEL_REGISTRY[models[-1]].routable:
        requirements.append(
            {
                "model": None,
                "any_of": [
                    name
                    for name, spec in MODEL_REGISTRY.items()
                    if spec.routable and only_fixable_warnings(models + [name], routing)
                ],
                "message": "Routing is on but no rainfall-runoff model is used",
                "insert": "end",
            }
        )
    return jsonify({"models": models, "warnings": warnings, "requirements": requirements}), 200


def domain_folder(data: dict) -> str:
    """The run folder name for a request's input_feature, following the CLI's -i
    prefix detection: gage-<id> for a gage (gage-01646500 or USGS-01646500),
    otherwise the catchment id itself."""
    feature = str(data.get("input_feature", "")).strip()
    return gage_id_from_input(feature) or feature


def resolve_domain(data: dict) -> tuple[str, str]:
    """The catchment to subset from and the run folder name for a request's
    input_feature, following the CLI: a gage subsets from the catchment it sits
    in, into a folder named gage-<id>."""
    folder = domain_folder(data)
    if folder.startswith("gage-"):
        return get_cat_from_gage_id(folder), folder
    if not folder.startswith("cat-"):
        raise ValueError(
            f"'{folder}' isn't a catchment ID like cat-2739307 or a gage like gage-01646500"
        )
    return folder, folder


@main.route("/subset_check", methods=["POST"])
def subset_check():
    # body: {input_feature}; 409 with the path if a subset exists
    data = json.loads(request.data.decode("utf-8"))
    run_paths = FilePaths(domain_folder(data))
    if run_paths.geopackage_path.exists():
        return str(run_paths.geopackage_path), 409
    else:
        return "no conflict", 200


@main.route("/subset", methods=["POST"])
def subset_selection():
    # body: {input_feature, subset_type}
    data = json.loads(request.data.decode("utf-8"))
    try:
        cat_id, folder = resolve_domain(data)
    except (ValueError, IndexError) as exc:
        return str(exc), 400
    logger.info("Subsetting %s into %s (%s)", cat_id, folder, data.get("subset_type"))

    run_paths = FilePaths(folder)
    # Like the CLI, gages subset from their catchment without the downstream
    # nexus, so the gage sits at the outlet.
    include_outlet = data.get("subset_type") == "nexus" and not folder.startswith("gage-")
    subset(
        [cat_id],
        output_gpkg_path=run_paths.geopackage_path,
        include_outlet=include_outlet,
        override_gpkg=True,
    )
    return str(run_paths.geopackage_path), 200


@main.route("/make_forcings_progress_file", methods=["POST"])
def make_forcings_progress_file():
    data = json.loads(request.data.decode("utf-8"))
    subset_gpkg = Path(data.split("subset to ")[-1])
    # <output_dir>/config/<name>_subset.gpkg -> the run's own output folder, which may sit
    # outside the configured output root.
    paths = FilePaths(output_dir=subset_gpkg.parent.parent)
    paths.forcing_progress_file.parent.mkdir(parents=True, exist_ok=True)
    with open(paths.forcing_progress_file, "w") as f:
        json.dump({"total_steps": 0, "steps_completed": 0}, f)
    return str(paths.forcing_progress_file), 200


# Returns the forcings completion percentage, or None while the total is unknown
# (still downloading). Raises ForcingsFailed if the run recorded an error.
class ForcingsFailed(Exception):
    pass


def read_forcings_percent(progress_file: Path):
    with open(progress_file, "r") as f:
        forcings_progress = json.load(f)
    if forcings_progress.get("error"):
        raise ForcingsFailed(forcings_progress["error"])
    try:
        return int((forcings_progress["steps_completed"] / forcings_progress["total_steps"]) * 100)
    except ZeroDivisionError:
        return None


# Push forcings progress to the client instead of being polled. The client
# sends the progress file path, then receives a percentage (or "NaN" while
# downloading) a few times a second until the run completes, or "ERROR: <msg>"
# if it fails.
@sock.route("/ws/forcings_progress")
def forcings_progress_ws(ws):
    progress_file = Path(json.loads(ws.receive()))
    last_sent = None
    idle_ticks = 0
    while True:
        try:
            percent = read_forcings_percent(progress_file)
        except ForcingsFailed as exc:
            ws.send(f"ERROR: {exc}")
            return
        except (FileNotFoundError, json.JSONDecodeError):
            percent = None
        message = "NaN" if percent is None else str(percent)
        # Resend unchanged progress occasionally so a vanished client is
        # detected (send raises) and this thread exits.
        if message != last_sent or idle_ticks >= 20:
            ws.send(message)
            last_sent = message
            idle_ticks = 0
        if percent is not None and percent >= 100:
            return
        idle_ticks += 1
        time.sleep(0.25)


def download_forcings(data_source, start_time, end_time, paths):
    if data_source == "aorc":
        raw_data = load_aorc_zarr(start_time.year, end_time.year)
    elif data_source == "nwm":
        raw_data = load_v3_retrospective_zarr()
    else:
        raise ValueError(f"Unknown data source: {data_source}")
    gdf = gpd.read_file(paths.geopackage_path, layer="divides")
    cached_data = save_and_clip_dataset(raw_data, gdf, start_time, end_time, paths.cached_zarr_file)
    return cached_data


# Record a failure in the progress file so the progress websocket reports it
# and stops polling.
def record_forcings_error(paths, error):
    paths.forcing_progress_file.parent.mkdir(parents=True, exist_ok=True)
    with open(paths.forcing_progress_file, "w") as f:
        json.dump({"total_steps": 0, "steps_completed": 0, "error": str(error)}, f)


def compute_forcings(cached_data, paths):
    try:
        # Pass the full path so forcings land in the selected folder, not <root>/<name>.
        create_forcings(cached_data, str(paths.output_dir))  # type: ignore
    except Exception as exc:  # pylint: disable=broad-except
        logger.exception("Forcing generation failed")
        record_forcings_error(paths, exc)


@main.route("/forcings", methods=["POST"])
def get_forcings():
    # body: JSON.stringify({'forcing_dir': forcing_dir, 'start_time': start_time, 'end_time': end_time}),
    data = json.loads(request.data.decode("utf-8"))
    subset_gpkg = Path(data["forcing_dir"])
    paths = FilePaths(output_dir=subset_gpkg.parent.parent)

    data_source = data.get("source")
    start_time = datetime.strptime(data["start_time"], "%Y-%m-%dT%H:%M")
    end_time = datetime.strptime(data["end_time"], "%Y-%m-%dT%H:%M")

    try:
        cached_data = download_forcings(data_source, start_time, end_time, paths)
    except Exception as exc:  # pylint: disable=broad-except
        logger.exception("Forcing download failed")
        record_forcings_error(paths, exc)
        return str(exc), 500
    # threading implemented so that main process can periodically poll progress file
    thread = threading.Thread(target=compute_forcings, args=(cached_data, paths))
    thread.start()
    return "started", 200


@main.route("/realization", methods=["POST"])
def get_realization():
    # body: {forcing_dir, start_time, end_time, models: [...], routing: bool}
    data = json.loads(request.data.decode("utf-8"))
    subset_gpkg = Path(data["forcing_dir"])
    # Full path, so configs land in the selected folder even outside the output root.
    output_dir = subset_gpkg.parent.parent.resolve()
    output_folder = str(output_dir)
    start_time = datetime.strptime(data["start_time"], "%Y-%m-%dT%H:%M")
    end_time = datetime.strptime(data["end_time"], "%Y-%m-%dT%H:%M")
    try:
        models, routing, warnings = requested_models(data)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    for warning in warnings:
        logger.warning("Model configuration warning: %s", warning)

    # Gage runs pick up calibrated parameters where they're available, as with
    # the CLI's --gage.
    gage_id = output_dir.name if output_dir.name.startswith("gage-") else None
    create_modular_realization(
        output_folder, start_time, end_time, models, routing=routing, gage_id=gage_id
    )
    create_modular_configs(
        output_folder,
        start_time=start_time,
        end_time=end_time,
        models=models,
    )
    return jsonify({"models": models, "routing": routing, "warnings": warnings}), 200


@main.route("/gage_location", methods=["POST"])
def gage_location():
    data = json.loads(request.data.decode("utf-8"))
    digits = "".join(ch for ch in str(data.get("gage_id", "")) if ch.isdigit())
    if not digits:
        return jsonify({"error": "Missing gage ID"}), 400
    gage_id = digits.zfill(8)

    hydrofabric_path = Path.home() / ".ngiab" / "hydrofabric" / "v2.2" / "conus_nextgen.gpkg"

    if not hydrofabric_path.exists():
        return jsonify({"error": f"Hydrofabric not found at {hydrofabric_path}"}), 404

    if "hydrolocations_gdf" not in intra_module_db:
        gdf = gpd.read_file(hydrofabric_path, layer="hydrolocations")
        if gdf.crs and gdf.crs.to_epsg() != 4326:
            gdf = gdf.to_crs(4326)
        intra_module_db["hydrolocations_gdf"] = gdf

    gdf = intra_module_db["hydrolocations_gdf"]

    match = None
    for col in ["hl_link", "hl_uri", "id"]:
        if col in gdf.columns:
            extracted = gdf[col].astype(str).str.extract(r"(\d{8})", expand=False)
            rows = gdf[extracted == gage_id]
            if not rows.empty:
                match = rows.iloc[0]
                break

    if match is None:
        return jsonify({"error": f"Gage {gage_id} not found"}), 404

    geom = match.geometry
    point = geom if geom.geom_type == "Point" else geom.centroid

    return jsonify(
        {
            "gage_id": gage_id,
            "lon": point.x,
            "lat": point.y,
        }
    ), 200


# Bounding box (lon/lat) of a catchment, for the domain search box. Uses the
# divides rtree index, so it's a single indexed lookup in the hydrofabric.
@main.route("/catchment_location", methods=["POST"])
def catchment_location():
    data = json.loads(request.data.decode("utf-8"))
    digits = "".join(ch for ch in str(data.get("cat_id", "")) if ch.isdigit())
    if not digits:
        return jsonify({"error": "Missing catchment ID"}), 400
    cat_id = f"cat-{int(digits)}"

    hydrofabric_path = FilePaths.conus_hydrofabric
    if not hydrofabric_path.exists():
        return jsonify({"error": f"Hydrofabric not found at {hydrofabric_path}"}), 404

    with sqlite3.connect(hydrofabric_path) as con:
        row = con.execute(
            """SELECT r.minx, r.miny, r.maxx, r.maxy
               FROM divides d JOIN rtree_divides_geom r ON d.fid = r.id
               WHERE d.divide_id = ?""",
            (cat_id,),
        ).fetchone()
    if row is None:
        return jsonify({"error": f"{cat_id} not found"}), 404

    to_wgs84 = pyproj.Transformer.from_crs("EPSG:5070", "EPSG:4326", always_xy=True)
    bounds = to_wgs84.transform_bounds(*row)
    return jsonify({"cat_id": cat_id, "bounds": bounds}), 200


# Edits from the map app's hydrofabric editor, as an ordered list of patches.
# They're saved to a log, never to the CONUS hydrofabric itself, and applied
# to everything subset from it (see data_processing/hydrofabric_patches.py).
# GET: the saved patches, so the map can draw them over the unedited tiles.
# POST {version, patches}: check more against the hydrofabric and save them.
# DELETE: forget all saved patches.
hydrofabric_patch_lock = threading.Lock()


@main.route("/hydrofabric_patches", methods=["GET"])
def get_hydrofabric_patches():
    try:
        patches = load_patch_log()
    except (OSError, ValueError) as exc:
        return jsonify({"error": f"Couldn't read {FilePaths.hydrofabric_patches}: {exc}"}), 500
    return jsonify({"patches": patches}), 200


@main.route("/hydrofabric_patches", methods=["POST"])
def save_hydrofabric_patches():
    data = json.loads(request.data.decode("utf-8"))
    new_patches = data.get("patches")
    hydrofabric_path = FilePaths.conus_hydrofabric
    if not hydrofabric_path.exists():
        return jsonify({"error": f"Hydrofabric not found at {hydrofabric_path}"}), 404

    with hydrofabric_patch_lock:
        try:
            validate_patches(new_patches)
            patches = load_patch_log() + new_patches
            check_gage_moves(hydrofabric_path, patches)
            check_new_nexuses(hydrofabric_path, patches)
            check_reversals(hydrofabric_path, patches)
            # Builds (and caches) the patched network graph that subsets will
            # use, which checks the connectivity edits make a valid network.
            get_network_graph(hydrofabric_path, FilePaths.hydrofabric_graph, patches)
        except PatchError as exc:
            logger.warning("Hydrofabric patches not saved: %s", exc)
            return jsonify({"error": str(exc)}), 400
        write_patch_log(patches)
    logger.info("Saved %d hydrofabric edit(s); %d in total", len(new_patches), len(patches))
    return jsonify({"saved": len(new_patches), "total": len(patches)}), 200


# POST {patches, from, into}: whether flowpath `from` drains into flowpath
# `into` with these patches (all of those in effect, saved and unsaved)
# applied, i.e. whether connecting `into` to drain into `from` would make a
# loop. The editor asks when the tiles it has loaded can't tell it.
@main.route("/hydrofabric_drains_into", methods=["POST"])
def hydrofabric_drains_into():
    data = json.loads(request.data.decode("utf-8"))
    hydrofabric_path = FilePaths.conus_hydrofabric
    if not hydrofabric_path.exists():
        return jsonify({"error": f"Hydrofabric not found at {hydrofabric_path}"}), 404
    try:
        patches = data.get("patches", [])
        validate_patches(patches)
        graph = get_graph(hydrofabric_path, FilePaths.hydrofabric_graph)
        drains = drains_into(graph, patches, str(data.get("from")), str(data.get("into")))
    except PatchError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({"drains": drains}), 200


@main.route("/hydrofabric_patches", methods=["DELETE"])
def clear_hydrofabric_patches():
    with hydrofabric_patch_lock:
        write_patch_log([])
    logger.info("Cleared saved hydrofabric edits")
    return jsonify({"patches": []}), 200


# Ids for new terminal/coastal nexuses, after the hydrofabric's and the saved
# patches': {"terminal": "tnx-N", "coastal": "cnx-N"}.
@main.route("/hydrofabric_next_nexus_ids", methods=["GET"])
def hydrofabric_next_nexus_ids():
    return jsonify(next_nexus_ids(FilePaths.conus_hydrofabric, load_patch_log())), 200


# Catchments upstream of a catchment by the network graph with the saved
# connectivity edits applied, for highlighting a selection on the map when
# those edits make the tiles' upstream index wrong. body: {cat_id,
# include_outlet}; returns {ids: [N, ...]} where each wb-N / cat-N is upstream
# (flowpath and catchment numbers match 1:1, and wb ids are the graph's names).
@main.route("/upstream_ids", methods=["POST"])
def upstream_ids():
    data = json.loads(request.data.decode("utf-8"))
    digits = "".join(ch for ch in str(data.get("cat_id", "")) if ch.isdigit())
    if not digits:
        return jsonify({"error": "Missing catchment ID"}), 400
    names = get_upstream_ids(f"cat-{int(digits)}", bool(data.get("include_outlet", True)))
    ids = [int(name[3:]) for name in names if name.startswith("wb-")]
    return jsonify({"ids": ids}), 200


# Failures ngiab_data_cli logs without exiting non-zero.
CLI_FAILURE_MESSAGES = (
    "Next Gen run failed.",
    "Docker is not running",
    "No upstream catchments found.",
)


# Run the complete workflow by translating UI selections into the existing CLI command.
@main.route("/run_cli", methods=["POST"])
def run_cli():
    data = json.loads(request.data.decode("utf-8"))

    # Build the CLI command from the complete workflow options selected in the map app UI.
    cmd = [sys.executable, "-m", "ngiab_data_cli"]

    # Gages are passed as gage-<id>, which the CLI detects from the prefix.
    input_feature = domain_folder(data)
    if input_feature:
        cmd += ["-i", input_feature]

    # Honour the Subset type radio, as the Subset step button does.
    subset_type = data.get("subset_type")
    if subset_type:
        if subset_type not in ("nexus", "catchment"):
            return jsonify({"error": f"Unknown subset_type: {subset_type}"}), 400
        cmd += ["--subset_type", subset_type]

    # Run in an explicit folder (the Output Directory panel) instead of
    # <root>/<input id>.
    requested_dir = str(data.get("output_dir") or "").strip()
    if requested_dir:
        requested_dir = str(Path(requested_dir).expanduser().resolve())
        cmd += ["-o", requested_dir]

    cmd += ["--start", data["start_time"].split("T")[0]]
    cmd += ["--end", data["end_time"].split("T")[0]]

    # Pass the selected forcing dataset through to the CLI.
    source = data.get("source")
    if source:
        cmd += ["--source", source]

    # The model chain to couple, and whether t-route runs after it.
    try:
        models, routing, _ = requested_models(data)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    cmd += ["--models", *models]
    if not routing:
        cmd.append("--no-routing")

    # Run the requested steps (the complete workflow by default).
    step_flags = {"subset": "-s", "forcings": "-f", "realization": "-r", "run": "--run"}
    steps = data.get("steps") or list(step_flags)
    if any(step not in step_flags for step in steps):
        return jsonify({"error": f"Unknown steps: {steps}"}), 400
    cmd += [step_flags[step] for step in steps]

    logger.info("Running workflow command: %s", " ".join(cmd))

    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            check=False,
        )
    except Exception as exc:
        logger.exception("Failed to start workflow")
        return jsonify(
            {
                "status": "failed",
                "error": str(exc),
                "command": " ".join(cmd),
            }
        ), 500

    # The CLI exits non-zero when a step raises, but only logs these failures,
    # so look for them too. Don't scan for words like "error" in general: a
    # successful NGIAB run prints plenty of them.
    combined_output = f"{result.stdout}\n{result.stderr}"
    if result.returncode != 0 or any(m in combined_output for m in CLI_FAILURE_MESSAGES):
        tail = "\n".join(combined_output.strip().splitlines()[-40:])
        return jsonify(
            {
                "status": "failed",
                "error": tail,
                "command": " ".join(cmd),
            }
        ), 500

    output_dir = Path(requested_dir) if requested_dir else FilePaths(input_feature).output_dir

    return jsonify(
        {
            "status": "completed",
            "command": " ".join(cmd),
            "output": result.stdout,
            "output_dir": str(output_dir),
        }
    ), 200


# List run directories in the configured output root that contain t-route
# output, newest first, for the results viewer's folder picker.
@main.route("/output_dirs", methods=["GET"])
def output_dirs():
    root = FilePaths._root_output_dir()
    runs = [d for d in root.glob("*/outputs/troute") if any(d.glob("*.nc"))]
    runs.sort(key=lambda d: d.stat().st_mtime, reverse=True)
    return jsonify([str(d.parent.parent) for d in runs]), 200


# WGS84 bounds of a run's subset so the map can zoom to it, or None.
def subset_bounds(output_dir: Path):
    gpkgs = sorted((output_dir / "config").glob("*.gpkg"))
    if not gpkgs:
        return None
    bounds = gpd.read_file(gpkgs[0], layer="divides").to_crs(4326).total_bounds
    return [float(b) for b in bounds]


# Pack a variable's (feature x time) matrix into an Arrow IPC stream. The
# per-feature series live in a single FixedSizeList<float32> column so the whole
# matrix travels as one binary buffer, with no per-value Python/JSON objects to
# blow up memory; the scalars ride along in the schema metadata.
def troute_arrow_payload(nc_file, variable, values, feature_ids, time_list, vmin, vmax, bounds):
    n_times = values.shape[1]
    flat = pa.array(values.reshape(-1))  # zero-copy view of the float32 matrix
    series = pa.FixedSizeListArray.from_arrays(flat, n_times)
    table = pa.table({"feature_id": pa.array(feature_ids), "values": series})
    table = table.replace_schema_metadata(
        {
            "file": str(nc_file),
            "variable": variable,
            "time": json.dumps(time_list),
            "min": repr(vmin),
            "max": repr(vmax),
            "bounds": json.dumps(bounds),
            "n_times": str(n_times),
        }
    )
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


# Serve one variable of the newest t-route output in a run's output directory as
# an Arrow IPC stream keyed by numeric flowpath id, so the map can color
# flowpaths client-side. Arrow keeps the matrix as typed binary end to end; the
# old JSON encoding expanded a few-GB netcdf into tens of GB of Python floats.
@main.route("/troute_output", methods=["POST"])
def troute_output():
    data = json.loads(request.data.decode("utf-8"))
    output_dir = Path(os.path.expanduser(str(data.get("output_dir", "")).strip()))
    variable = data.get("variable", "flow")

    if variable not in ("flow", "velocity", "depth"):
        return jsonify({"error": f"Unknown variable: {variable}"}), 400

    troute_dir = output_dir / "outputs" / "troute"
    nc_files = sorted(troute_dir.glob("*.nc"))
    if not nc_files:
        return jsonify({"error": f"No t-route output found in {troute_dir}"}), 404
    nc_file = nc_files[-1]

    try:
        with xr.open_dataset(nc_file) as ds:
            if variable not in ds:
                return jsonify({"error": f"{nc_file.name} has no '{variable}' variable"}), 404

            da = ds[variable]
            if set(da.dims) != {"feature_id", "time"}:
                return jsonify({"error": f"Unexpected dimensions {da.dims} for '{variable}'"}), 500

            # Read straight to a contiguous float32 matrix so the working set is
            # half of the usual float64 and reshape below stays zero-copy.
            values = np.ascontiguousarray(
                da.transpose("feature_id", "time").values, dtype=np.float32
            )

            finite_mask = np.isfinite(values)
            finite = values[finite_mask]
            vmin = float(finite.min()) if finite.size else 0.0
            vmax = float(finite.max()) if finite.size else 1.0
            del finite
            # No NaN over the wire; use the t-route fill value convention. In
            # place, to avoid a second full-size copy of the matrix.
            np.copyto(values, np.float32(-9999.0), where=~finite_mask)

            feature_ids = np.ascontiguousarray(ds["feature_id"].values, dtype=np.int64)
            times = ds["time"].values
            if np.issubdtype(times.dtype, np.datetime64):
                time_list = np.datetime_as_string(times, unit="m").tolist()
            else:
                time_list = [float(t) for t in times]
    except Exception as exc:
        logger.exception("Failed to read t-route output")
        return jsonify({"error": f"Failed to read {nc_file.name}: {exc}"}), 500

    try:
        bounds = subset_bounds(output_dir)
    except Exception:
        bounds = None

    payload = troute_arrow_payload(
        nc_file, variable, values, feature_ids, time_list, vmin, vmax, bounds
    )
    return Response(payload, mimetype="application/vnd.apache.arrow.stream")


# Stream app log lines: a tail of recent history on connect, then each new
# line as it is written, so the console updates live instead of polling.
@sock.route("/ws/logs")
def logs_ws(ws):
    def keep(line):
        return "werkzeug" not in line

    with open(LOG_FILE, "r") as f:
        history = [line.rstrip("\n") for line in f.readlines() if keep(line)]
        ws.send(json.dumps({"lines": history[-100:]}))

        partial = ""
        idle_ticks = 0
        while True:
            chunk = f.readline()
            if not chunk:
                idle_ticks += 1
                # Occasional keepalive so a vanished client is detected
                # (send raises) and this thread exits.
                if idle_ticks >= 40:
                    ws.send(json.dumps({"lines": []}))
                    idle_ticks = 0
                time.sleep(0.25)
                continue
            # readline can return a partial line if the writer is mid-write;
            # hold it until the newline arrives.
            partial += chunk
            if not partial.endswith("\n"):
                continue
            line, partial = partial.rstrip("\n"), ""
            idle_ticks = 0
            if keep(line):
                ws.send(json.dumps({"lines": [line]}))
