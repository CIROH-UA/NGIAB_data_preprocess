"""Hydrofabric edits, expressed as an ordered list of patches, applied on top
of the CONUS hydrofabric without modifying it.

The patches come from the map app's hydrofabric editor
(map_app/static/js/hydrofabric_editor/patches.js documents their shape), but
are plain JSON, so any client can produce them. Identifiers are the
hydrofabric's own: flowpaths as "wb-123", gages as their USGS site number
("10154200").

Saved patches are kept in a log (FilePaths.hydrofabric_patches) and take
effect when subsetting from the CONUS hydrofabric:
  - connectivity patches (set_downstream) are applied to the network graph,
    which decides which features a subset contains (see graph_utils);
  - gage patches (move_gage) decide which catchment a gage resolves to, and
    are written into each subset geopackage.
"""

import json
import logging
import os
import sqlite3
import tempfile
from datetime import datetime
from pathlib import Path

import igraph as ig
from data_processing.file_paths import FilePaths

logger = logging.getLogger(__name__)

PATCH_FORMAT_VERSION = 1


class PatchError(ValueError):
    """A patch is malformed or can't be applied."""


def _is_flowpath_id(value) -> bool:
    return isinstance(value, str) and value.startswith("wb-") and value[3:].isdigit()


def _check_move_gage(patch: dict) -> None:
    gage = patch.get("gage")
    if not isinstance(gage, str) or not gage.isdigit():
        raise PatchError(f"gage must be a USGS site number like '10154200', not {gage!r}")
    if not _is_flowpath_id(patch.get("to")):
        raise PatchError(f"'to' must be a flowpath id like wb-123, not {patch.get('to')!r}")


def _check_set_downstream(patch: dict) -> None:
    if not _is_flowpath_id(patch.get("id")):
        raise PatchError(f"'id' must be a flowpath id like wb-123, not {patch.get('id')!r}")
    to = patch.get("to")
    if to is not None and not _is_flowpath_id(to):
        raise PatchError(f"'to' must be a flowpath id like wb-123 or null, not {to!r}")
    if to == patch["id"]:
        raise PatchError(f"{to} can't drain into itself")


# op -> shape check for one patch of that op
CHECKS = {
    "move_gage": _check_move_gage,
    "set_downstream": _check_set_downstream,
}


def validate_patches(patches) -> None:
    """Check the list's shape and each patch's fields."""
    if not isinstance(patches, list):
        raise PatchError("patches must be a list")
    for i, patch in enumerate(patches, 1):
        if not isinstance(patch, dict):
            raise PatchError(f"patch {i} is not an object")
        check = CHECKS.get(patch.get("op"))
        if check is None:
            raise PatchError(f"patch {i} has unknown op {patch.get('op')!r}")
        try:
            check(patch)
        except PatchError as exc:
            raise PatchError(f"patch {i} ({patch['op']}): {exc}") from exc


# ---- The saved log ------------------------------------------------------------


def load_patch_log(path: Path | None = None) -> list[dict]:
    """The saved patches (empty if none)."""
    path = path or FilePaths.hydrofabric_patches
    if not path.is_file():
        return []
    with open(path, encoding="utf-8") as f:
        return json.load(f).get("patches", [])


def write_patch_log(patches: list[dict], path: Path | None = None) -> None:
    """Replace the saved patches, atomically."""
    path = path or FilePaths.hydrofabric_patches
    record = {"version": PATCH_FORMAT_VERSION, "patches": list(patches)}
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=path.name, suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(record, f, indent=2)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def patches_for(hydrofabric: Path) -> list[dict]:
    """The saved patches that apply when subsetting from `hydrofabric`: the
    log for the CONUS hydrofabric, none for any other geopackage."""
    if Path(hydrofabric).resolve() != FilePaths.conus_hydrofabric.resolve():
        return []
    return load_patch_log()


# ---- Net effects --------------------------------------------------------------


def connectivity_edits(patches: list[dict]) -> tuple[tuple[str, str | None], ...]:
    """The set_downstream patches as ((flowpath, downstream flowpath), ...),
    in order. Hashable, so it can key a cache of patched graphs."""
    return tuple((p["id"], p.get("to")) for p in patches if p.get("op") == "set_downstream")


def gage_flowpaths(patches: list[dict]) -> dict[str, str]:
    """Gage -> the flowpath the patches finally put it on."""
    return {p["gage"]: p["to"] for p in patches if p.get("op") == "move_gage"}


# ---- Applying -----------------------------------------------------------------


def _vertex(graph: ig.Graph, name: str):
    try:
        return graph.vs.find(name)
    except (ValueError, KeyError):
        return None


def apply_connectivity(graph: ig.Graph, edits) -> ig.Graph:
    """A copy of the network graph with each (flowpath, downstream) edit
    applied in order: the flowpath's edge to its outlet nexus is replaced by
    one to the downstream flowpath's inflow nexus (nex-N drains into wb-N),
    which is created for a headwater that has none. A downstream of None makes
    the flowpath terminal. Raises PatchError for unknown flowpaths, or an
    edit that would make the network loop."""
    graph = graph.copy()
    for flowpath, downstream in edits:
        source = _vertex(graph, flowpath)
        if source is None:
            raise PatchError(f"{flowpath} is not in the network")
        graph.delete_edges(graph.incident(source.index, mode="out"))
        if downstream is None:
            continue

        target = _vertex(graph, downstream)
        if target is None:
            raise PatchError(f"{downstream} is not in the network")
        nexus_name = "nex-" + downstream.removeprefix("wb-")
        nexus = _vertex(graph, nexus_name)
        if nexus is None:
            graph.add_vertex(name=nexus_name, cat=None)
            nexus = graph.vs[graph.vcount() - 1]
            graph.add_edge(nexus.index, target.index)

        if source.index in graph.subcomponent(nexus.index, mode="out"):
            raise PatchError(
                f"connecting {flowpath} to {downstream} would make a loop: "
                f"{downstream} drains into {flowpath}"
            )
        graph.add_edge(source.index, nexus.index)
    return graph


def apply_patches_to_subset(gpkg: Path, patches: list[dict]) -> None:
    """Write the patches' changes into a subset geopackage, in order.

    move_gage: "flowpath-attributes".gage is cleared wherever it is the gage
    and set on the `to` flowpath, if those flowpaths are in the subset.

    set_downstream: already reflected in which features the subset has (the
    graph decides that); its tables still carry the original toids.
    """
    moves = [p for p in patches if p.get("op") == "move_gage"]
    if any(p.get("op") == "set_downstream" for p in patches):
        logger.warning(
            "Connectivity edits chose this subset's features, but its tables still "
            "have the original toid values"
        )
    if not moves:
        return
    con = sqlite3.connect(gpkg)
    try:
        with con:
            for patch in moves:
                con.execute(
                    'UPDATE "flowpath-attributes" SET gage = NULL WHERE gage = ?',
                    (patch["gage"],),
                )
                con.execute(
                    'UPDATE "flowpath-attributes" SET gage = ? WHERE id = ?',
                    (patch["gage"], patch["to"]),
                )
    finally:
        con.close()
    logger.info("Applied %d gage edit(s) to %s", len(moves), gpkg)


def check_gage_moves(hydrofabric: Path, patches: list[dict]) -> None:
    """Check each move_gage patch against the hydrofabric with the patches
    before it applied: the target flowpath exists and has no other gage."""
    on = {}  # gage -> flowpath, as moved by the patches so far
    con = sqlite3.connect(f"file:{hydrofabric}?mode=ro", uri=True)
    try:
        for i, patch in enumerate(patches, 1):
            if patch.get("op") != "move_gage":
                continue
            gage, to = patch["gage"], patch["to"]
            row = con.execute(
                'SELECT gage FROM "flowpath-attributes" WHERE id = ?', (to,)
            ).fetchone()
            if row is None:
                raise PatchError(f"patch {i} (move_gage): {to} is not in the hydrofabric")
            occupants = [g for g, fp in on.items() if fp == to]
            if row[0] and row[0] not in on:
                occupants.append(row[0])
            others = [g for g in occupants if g != gage]
            if others:
                raise PatchError(f"patch {i} (move_gage): {to} already has gage {others[0]}")
            on[gage] = to
    finally:
        con.close()


# ---- Hydrofabric updates ------------------------------------------------------


def _edit_snapshot(gpkg: Path, patches: list[dict]) -> dict[str, object]:
    """What the hydrofabric says about everything the patches refer to: each
    flowpath's (toid, gage), or None if it's missing, and the flowpaths each
    gage is on."""
    flowpaths, gages = set(), set()
    for patch in patches:
        if patch.get("op") == "move_gage":
            gages.add(patch["gage"])
            flowpaths.update({patch.get("from"), patch["to"]})
        elif patch.get("op") == "set_downstream":
            flowpaths.update({patch["id"], patch.get("from"), patch.get("to")})
    flowpaths.discard(None)

    snapshot: dict[str, object] = {}
    con = sqlite3.connect(f"file:{gpkg}?mode=ro", uri=True)
    try:
        for flowpath in sorted(flowpaths):
            row = con.execute("SELECT toid FROM flowpaths WHERE id = ?", (flowpath,)).fetchone()
            gage = con.execute(
                'SELECT gage FROM "flowpath-attributes" WHERE id = ?', (flowpath,)
            ).fetchone()
            snapshot[flowpath] = row and (row[0], gage[0] if gage else None)
        for gage in sorted(gages):
            rows = con.execute(
                'SELECT id FROM "flowpath-attributes" WHERE gage = ? ORDER BY id', (gage,)
            ).fetchall()
            snapshot[f"gage {gage}"] = [r[0] for r in rows]
    finally:
        con.close()
    return snapshot


def changed_edit_ids(old_gpkg: Path, new_gpkg: Path, patches: list[dict]) -> list[str]:
    """How a new version of the hydrofabric differs from the old one on the
    flowpaths and gages the patches refer to, one line per difference. Empty
    if the patches mean the same thing on both (or there are none). If the old
    one can't be read (e.g. it's corrupt), says so, as nothing can be checked."""
    if not patches:
        return []
    try:
        old = _edit_snapshot(old_gpkg, patches)
    except sqlite3.Error as exc:
        return [f"the current hydrofabric can't be read to compare against ({exc})"]
    new = _edit_snapshot(new_gpkg, patches)

    def describe(key, value):
        if value is None:
            return "missing"
        if key.startswith("gage "):
            return "on " + (", ".join(value) or "no flowpath")
        toid, gage = value
        return f"toid {toid}" + (f", gage {gage}" if gage else "")

    return [
        f"{key}: {describe(key, old[key])} -> {describe(key, new[key])}"
        for key in old
        if old[key] != new[key]
    ]


def archive_patch_log(when: datetime | None = None) -> Path | None:
    """Move the saved patches aside to a dated file (so they no longer apply
    but can be recovered), returning its path, or None if there were none."""
    log = FilePaths.hydrofabric_patches
    if not load_patch_log(log):
        return None
    stamp = (when or datetime.now()).strftime("%Y-%m-%dT%H%M%S")
    archive = log.with_name(f"{log.stem}.{stamp}{log.suffix}")
    log.replace(archive)
    return archive
