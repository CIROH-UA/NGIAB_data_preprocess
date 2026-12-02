"""Hydrofabric edits, expressed as an ordered list of patches, applied on top
of the CONUS hydrofabric without modifying it.

The patches come from the map app's hydrofabric editor
(map_app/static/js/hydrofabric_editor/patches.js documents their shape), but
are plain JSON, so any client can produce them. Identifiers are the
hydrofabric's own: flowpaths "wb-N", nexuses "nex-N" (which always drains
into wb-N), terminal nexuses "tnx-N", coastal nexuses "cnx-N", and gages
by USGS site number ("10154200").

  move_gage       {gage, from, to, location}
      Put the gage on flowpath `to` ("flowpath-attributes(-ml)".gage and
      gage_nex_id move with it).
  add_nexus       {id, type, location}
      A new terminal ("tnx-N") or coastal ("cnx-N") nexus at [lon, lat], for
      flowpaths to drain into. Discarded unless something does.
  set_downstream  {id, from, to}
      Make flowpath `id` drain into `to`: a flowpath (through its inflow
      nexus, created for a headwater that has none) or a terminal/coastal
      nexus. A nexus nothing drains into any more is removed.
  reverse_flowpath {id}
      Reverse the order of flowpath `id`'s vertices, so its geometry runs
      the other way (its first vertex is its upstream end). Connectivity is
      unchanged. Reversing it again undoes it.

Saved patches are kept in a log (FilePaths.hydrofabric_patches) and take
effect when subsetting from the CONUS hydrofabric: connectivity edits are
applied to the network graph, which decides which features a subset contains
(see graph_utils), and then every edit is written into the subset's tables.
Derived attributes (hydroseq, mainstem, order, drainage areas, ds_id) are not
recalculated.
"""

import json
import logging
import os
import sqlite3
import struct
import tempfile
from datetime import datetime
from functools import cache
from pathlib import Path

import igraph as ig
import pyproj
from data_processing.file_paths import FilePaths
from shapely.geometry import LineString, MultiLineString, Point
from shapely.wkb import dumps as wkb_dumps
from shapely.wkb import loads as wkb_loads

logger = logging.getLogger(__name__)

PATCH_FORMAT_VERSION = 1

# Nexus id prefix -> (nexus.type, type of a divide/network row draining into it)
NEXUS_KINDS = {
    "nex": ("nexus", "network"),
    "tnx": ("terminal", "terminal"),
    "cnx": ("coastal", "coastal"),
}
# The types of nexus add_nexus can create, by prefix.
NEW_NEXUS_TYPES = {"tnx": "terminal", "cnx": "coastal"}
# What terminal and coastal nexuses drain into.
OUTLET = "wb-0"

FLOWPATH_ATTRIBUTE_TABLES = ("flowpath-attributes", "flowpath-attributes-ml")


class PatchError(ValueError):
    """A patch is malformed or can't be applied."""


def _has_prefix(value, *prefixes) -> bool:
    if not isinstance(value, str) or "-" not in value:
        return False
    prefix, number = value.split("-", 1)
    return prefix in prefixes and number.isdigit()


def _is_flowpath_id(value) -> bool:
    return _has_prefix(value, "wb")


def _is_new_nexus_id(value) -> bool:
    return _has_prefix(value, *NEW_NEXUS_TYPES)


def downstream_nexus(to: str) -> str:
    """The nexus a flowpath drains into to drain into `to`: a flowpath's
    inflow nexus (nex-N for wb-N), or `to` itself if it's a nexus."""
    return "nex-" + to[3:] if _is_flowpath_id(to) else to


def _nexus_kind(nexus: str) -> tuple[str, str]:
    return NEXUS_KINDS[nexus.split("-", 1)[0]]


# ---- Shape ----------------------------------------------------------------------


def _check_location(patch: dict) -> None:
    location = patch.get("location")
    if not (
        isinstance(location, list)
        and len(location) == 2
        and all(isinstance(v, (int, float)) for v in location)
    ):
        raise PatchError(f"location must be [lon, lat], not {location!r}")


def _check_move_gage(patch: dict) -> None:
    gage = patch.get("gage")
    if not isinstance(gage, str) or not gage.isdigit():
        raise PatchError(f"gage must be a USGS site number like '10154200', not {gage!r}")
    if not _is_flowpath_id(patch.get("to")):
        raise PatchError(f"'to' must be a flowpath id like wb-123, not {patch.get('to')!r}")


def _check_add_nexus(patch: dict) -> None:
    id_ = patch.get("id")
    if not _is_new_nexus_id(id_):
        raise PatchError(f"'id' must be a nexus id like tnx-123 or cnx-123, not {id_!r}")
    expected = NEW_NEXUS_TYPES[id_.split("-", 1)[0]]
    if patch.get("type") != expected:
        raise PatchError(f"{id_} must have type {expected!r}, not {patch.get('type')!r}")
    _check_location(patch)


def _check_set_downstream(patch: dict) -> None:
    if not _is_flowpath_id(patch.get("id")):
        raise PatchError(f"'id' must be a flowpath id like wb-123, not {patch.get('id')!r}")
    to = patch.get("to")
    if not (_is_flowpath_id(to) or _is_new_nexus_id(to)):
        raise PatchError(
            f"'to' must be a flowpath (wb-123) or a terminal/coastal nexus (tnx-123, "
            f"cnx-123), not {to!r}"
        )
    if to == patch["id"]:
        raise PatchError(f"{to} can't drain into itself")


def _check_reverse_flowpath(patch: dict) -> None:
    if not _is_flowpath_id(patch.get("id")):
        raise PatchError(f"'id' must be a flowpath id like wb-123, not {patch.get('id')!r}")


# op -> shape check for one patch of that op
CHECKS = {
    "move_gage": _check_move_gage,
    "add_nexus": _check_add_nexus,
    "set_downstream": _check_set_downstream,
    "reverse_flowpath": _check_reverse_flowpath,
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


def network_edits(patches: list[dict]) -> tuple[tuple, ...]:
    """The patches that change the network, in order, as hashable tuples (so
    they can key a cache of patched graphs): ("add_nexus", id) and
    ("set_downstream", flowpath, to)."""
    edits = []
    for p in patches:
        if p.get("op") == "add_nexus":
            edits.append(("add_nexus", p["id"]))
        elif p.get("op") == "set_downstream":
            edits.append(("set_downstream", p["id"], p["to"]))
    return tuple(edits)


def gage_flowpaths(patches: list[dict]) -> dict[str, str]:
    """Gage -> the flowpath the patches finally put it on."""
    return {p["gage"]: p["to"] for p in patches if p.get("op") == "move_gage"}


def reversed_flowpaths(patches: list[dict]) -> set[str]:
    """The flowpaths the patches leave reversed (reversed an odd number of
    times)."""
    reversed_ = set()
    for p in patches:
        if p.get("op") == "reverse_flowpath":
            reversed_ ^= {p["id"]}
    return reversed_


def _final_downstreams(patches: list[dict]) -> dict[str, str]:
    """Flowpath -> what the patches finally make it drain into."""
    return {p["id"]: p["to"] for p in patches if p.get("op") == "set_downstream"}


# ---- The network graph ----------------------------------------------------------


def _vertex(graph: ig.Graph, name: str):
    try:
        return graph.vs.find(name)
    except (ValueError, KeyError):
        return None


def _add_vertex(graph: ig.Graph, name: str):
    graph.add_vertex(name=name, cat=None)
    return graph.vs[graph.vcount() - 1]


def apply_connectivity(graph: ig.Graph, edits) -> ig.Graph:
    """A copy of the network graph with network_edits applied in order.

    Each set_downstream replaces the flowpath's edge to its outlet nexus with
    one to the nexus it now drains into, creating that nexus if needed (a
    headwater's inflow nexus, or an added terminal/coastal one draining into
    wb-0). Nexuses nothing drains into any more are removed. Raises
    PatchError for unknown features, or an edit that would make the network
    loop."""
    graph = graph.copy()
    added = {edit[1] for edit in edits if edit[0] == "add_nexus"}
    vacated = set()  # nexuses that lost an inflow
    for edit in edits:
        if edit[0] != "set_downstream":
            continue
        _, flowpath, to = edit
        source = _vertex(graph, flowpath)
        if source is None:
            raise PatchError(f"{flowpath} is not in the network")
        out_edges = graph.incident(source.index, mode="out")
        vacated.update(graph.vs[graph.es[e].target]["name"] for e in out_edges)
        graph.delete_edges(out_edges)

        nexus_name = downstream_nexus(to)
        nexus = _vertex(graph, nexus_name)
        if nexus is None:
            if _is_flowpath_id(to):
                target = _vertex(graph, to)
                if target is None:
                    raise PatchError(f"{to} is not in the network")
            elif to in added:
                target = _vertex(graph, OUTLET) or _add_vertex(graph, OUTLET)
            else:
                raise PatchError(f"{to} is not in the network")
            nexus = _add_vertex(graph, nexus_name)
            graph.add_edge(nexus.index, target.index)

        if source.index in graph.subcomponent(nexus.index, mode="out"):
            raise PatchError(
                f"connecting {flowpath} to {to} would make a loop: {to} drains into {flowpath}"
            )
        graph.add_edge(source.index, nexus.index)

    orphans = [
        v.index
        for name in vacated
        if (v := _vertex(graph, name)) is not None and graph.indegree(v.index) == 0
    ]
    graph.delete_vertices(orphans)
    return graph


def drains_into(graph: ig.Graph, patches: list[dict], from_: str, into: str) -> bool:
    """Whether flowpath `from_` drains, eventually, into flowpath `into` in the
    network graph with the patches' connectivity edits (so connecting `into`
    to drain into `from_` would make a loop). Walks downstream from `from_`
    on the unedited graph, following the patches' downstreams where they
    apply, so it doesn't need a patched copy of the graph. Raises PatchError
    if `from_` or a flowpath on the way isn't in the network."""
    downstream = _final_downstreams(patches)
    seen = set()
    at = from_
    while at != into:
        if not _is_flowpath_id(at) or at == OUTLET or at in seen:
            return False  # left the network, or an existing loop skipping `into`
        seen.add(at)
        if at in downstream:
            at = downstream[at]
            continue
        vertex = _vertex(graph, at)
        if vertex is None:
            raise PatchError(f"{at} is not in the network")
        nexuses = graph.successors(vertex.index)
        flowpaths = graph.successors(nexuses[0]) if nexuses else []
        if not flowpaths:
            return False
        at = graph.vs[flowpaths[0]]["name"]
    return True


# ---- Subset geopackages ---------------------------------------------------------


def _point_blob(x: float, y: float, srs_id: int) -> bytes:
    """A GeoPackage geometry blob for a point: little-endian header with no
    envelope, then WKB."""
    return b"GP\x00\x01" + struct.pack("<i", srs_id) + wkb_dumps(Point(x, y), byte_order=1)


def _split_blob(blob: bytes) -> tuple[bytes, object]:
    """A GeoPackage geometry blob's header (with its envelope) and geometry."""
    header_size = 8 + [0, 32, 48, 48, 64][(blob[3] & 14) >> 1]
    return blob[:header_size], wkb_loads(blob[header_size:])


def _blob_end_point(blob: bytes, last: bool = False) -> tuple[float, float]:
    """The first (or last) vertex of a GeoPackage (multi)linestring blob."""
    geometry = _split_blob(blob)[1]
    if geometry.geom_type == "MultiLineString":
        geometry = geometry.geoms[-1 if last else 0]
    return geometry.coords[-1 if last else 0][:2]


def _reversed_blob(blob: bytes) -> bytes:
    """A GeoPackage (multi)linestring blob with its vertex order reversed.
    The header and envelope stay valid: the geometry covers the same area."""
    header, geometry = _split_blob(blob)
    if geometry.geom_type == "MultiLineString":
        geometry = MultiLineString([g.coords[::-1] for g in reversed(geometry.geoms)])
    else:
        geometry = LineString(geometry.coords[::-1])
    return header + wkb_dumps(geometry, byte_order=1)


def _ensure_nexus(con, src, nexus: str, to: str, added: dict, vpuid, reversed_=()) -> None:
    """Make sure the subset has `nexus`: copied from the source hydrofabric
    with its spatial index and network rows if it's there, else created (a
    headwater's inflow nexus at its upstream end, the first vertex unless
    it's in `reversed_`, or an added one)."""
    if con.execute("SELECT 1 FROM nexus WHERE id = ?", (nexus,)).fetchone():
        return
    row = src.execute("SELECT * FROM nexus WHERE id = ?", (nexus,)).fetchone()
    if row:
        placeholders = ",".join("?" * len(row))
        con.execute(f"INSERT INTO nexus VALUES ({placeholders})", row)
        for rtree in src.execute("SELECT * FROM rtree_nexus_geom WHERE id = ?", (row[0],)):
            con.execute("INSERT INTO rtree_nexus_geom VALUES (?, ?, ?, ?, ?)", rtree)
        for network in src.execute("SELECT * FROM network WHERE id = ?", (nexus,)):
            placeholders = ",".join("?" * len(network))
            con.execute(f"INSERT INTO network VALUES ({placeholders})", network)
        return

    srs_id = src.execute(
        "SELECT srs_id FROM gpkg_geometry_columns WHERE table_name = 'nexus'"
    ).fetchone()[0]
    nexus_type = _nexus_kind(nexus)[0]
    if _is_flowpath_id(to):
        flowpath = src.execute("SELECT geom, vpuid FROM flowpaths WHERE id = ?", (to,)).fetchone()
        if flowpath is None:
            raise PatchError(f"{to} is not in the hydrofabric")
        x, y = _blob_end_point(flowpath[0], last=to in reversed_)
        toid, vpuid = to, flowpath[1]
    else:
        patch = added.get(nexus)
        if patch is None:
            raise PatchError(f"{nexus} is not in the hydrofabric")
        to_srs = pyproj.Transformer.from_crs(4326, srs_id, always_xy=True)
        x, y = to_srs.transform(*patch["location"])
        toid = OUTLET

    cursor = con.execute(
        "INSERT INTO nexus (geom, id, toid, type, vpuid, poi_id) VALUES (?, ?, ?, ?, ?, NULL)",
        (_point_blob(x, y, srs_id), nexus, toid, nexus_type, vpuid),
    )
    con.execute(
        "INSERT INTO rtree_nexus_geom VALUES (?, ?, ?, ?, ?)", (cursor.lastrowid, x, x, y, y)
    )
    con.execute(
        "INSERT INTO network (id, toid, type, vpuid, topo) VALUES (?, ?, ?, ?, 'fl-nex')",
        (nexus, toid, nexus_type, vpuid),
    )


def _remove_nexus(con, nexus: str) -> None:
    for (fid,) in con.execute("SELECT fid FROM nexus WHERE id = ?", (nexus,)).fetchall():
        con.execute("DELETE FROM rtree_nexus_geom WHERE id = ?", (fid,))
    con.execute("DELETE FROM nexus WHERE id = ?", (nexus,))
    con.execute("DELETE FROM network WHERE id = ?", (nexus,))


def _tables(con) -> set[str]:
    return {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def _apply_connectivity_to_subset(con, src, patches: list[dict]) -> None:
    """Point each reconnected flowpath in the subset at its new nexus in every
    table that records it, then drop nexuses nothing in the subset drains
    into any more."""
    added = {p["id"]: p for p in patches if p.get("op") == "add_nexus"}
    reversed_ = reversed_flowpaths(patches)
    tables = _tables(con)
    vacated = set()
    for flowpath, to in _final_downstreams(patches).items():
        row = con.execute(
            "SELECT toid, divide_id, vpuid FROM flowpaths WHERE id = ?", (flowpath,)
        ).fetchone()
        if row is None:
            continue  # not in this subset
        old, divide_id, vpuid = row
        nexus = downstream_nexus(to)
        if old == nexus:
            continue
        _ensure_nexus(con, src, nexus, to, added, vpuid, reversed_)
        nexus_type, row_type = _nexus_kind(nexus)

        con.execute("UPDATE flowpaths SET toid = ? WHERE id = ?", (nexus, flowpath))
        con.execute(
            "UPDATE network SET toid = ?, type = ? WHERE id = ?", (nexus, nexus_type, flowpath)
        )
        con.execute(
            "UPDATE divides SET toid = ?, type = ? WHERE divide_id = ?",
            (nexus, row_type, divide_id),
        )
        for table in FLOWPATH_ATTRIBUTE_TABLES:
            if table not in tables:
                continue
            con.execute(
                f'UPDATE "{table}" SET "to" = ?, toid = ? WHERE id = ?', (nexus, nexus, flowpath)
            )
            for column in ("gage_nex_id", "waterbody_nex_id"):
                con.execute(
                    f'UPDATE "{table}" SET {column} = ? '
                    f"WHERE id = ? AND {column} IS NOT NULL AND {column} != ''",
                    (nexus, flowpath),
                )
        for table in ("pois", "hydrolocations"):
            if table in tables:
                con.execute(f"UPDATE {table} SET nex_id = ? WHERE id = ?", (nexus, flowpath))
        if old:
            vacated.add(old)

    for nexus in vacated:
        drains_in = con.execute(
            "SELECT 1 FROM flowpaths WHERE toid = ? UNION ALL "
            "SELECT 1 FROM divides WHERE toid = ? LIMIT 1",
            (nexus, nexus),
        ).fetchone()
        if not drains_in:
            _remove_nexus(con, nexus)


def _apply_reversals_to_subset(con, patches: list[dict]) -> None:
    """Reverse the geometry of each reversed flowpath in the subset."""
    for flowpath in sorted(reversed_flowpaths(patches)):
        row = con.execute("SELECT geom FROM flowpaths WHERE id = ?", (flowpath,)).fetchone()
        if row is not None and row[0] is not None:
            con.execute(
                "UPDATE flowpaths SET geom = ? WHERE id = ?", (_reversed_blob(row[0]), flowpath)
            )


def _apply_gage_moves_to_subset(con, patches: list[dict]) -> None:
    """Move each gage, with its gage_nex_id (the flowpath's toid)."""
    tables = _tables(con)
    for patch in patches:
        if patch.get("op") != "move_gage":
            continue
        for table in FLOWPATH_ATTRIBUTE_TABLES:
            if table not in tables:
                continue
            con.execute(
                f'UPDATE "{table}" SET gage = NULL, gage_nex_id = NULL WHERE gage = ?',
                (patch["gage"],),
            )
            con.execute(
                f'UPDATE "{table}" SET gage = ?, gage_nex_id = toid WHERE id = ?',
                (patch["gage"], patch["to"]),
            )


def apply_patches_to_subset(gpkg: Path, patches: list[dict], hydrofabric: Path) -> None:
    """Write the patches' changes into a subset geopackage taken from
    `hydrofabric`. Run it before the subset's spatial index triggers are
    added (they need SpatiaLite); the R-tree rows are written here."""
    if not patches:
        return
    con = sqlite3.connect(gpkg)
    src = sqlite3.connect(f"file:{hydrofabric}?mode=ro", uri=True)
    try:
        with con:
            if _final_downstreams(patches):
                _apply_connectivity_to_subset(con, src, patches)
                logger.warning(
                    "Hydrofabric connectivity was edited: hydroseq, mainstem, order, drainage "
                    "areas and ds_id are not recalculated, so they may be wrong in %s. "
                    "Simulations don't use them.",
                    gpkg,
                )
            _apply_reversals_to_subset(con, patches)
            _apply_gage_moves_to_subset(con, patches)
    finally:
        src.close()
        con.close()
    logger.info("Applied %d hydrofabric edit(s) to %s", len(patches), gpkg)


# ---- Checks when saving -----------------------------------------------------------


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


@cache
def _max_nexus_numbers(hydrofabric: Path) -> dict[str, int]:
    con = sqlite3.connect(f"file:{hydrofabric}?mode=ro", uri=True)
    try:
        return {
            prefix: con.execute(
                f"SELECT MAX(CAST(substr(id, {len(prefix) + 2}) AS INTEGER)) FROM nexus "
                f"WHERE id LIKE '{prefix}-%'"
            ).fetchone()[0]
            or 0
            for prefix in NEW_NEXUS_TYPES
        }
    finally:
        con.close()


def next_nexus_ids(hydrofabric: Path, patches: list[dict]) -> dict[str, str]:
    """The next unused id for each type of nexus add_nexus can create, after
    those in the hydrofabric and the patches: {"terminal": "tnx-N", ...}."""
    highest = dict(_max_nexus_numbers(Path(hydrofabric)))
    for patch in patches:
        if patch.get("op") == "add_nexus":
            prefix, number = patch["id"].split("-", 1)
            highest[prefix] = max(highest[prefix], int(number))
    return {kind: f"{prefix}-{highest[prefix] + 1}" for prefix, kind in NEW_NEXUS_TYPES.items()}


def check_reversals(hydrofabric: Path, patches: list[dict]) -> None:
    """Each reversed flowpath is in the hydrofabric."""
    con = sqlite3.connect(f"file:{hydrofabric}?mode=ro", uri=True)
    try:
        for i, patch in enumerate(patches, 1):
            if patch.get("op") != "reverse_flowpath":
                continue
            if not con.execute("SELECT 1 FROM flowpaths WHERE id = ?", (patch["id"],)).fetchone():
                raise PatchError(
                    f"patch {i} (reverse_flowpath): {patch['id']} is not in the hydrofabric"
                )
    finally:
        con.close()


def check_new_nexuses(hydrofabric: Path, patches: list[dict]) -> None:
    """Each added nexus has an id nothing else has."""
    seen = set()
    con = sqlite3.connect(f"file:{hydrofabric}?mode=ro", uri=True)
    try:
        for i, patch in enumerate(patches, 1):
            if patch.get("op") != "add_nexus":
                continue
            id_ = patch["id"]
            if id_ in seen or con.execute("SELECT 1 FROM nexus WHERE id = ?", (id_,)).fetchone():
                raise PatchError(f"patch {i} (add_nexus): {id_} already exists")
            seen.add(id_)
    finally:
        con.close()


# ---- Hydrofabric updates ------------------------------------------------------


def _edit_snapshot(gpkg: Path, patches: list[dict]) -> dict[str, object]:
    """What the hydrofabric says about everything the patches refer to: each
    flowpath's (toid, gage), each nexus's toid (None if missing), the
    flowpaths each gage is on, and the ends of each reversed flowpath (so a
    re-digitized one isn't reversed back)."""
    flowpaths, nexuses, gages, reversed_ = set(), set(), set(), set()
    for patch in patches:
        if patch.get("op") == "move_gage":
            gages.add(patch["gage"])
            flowpaths.update({patch.get("from"), patch["to"]})
        elif patch.get("op") == "add_nexus":
            nexuses.add(patch["id"])  # new: should still not exist
        elif patch.get("op") == "set_downstream":
            for id_ in (patch["id"], patch.get("from"), patch.get("to")):
                (flowpaths if _is_flowpath_id(id_) else nexuses).add(id_)
        elif patch.get("op") == "reverse_flowpath":
            flowpaths.add(patch["id"])
            reversed_.add(patch["id"])
    flowpaths.discard(None)
    nexuses.discard(None)

    snapshot: dict[str, object] = {}
    con = sqlite3.connect(f"file:{gpkg}?mode=ro", uri=True)
    try:
        for flowpath in sorted(flowpaths):
            row = con.execute("SELECT toid FROM flowpaths WHERE id = ?", (flowpath,)).fetchone()
            gage = con.execute(
                'SELECT gage FROM "flowpath-attributes" WHERE id = ?', (flowpath,)
            ).fetchone()
            snapshot[flowpath] = row and (row[0], gage[0] if gage else None)
        for nexus in sorted(nexuses):
            row = con.execute("SELECT toid FROM nexus WHERE id = ?", (nexus,)).fetchone()
            snapshot[nexus] = row and row[0]
        for gage in sorted(gages):
            rows = con.execute(
                'SELECT id FROM "flowpath-attributes" WHERE gage = ? ORDER BY id', (gage,)
            ).fetchall()
            snapshot[f"gage {gage}"] = [r[0] for r in rows]
        for flowpath in sorted(reversed_):
            row = con.execute("SELECT geom FROM flowpaths WHERE id = ?", (flowpath,)).fetchone()
            if row and row[0] is not None:
                start, end = _blob_end_point(row[0]), _blob_end_point(row[0], last=True)
                snapshot[f"{flowpath} direction"] = f"runs {_xy(start)} to {_xy(end)}"
            else:
                snapshot[f"{flowpath} direction"] = None
    finally:
        con.close()
    return snapshot


def _xy(point) -> str:
    return f"({point[0]:.1f}, {point[1]:.1f})"


def changed_edit_ids(old_gpkg: Path, new_gpkg: Path, patches: list[dict]) -> list[str]:
    """How a new version of the hydrofabric differs from the old one on the
    features the patches refer to, one line per difference. Empty if the
    patches mean the same thing on both (or there are none). If the old one
    can't be read (e.g. it's corrupt), says so, as nothing can be checked."""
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
        if key.endswith(" direction"):
            return value
        if isinstance(value, str):
            return f"toid {value}"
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
