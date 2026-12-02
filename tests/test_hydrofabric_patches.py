"""Hydrofabric edits from the map app's editor: applied to the network graph
that subsetting uses and to subset geopackages, never to the source."""

import shutil
import sqlite3
import struct
from datetime import datetime

import pyproj
import pytest
from data_processing.file_paths import FilePaths
from data_processing.gpkg_utils import get_cat_from_gage_id
from data_processing.graph_utils import get_graph, get_network_graph, get_upstream_ids
from data_processing.hydrofabric_patches import (
    PatchError,
    apply_patches_to_subset,
    archive_patch_log,
    changed_edit_ids,
    check_gage_moves,
    check_new_nexuses,
    check_reversals,
    drains_into,
    load_patch_log,
    next_nexus_ids,
    patches_for,
    validate_patches,
    write_patch_log,
)
from shapely.geometry import LineString
from shapely.wkb import dumps as wkb_dumps
from shapely.wkb import loads as wkb_loads

# Two networks; nex-N drains into wb-N, terminal nexuses into wb-0.
#   wb-1, wb-2 -> nex-3 -> wb-3 -> nex-5 -> wb-5 -> tnx-1000000001
#   wb-4 ---------------------------^
#   wb-7 -> nex-8 -> wb-8 -> tnx-1000000002
# wb-1/2/4/7 are headwaters, with no nexus of their own.
TNX5, TNX8 = "tnx-1000000001", "tnx-1000000002"
FLOWPATHS = {"wb-1": "nex-3", "wb-2": "nex-3", "wb-3": "nex-5", "wb-4": "nex-5"}
FLOWPATHS |= {"wb-5": TNX5, "wb-7": "nex-8", "wb-8": TNX8}
NEXUSES = {"nex-3": "wb-3", "nex-5": "wb-5", "nex-8": "wb-8", TNX5: "wb-0", TNX8: "wb-0"}
GAGES = {"wb-1": "10154200", "wb-3": "01646500"}
SRS = 5070


def type_of(nexus):
    return {"nex": "nexus", "tnx": "terminal"}[nexus[:3]]


def blob(geometry):
    return b"GP\x00\x01" + struct.pack("<i", SRS) + wkb_dumps(geometry, byte_order=1)


def flowpath_line(id_):
    """wb-N runs east from (1000 N, 0)."""
    x = int(id_[3:]) * 1000
    return LineString([(x, 0), (x + 500, 0)])


@pytest.fixture
def hydrofabric(tmp_path):
    """A stand-in hydrofabric with the tables and columns edits touch, and the
    path its network graph is cached at."""
    path = tmp_path / "hf.gpkg"
    con = sqlite3.connect(path)
    with con:
        con.executescript("""
            CREATE TABLE gpkg_geometry_columns (table_name TEXT, srs_id INTEGER);
            INSERT INTO gpkg_geometry_columns VALUES ('nexus', 5070);
            CREATE TABLE flowpaths (fid INTEGER PRIMARY KEY, geom BLOB, id TEXT, toid TEXT,
                divide_id TEXT, vpuid TEXT);
            CREATE TABLE divides (fid INTEGER PRIMARY KEY, divide_id TEXT, toid TEXT, type TEXT,
                id TEXT);
            CREATE TABLE network (fid INTEGER PRIMARY KEY, id TEXT, toid TEXT, divide_id TEXT,
                type TEXT, vpuid TEXT, topo TEXT);
            CREATE TABLE nexus (fid INTEGER PRIMARY KEY, geom BLOB, id TEXT, toid TEXT,
                type TEXT, vpuid TEXT, poi_id INTEGER);
            CREATE VIRTUAL TABLE rtree_nexus_geom USING rtree(id, minx, maxx, miny, maxy);
            CREATE TABLE "flowpath-attributes" (id TEXT, "to" TEXT, toid TEXT, gage TEXT,
                gage_nex_id TEXT, waterbody_nex_id TEXT);
            CREATE TABLE "flowpath-attributes-ml" (id TEXT, "to" TEXT, toid TEXT, gage TEXT,
                gage_nex_id TEXT, waterbody_nex_id TEXT);
            CREATE TABLE pois (poi_id INTEGER, id TEXT, nex_id TEXT);
            CREATE TABLE hydrolocations (id TEXT, nex_id TEXT, hl_uri TEXT);
        """)
        for id_, toid in FLOWPATHS.items():
            cat = "cat-" + id_[3:]
            row_type = type_of(toid)
            con.execute(
                "INSERT INTO flowpaths (geom, id, toid, divide_id, vpuid) VALUES (?, ?, ?, ?, '16')",
                (blob(flowpath_line(id_)), id_, toid, cat),
            )
            con.execute(
                "INSERT INTO divides (divide_id, toid, type, id) VALUES (?, ?, ?, ?)",
                (cat, toid, "network" if row_type == "nexus" else row_type, id_),
            )
            con.execute(
                "INSERT INTO network (id, toid, divide_id, type, vpuid, topo) "
                "VALUES (?, ?, ?, ?, '16', 'fl-nex')",
                (id_, toid, cat, row_type),
            )
            gage = GAGES.get(id_)
            for table in ("flowpath-attributes", "flowpath-attributes-ml"):
                con.execute(
                    f'INSERT INTO "{table}" VALUES (?, ?, ?, ?, ?, ?)',
                    (
                        id_,
                        toid,
                        toid,
                        gage,
                        toid if gage else None,
                        toid if id_ == "wb-4" else None,
                    ),
                )
        for i, (id_, toid) in enumerate(NEXUSES.items(), 1):
            x = int(toid[3:]) * 1000
            con.execute(
                "INSERT INTO nexus VALUES (?, ?, ?, ?, ?, '16', NULL)",
                (i, blob(LineString([(x, 0), (x, 1)]).centroid), id_, toid, type_of(id_)),
            )
            con.execute("INSERT INTO rtree_nexus_geom VALUES (?, ?, ?, 0, 0)", (i, x, x))
            con.execute(
                "INSERT INTO network (id, toid, type, vpuid, topo) VALUES (?, ?, ?, '16', 'fl-nex')",
                (id_, toid, type_of(id_)),
            )
        con.execute("INSERT INTO pois VALUES (1, 'wb-3', 'nex-5')")
        con.execute("INSERT INTO hydrolocations VALUES ('wb-1', 'nex-3', 'gages-10154200')")
    con.close()
    return path, tmp_path / "graph.gpickle"


@pytest.fixture
def subset_of(hydrofabric, tmp_path):
    """Make a 'subset' of the stand-in hydrofabric (all of it, less any
    flowpaths named) with the patches applied, and query it."""

    def make(patches, without=()):
        path = tmp_path / "subset.gpkg"
        shutil.copy(hydrofabric[0], path)
        con = sqlite3.connect(path)
        with con:
            for id_ in without:
                con.execute("DELETE FROM flowpaths WHERE id = ?", (id_,))
        con.close()
        apply_patches_to_subset(path, patches, hydrofabric[0])
        return Query(path)

    return make


class Query:
    def __init__(self, path):
        self.path = path

    def __call__(self, sql, *args):
        con = sqlite3.connect(self.path)
        try:
            return con.execute(sql, args).fetchall()
        finally:
            con.close()

    def one(self, sql, *args):
        rows = self(sql, *args)
        return rows[0] if len(rows) == 1 and len(rows[0]) > 1 else rows[0][0] if rows else None


def upstream_wbs(hydrofabric, cat, patches, include_outlet=False):
    names = get_upstream_ids(cat, include_outlet, *hydrofabric, patches=patches)
    return sorted(n for n in names if n.startswith("wb-"))


def downstream(id_, to, from_=None):
    return {"op": "set_downstream", "id": id_, "from": from_, "to": to}


def add_nexus(id_, location=(-111.75, 41.75)):
    kind = {"tnx": "terminal", "cnx": "coastal"}[id_[:3]]
    return {"op": "add_nexus", "id": id_, "type": kind, "location": list(location)}


def move(gage, to, from_=None):
    return {"op": "move_gage", "gage": gage, "from": from_, "to": to, "location": [0, 0]}


def reverse(id_):
    return {"op": "reverse_flowpath", "id": id_}


# ---- Connectivity, through the graph -------------------------------------------


def test_unpatched_upstreams(hydrofabric):
    assert upstream_wbs(hydrofabric, "cat-3", []) == ["wb-1", "wb-2", "wb-3"]


def test_reconnected_flowpath_moves_to_the_other_network(hydrofabric):
    patches = [downstream("wb-2", "wb-8")]
    assert upstream_wbs(hydrofabric, "cat-3", patches) == ["wb-1", "wb-3"]
    assert upstream_wbs(hydrofabric, "cat-8", patches) == ["wb-2", "wb-7", "wb-8"]
    # The source graph is untouched.
    assert upstream_wbs(hydrofabric, "cat-3", []) == ["wb-1", "wb-2", "wb-3"]


def test_connecting_into_a_headwater_creates_its_nexus(hydrofabric):
    patches = [downstream("wb-4", "wb-7")]
    assert upstream_wbs(hydrofabric, "cat-7", patches) == ["wb-4", "wb-7"]
    assert upstream_wbs(hydrofabric, "cat-5", patches) == ["wb-1", "wb-2", "wb-3", "wb-5"]


def test_nexus_subset_follows_the_new_outlet(hydrofabric):
    # include_outlet subsets from the catchment's outlet nexus, now nex-8.
    patches = [downstream("wb-2", "wb-8")]
    assert upstream_wbs(hydrofabric, "cat-2", patches, include_outlet=True) == ["wb-2", "wb-7"]


def test_flowpath_drained_into_an_added_terminal_nexus(hydrofabric):
    patches = [add_nexus("tnx-1000000003"), downstream("wb-3", "tnx-1000000003")]
    assert upstream_wbs(hydrofabric, "cat-5", patches) == ["wb-4", "wb-5"]
    graph = get_network_graph(*hydrofabric, patches)
    outlet = graph.vs[graph.subcomponent(graph.vs.find("wb-3").index, mode="out")[1]]
    assert outlet["name"] == "tnx-1000000003"


def test_edits_apply_in_order(hydrofabric):
    patches = [downstream("wb-2", "wb-8"), downstream("wb-2", "wb-5")]
    assert upstream_wbs(hydrofabric, "cat-8", patches) == ["wb-7", "wb-8"]
    assert "wb-2" in upstream_wbs(hydrofabric, "cat-5", patches)


def test_nexus_nothing_drains_into_is_removed_from_the_graph(hydrofabric):
    patches = [downstream("wb-1", "wb-8"), downstream("wb-2", "wb-8")]
    names = set(get_network_graph(*hydrofabric, patches).vs["name"])
    assert "nex-3" not in names
    assert "nex-5" in names  # wb-4 still drains into it


def test_unconnected_added_nexus_isnt_in_the_graph(hydrofabric):
    patches = [add_nexus("tnx-1000000003"), downstream("wb-2", "wb-8")]
    assert "tnx-1000000003" not in get_network_graph(*hydrofabric, patches).vs["name"]


def test_edit_making_a_loop_is_rejected(hydrofabric):
    with pytest.raises(PatchError, match="loop"):
        upstream_wbs(hydrofabric, "cat-5", [downstream("wb-5", "wb-1")])


def test_edit_on_unknown_features_is_rejected(hydrofabric):
    with pytest.raises(PatchError, match="wb-99 is not in the network"):
        upstream_wbs(hydrofabric, "cat-5", [downstream("wb-1", "wb-99")])
    with pytest.raises(PatchError, match="tnx-5 is not in the network"):
        upstream_wbs(hydrofabric, "cat-5", [downstream("wb-1", "tnx-5")])


# ---- Connectivity, in subset tables -----------------------------------------------


def test_reconnection_updates_every_table_recording_the_toid(subset_of):
    q = subset_of([downstream("wb-2", "wb-8")])
    assert q.one("SELECT toid FROM flowpaths WHERE id = 'wb-2'") == "nex-8"
    assert q.one("SELECT toid, type FROM network WHERE id = 'wb-2'") == ("nex-8", "nexus")
    assert q.one("SELECT toid, type FROM divides WHERE divide_id = 'cat-2'") == ("nex-8", "network")
    for table in ("flowpath-attributes", "flowpath-attributes-ml"):
        assert q.one(f'SELECT "to", toid FROM "{table}" WHERE id = \'wb-2\'') == ("nex-8", "nex-8")
    # nex-3 still has wb-1 draining into it.
    assert q.one("SELECT count(*) FROM nexus WHERE id = 'nex-3'") == 1


def test_references_to_the_outlet_follow_it(subset_of):
    q = subset_of(
        [downstream("wb-1", "wb-8"), downstream("wb-3", "wb-7"), downstream("wb-4", "wb-8")]
    )
    assert q.one("SELECT gage_nex_id FROM \"flowpath-attributes\" WHERE id = 'wb-1'") == "nex-8"
    assert q.one("SELECT gage_nex_id FROM \"flowpath-attributes-ml\" WHERE id = 'wb-3'") == "nex-7"
    assert (
        q.one("SELECT waterbody_nex_id FROM \"flowpath-attributes\" WHERE id = 'wb-4'") == "nex-8"
    )
    assert q.one("SELECT nex_id FROM hydrolocations WHERE id = 'wb-1'") == "nex-8"
    assert q.one("SELECT nex_id FROM pois WHERE id = 'wb-3'") == "nex-7"
    # Unset references stay unset.
    assert q.one("SELECT gage_nex_id FROM \"flowpath-attributes\" WHERE id = 'wb-4'") is None


def test_connecting_into_a_headwater_adds_its_nexus_at_the_first_vertex(subset_of):
    q = subset_of([downstream("wb-4", "wb-7")])
    fid, geom, toid, kind, vpuid, poi = q.one(
        "SELECT fid, geom, toid, type, vpuid, poi_id FROM nexus WHERE id = 'nex-7'"
    )
    assert (toid, kind, vpuid, poi) == ("wb-7", "nexus", "16", None)
    assert wkb_loads(geom[8:]).coords[0] == (7000, 0)
    assert q("SELECT minx, maxx, miny, maxy FROM rtree_nexus_geom WHERE id = ?", fid) == [
        (7000, 7000, 0, 0)
    ]
    assert q.one("SELECT toid, type, topo FROM network WHERE id = 'nex-7'") == (
        "wb-7",
        "nexus",
        "fl-nex",
    )


def test_nexus_nothing_drains_into_is_removed(subset_of):
    q = subset_of([downstream("wb-1", "wb-8"), downstream("wb-2", "wb-8")])
    assert q("SELECT * FROM nexus WHERE id = 'nex-3'") == []
    assert q("SELECT * FROM network WHERE id = 'nex-3'") == []
    assert q("SELECT count(*) FROM rtree_nexus_geom") == [(len(NEXUSES) - 1,)]


def test_reconnecting_into_an_existing_nexus_outside_the_subset_copies_it(hydrofabric):
    # A subset without wb-8's network has no nex-8 to point at.
    path = hydrofabric[0].parent / "partial.gpkg"
    shutil.copy(hydrofabric[0], path)
    q = Query(path)
    con = sqlite3.connect(path)
    with con:
        con.execute("DELETE FROM nexus WHERE id = 'nex-8'")
        con.execute("DELETE FROM rtree_nexus_geom WHERE id = 3")
        con.execute("DELETE FROM network WHERE id = 'nex-8'")
    con.close()
    apply_patches_to_subset(path, [downstream("wb-2", "wb-8")], hydrofabric[0])
    assert q.one("SELECT fid, toid FROM nexus WHERE id = 'nex-8'") == (3, "wb-8")
    assert q("SELECT id FROM rtree_nexus_geom WHERE id = 3") == [(3,)]
    assert q.one("SELECT toid FROM network WHERE id = 'nex-8'") == "wb-8"


def test_flowpath_drained_into_an_added_terminal_nexus_becomes_terminal(subset_of):
    q = subset_of([add_nexus("tnx-1000000003", (-96, 40)), downstream("wb-3", "tnx-1000000003")])
    geom, toid, kind = q.one("SELECT geom, toid, type FROM nexus WHERE id = 'tnx-1000000003'")
    assert (toid, kind) == ("wb-0", "terminal")
    expected = pyproj.Transformer.from_crs(4326, SRS, always_xy=True).transform(-96, 40)
    assert wkb_loads(geom[8:]).coords[0] == pytest.approx(expected)
    assert q.one("SELECT type FROM network WHERE id = 'wb-3'") == "terminal"
    assert q.one("SELECT type FROM divides WHERE divide_id = 'cat-3'") == "terminal"


def test_added_coastal_nexus(subset_of):
    q = subset_of([add_nexus("cnx-77"), downstream("wb-3", "cnx-77")])
    assert q.one("SELECT toid, type FROM nexus WHERE id = 'cnx-77'") == ("wb-0", "coastal")
    assert q.one("SELECT type FROM divides WHERE divide_id = 'cat-3'") == "coastal"
    assert q.one("SELECT type FROM network WHERE id = 'wb-3'") == "coastal"


def test_terminal_flowpath_reconnected_joins_the_network(subset_of):
    q = subset_of([downstream("wb-5", "wb-7")])
    assert q.one("SELECT type FROM divides WHERE divide_id = 'cat-5'") == "network"
    assert q.one("SELECT type FROM network WHERE id = 'wb-5'") == "nexus"
    assert q(f"SELECT * FROM nexus WHERE id = '{TNX5}'") == []


def test_unconnected_added_nexus_is_discarded(subset_of):
    q = subset_of([add_nexus("tnx-1000000003"), downstream("wb-2", "wb-8")])
    assert q("SELECT * FROM nexus WHERE id = 'tnx-1000000003'") == []


def test_reconnection_outside_the_subset_is_skipped(subset_of):
    q = subset_of([downstream("wb-2", "wb-8")], without=["wb-2"])
    assert q("SELECT * FROM network WHERE id = 'wb-2' AND toid = 'nex-8'") == []


# ---- Gages ----------------------------------------------------------------------


def test_moved_gage_resolves_to_its_new_catchment(hydrofabric):
    gpkg, _ = hydrofabric
    assert get_cat_from_gage_id("10154200", gpkg, patches=[]) == "cat-1"
    assert get_cat_from_gage_id("10154200", gpkg, patches=[move("10154200", "wb-2")]) == "cat-2"


def test_gage_moves_with_its_nexus(subset_of):
    q = subset_of([move("10154200", "wb-2"), move("10154200", "wb-4")])
    for table in ("flowpath-attributes", "flowpath-attributes-ml"):
        assert q(f'SELECT id, gage, gage_nex_id FROM "{table}" WHERE gage IS NOT NULL') == [
            ("wb-3", "01646500", "nex-5"),
            ("wb-4", "10154200", "nex-5"),
        ]
        assert q.one(f"SELECT gage_nex_id FROM \"{table}\" WHERE id = 'wb-1'") is None


def test_gage_on_a_reconnected_flowpath_gets_the_new_nexus(subset_of):
    q = subset_of([move("10154200", "wb-2"), downstream("wb-2", "wb-8")])
    assert q.one("SELECT gage, gage_nex_id FROM \"flowpath-attributes\" WHERE id = 'wb-2'") == (
        "10154200",
        "nex-8",
    )


def test_gage_move_into_a_subset_without_the_target_just_clears_it(subset_of):
    q = subset_of([move("10154200", "wb-999")])
    assert q.one("SELECT gage FROM \"flowpath-attributes\" WHERE id = 'wb-1'") is None


def test_gage_moves_are_checked_against_the_source(hydrofabric):
    gpkg, _ = hydrofabric
    check_gage_moves(gpkg, [move("10154200", "wb-2")])
    with pytest.raises(PatchError, match="already has gage 01646500"):
        check_gage_moves(gpkg, [move("10154200", "wb-3")])
    with pytest.raises(PatchError, match="wb-99 is not in the hydrofabric"):
        check_gage_moves(gpkg, [move("10154200", "wb-99")])
    # Earlier patches count: wb-3 is free once its gage has moved away...
    check_gage_moves(gpkg, [move("01646500", "wb-4"), move("10154200", "wb-3")])
    # ...and wb-2 is taken once a gage has moved onto it.
    with pytest.raises(PatchError, match="patch 2 .*already has gage 10154200"):
        check_gage_moves(gpkg, [move("10154200", "wb-2"), move("01646500", "wb-2")])


# ---- Loop checks --------------------------------------------------------------------


def test_drains_into_follows_the_network(hydrofabric):
    graph = get_graph(*hydrofabric)
    assert drains_into(graph, [], "wb-1", "wb-5")
    assert not drains_into(graph, [], "wb-5", "wb-1")
    assert not drains_into(graph, [], "wb-1", "wb-8")  # the other network


def test_drains_into_follows_edits_in_effect(hydrofabric):
    graph = get_graph(*hydrofabric)
    # Reverse wb-1 -> wb-3 -> wb-5: wb-1 out first, then wb-3 -> wb-1.
    edits = [downstream("wb-1", "wb-5"), downstream("wb-3", "wb-1")]
    assert drains_into(graph, edits, "wb-3", "wb-5")  # through wb-1 now
    assert not drains_into(graph, edits, "wb-1", "wb-3")  # so wb-3 -> ... is fine
    assert drains_into(graph, edits, "wb-2", "wb-1")  # wb-2 -> wb-3 -> wb-1
    assert not drains_into(graph, [downstream("wb-1", "wb-8")], "wb-1", "wb-5")


def test_every_edit_the_checker_allows_is_accepted_when_saving(hydrofabric):
    """The check and apply_connectivity agree: an edit drains_into calls
    loop-free is saved, and one it calls a loop is refused."""
    graph = get_graph(*hydrofabric)
    edits = [downstream("wb-1", "wb-5")]
    for id_, to in [("wb-3", "wb-1"), ("wb-5", "wb-1"), ("wb-1", "wb-3")]:
        loop = drains_into(graph, edits, to, id_)
        attempt = edits + [downstream(id_, to)]
        if loop:
            with pytest.raises(PatchError, match="loop"):
                get_network_graph(*hydrofabric, patches=attempt)
        else:
            get_network_graph(*hydrofabric, patches=attempt)


def test_drains_into_unknown_flowpath_is_an_error(hydrofabric):
    with pytest.raises(PatchError, match="wb-99 is not in the network"):
        drains_into(get_graph(*hydrofabric), [], "wb-99", "wb-5")


# ---- Reversed flowpaths --------------------------------------------------------------


def flowpath_coords(q, id_):
    geom = q.one("SELECT geom FROM flowpaths WHERE id = ?", id_)
    return list(wkb_loads(geom[8:]).coords)


def test_reversed_flowpath_geometry_runs_the_other_way(subset_of):
    q = subset_of([reverse("wb-3")])
    assert flowpath_coords(q, "wb-3") == [(3500, 0), (3000, 0)]
    assert flowpath_coords(q, "wb-1") == [(1000, 0), (1500, 0)]
    # Connectivity is unchanged.
    assert q.one("SELECT toid FROM flowpaths WHERE id = 'wb-3'") == "nex-5"


def test_reversing_twice_restores_the_geometry(subset_of):
    q = subset_of([reverse("wb-3"), reverse("wb-3")])
    assert flowpath_coords(q, "wb-3") == [(3000, 0), (3500, 0)]


def test_reversed_multilinestring_reverses_its_parts_too(tmp_path):
    from data_processing.hydrofabric_patches import _blob_end_point, _reversed_blob
    from shapely.geometry import MultiLineString

    line = blob(MultiLineString([[(0, 0), (1, 0)], [(1, 0), (2, 1)]]))
    flipped = _reversed_blob(line)
    assert list(wkb_loads(flipped[8:]).geoms[0].coords) == [(2, 1), (1, 0)]
    assert _blob_end_point(flipped) == (2, 1)
    assert _blob_end_point(flipped, last=True) == (0, 0)


def test_connecting_into_a_reversed_headwater_puts_its_nexus_at_the_upstream_end(subset_of):
    q = subset_of([reverse("wb-7"), downstream("wb-4", "wb-7")])
    geom = q.one("SELECT geom FROM nexus WHERE id = 'nex-7'")
    assert wkb_loads(geom[8:]).coords[0] == (7500, 0)


def test_reversals_are_checked_against_the_source(hydrofabric):
    check_reversals(hydrofabric[0], [reverse("wb-3")])
    with pytest.raises(PatchError, match="patch 2 .*wb-99 is not in the hydrofabric"):
        check_reversals(hydrofabric[0], [reverse("wb-3"), reverse("wb-99")])


# ---- New nexus ids ----------------------------------------------------------------


def test_next_nexus_ids_follow_the_hydrofabric_and_patches(hydrofabric):
    gpkg, _ = hydrofabric
    assert next_nexus_ids(gpkg, []) == {"terminal": "tnx-1000000003", "coastal": "cnx-1"}
    patches = [add_nexus("tnx-1000000003"), add_nexus("cnx-1")]
    assert next_nexus_ids(gpkg, patches) == {"terminal": "tnx-1000000004", "coastal": "cnx-2"}


def test_added_nexus_ids_must_be_new(hydrofabric):
    gpkg, _ = hydrofabric
    check_new_nexuses(gpkg, [add_nexus("tnx-1000000003")])
    with pytest.raises(PatchError, match=f"{TNX5} already exists"):
        check_new_nexuses(gpkg, [add_nexus(TNX5)])
    with pytest.raises(PatchError, match="patch 2 .*cnx-1 already exists"):
        check_new_nexuses(gpkg, [add_nexus("cnx-1"), add_nexus("cnx-1")])


# ---- Shape, log -----------------------------------------------------------------


@pytest.mark.parametrize(
    "patch, message",
    [
        ({"op": "delete_everything"}, "unknown op"),
        (move("1015'4200", "wb-2"), "USGS site number"),
        (move("10154200", "cat-2"), "flowpath id"),
        (downstream("wb-1", "wb-1"), "itself"),
        (downstream("nex-3", "wb-1"), "flowpath id"),
        (downstream("wb-1", None), "terminal/coastal nexus"),
        (downstream("wb-1", "nex-8"), "terminal/coastal nexus"),
        (add_nexus("tnx-5") | {"id": "nex-3"}, "tnx-123 or cnx-123"),
        (add_nexus("tnx-5") | {"type": "coastal"}, "must have type 'terminal'"),
        (add_nexus("tnx-5") | {"location": [1]}, r"\[lon, lat\]"),
        (reverse("nex-3"), "flowpath id"),
    ],
)
def test_malformed_patches_are_rejected(patch, message):
    with pytest.raises(PatchError, match=message):
        validate_patches([patch])


def test_patch_log_round_trips(tmp_path):
    log = tmp_path / "patches.json"
    assert load_patch_log(log) == []
    write_patch_log([move("1", "wb-2"), downstream("wb-1", "wb-3")], log)
    assert [p["op"] for p in load_patch_log(log)] == ["move_gage", "set_downstream"]
    assert list(tmp_path.iterdir()) == [log]


def test_saved_patches_only_apply_to_the_conus_hydrofabric(hydrofabric):
    assert patches_for(hydrofabric[0]) == []


# ---- Hydrofabric updates ----------------------------------------------------------

EDITS = [move("10154200", "wb-2", "wb-1"), downstream("wb-4", "wb-7")]


@pytest.fixture
def new_version(hydrofabric, tmp_path):
    """A copy of the hydrofabric standing in for a newly downloaded version,
    and a function to run SQL against it."""
    path = tmp_path / "new.gpkg"
    shutil.copy(hydrofabric[0], path)

    def execute(sql, *args):
        con = sqlite3.connect(path)
        with con:
            con.execute(sql, args)
        con.close()

    return path, execute


def test_unchanged_version_keeps_edits(hydrofabric, new_version):
    assert changed_edit_ids(hydrofabric[0], new_version[0], EDITS) == []


def test_no_edits_means_nothing_to_check(hydrofabric, new_version):
    new_version[1]("DELETE FROM flowpaths")
    assert changed_edit_ids(hydrofabric[0], new_version[0], []) == []


def test_changes_elsewhere_dont_matter(hydrofabric, new_version):
    new_version[1]("UPDATE flowpaths SET toid = 'nex-0' WHERE id = 'wb-3'")
    assert changed_edit_ids(hydrofabric[0], new_version[0], EDITS) == []


def test_changed_toid_of_an_edited_flowpath_is_reported(hydrofabric, new_version):
    new_version[1]("UPDATE flowpaths SET toid = 'nex-8' WHERE id = 'wb-4'")
    assert changed_edit_ids(hydrofabric[0], new_version[0], EDITS) == [
        "wb-4: toid nex-5 -> toid nex-8"
    ]


def test_renumbered_flowpath_is_reported(hydrofabric, new_version):
    new_version[1]("UPDATE flowpaths SET id = 'wb-70' WHERE id = 'wb-7'")
    assert changed_edit_ids(hydrofabric[0], new_version[0], EDITS) == [
        "wb-7: toid nex-8 -> missing"
    ]


def test_moved_gage_is_reported(hydrofabric, new_version):
    new_version[1]("""UPDATE "flowpath-attributes" SET gage = NULL WHERE id = 'wb-1'""")
    assert changed_edit_ids(hydrofabric[0], new_version[0], EDITS) == [
        "wb-1: toid nex-3, gage 10154200 -> toid nex-3",
        "gage 10154200: on wb-1 -> on no flowpath",
    ]


def test_added_nexus_id_taken_by_the_new_version_is_reported(hydrofabric, new_version):
    new_version[1](
        "INSERT INTO nexus (id, toid, type) VALUES ('tnx-1000000003', 'wb-0', 'terminal')"
    )
    edits = [add_nexus("tnx-1000000003"), downstream("wb-3", "tnx-1000000003")]
    assert changed_edit_ids(hydrofabric[0], new_version[0], edits) == [
        "tnx-1000000003: missing -> toid wb-0"
    ]


def test_redigitized_reversed_flowpath_is_reported(hydrofabric, new_version):
    new_version[1](
        "UPDATE flowpaths SET geom = ? WHERE id = 'wb-3'",
        blob(LineString([(3500, 0), (3000, 0)])),
    )
    assert changed_edit_ids(hydrofabric[0], new_version[0], [reverse("wb-3")]) == [
        "wb-3 direction: runs (3000.0, 0.0) to (3500.0, 0.0) -> runs (3500.0, 0.0) to (3000.0, 0.0)"
    ]
    assert changed_edit_ids(hydrofabric[0], new_version[0], EDITS) == []


def test_unreadable_current_version_is_reported(tmp_path, new_version):
    (tmp_path / "corrupt.gpkg").write_bytes(b"not a database" * 100)
    [change] = changed_edit_ids(tmp_path / "corrupt.gpkg", new_version[0], EDITS)
    assert "can't be read" in change


@pytest.fixture
def saved_edits(hydrofabric, tmp_path, monkeypatch):
    """EDITS saved for the hydrofabric (which stands in for CONUS)."""
    monkeypatch.setattr(FilePaths, "conus_hydrofabric", hydrofabric[0])
    monkeypatch.setattr(FilePaths, "hydrofabric_patches", tmp_path / "patches.json")
    write_patch_log(EDITS)
    return FilePaths.hydrofabric_patches


def test_archive_moves_edits_to_a_dated_file(saved_edits):
    archive = archive_patch_log(datetime(2026, 12, 2, 15, 30))
    assert archive.name == "patches.2026-12-02T153000.json"
    assert not saved_edits.exists()
    assert load_patch_log(archive) == EDITS
    assert archive_patch_log() is None  # nothing left to archive


@pytest.mark.parametrize("answer", ["y", "n"])
def test_update_that_changes_edited_ids_asks_first(saved_edits, new_version, monkeypatch, answer):
    from data_sources import source_validation

    asked = []
    monkeypatch.setattr(source_validation.Prompt, "ask", lambda *a, **k: asked.append(a) or answer)
    new_version[1]("UPDATE flowpaths SET id = 'wb-70' WHERE id = 'wb-7'")

    assert source_validation._confirm_edits_survive_update(new_version[0]) is (answer == "y")
    assert asked
    archives = list(saved_edits.parent.glob("patches.*.json"))
    if answer == "y":
        assert not saved_edits.exists() and len(archives) == 1
        assert load_patch_log(archives[0]) == EDITS
    else:
        assert load_patch_log(saved_edits) == EDITS and not archives


def test_update_that_keeps_edited_ids_doesnt_ask(saved_edits, new_version, monkeypatch):
    from data_sources import source_validation

    monkeypatch.setattr(source_validation.Prompt, "ask", lambda *a, **k: pytest.fail("asked"))
    assert source_validation._confirm_edits_survive_update(new_version[0])
    assert load_patch_log(saved_edits) == EDITS
