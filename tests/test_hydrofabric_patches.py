"""Hydrofabric edits from the map app's editor: applied to the network graph
that subsetting uses and to subset geopackages, never to the source."""

import sqlite3

import pytest
from data_processing.gpkg_utils import get_cat_from_gage_id
from data_processing.graph_utils import get_upstream_ids
from data_processing.hydrofabric_patches import (
    PatchError,
    apply_patches_to_subset,
    check_gage_moves,
    load_patch_log,
    patches_for,
    validate_patches,
    write_patch_log,
)

# Two networks; nex-N drains into wb-N.
#   wb-1, wb-2 -> nex-3 -> wb-3 -> nex-5 -> wb-5 -> nex-0 (terminal)
#   wb-4 ---------------------------^
#   wb-7 -> nex-8 -> wb-8 -> nex-0
# wb-1/2/4/7 are headwaters, with no nexus of their own.
NETWORK = [
    ("wb-1", "nex-3", "cat-1"),
    ("wb-2", "nex-3", "cat-2"),
    ("nex-3", "wb-3", None),
    ("wb-3", "nex-5", "cat-3"),
    ("wb-4", "nex-5", "cat-4"),
    ("nex-5", "wb-5", None),
    ("wb-5", "nex-0", "cat-5"),
    ("wb-7", "nex-8", "cat-7"),
    ("nex-8", "wb-8", None),
    ("wb-8", "nex-0", "cat-8"),
]
GAGES = {"wb-1": "10154200", "wb-3": "01646500"}


@pytest.fixture
def hydrofabric(tmp_path):
    """A stand-in hydrofabric with just the tables and columns used, and the
    path its network graph is cached at."""
    path = tmp_path / "hf.gpkg"
    con = sqlite3.connect(path)
    with con:
        con.execute("CREATE TABLE network (id TEXT, toid TEXT, divide_id TEXT)")
        con.executemany("INSERT INTO network VALUES (?, ?, ?)", NETWORK)
        con.execute('CREATE TABLE "flowpath-attributes" (id TEXT, gage TEXT)')
        con.executemany(
            'INSERT INTO "flowpath-attributes" VALUES (?, ?)',
            [(row[0], GAGES.get(row[0])) for row in NETWORK if row[0].startswith("wb-")],
        )
    con.close()
    return path, tmp_path / "graph.gpickle"


def upstream_wbs(hydrofabric, cat, patches, include_outlet=False):
    names = get_upstream_ids(cat, include_outlet, *hydrofabric, patches=patches)
    return sorted(n for n in names if n.startswith("wb-"))


def downstream(id_, to):
    return {"op": "set_downstream", "id": id_, "from": None, "to": to}


def move(gage, to, from_=None):
    return {"op": "move_gage", "gage": gage, "from": from_, "to": to, "location": [0, 0]}


def gages(path):
    con = sqlite3.connect(path)
    try:
        return dict(con.execute('SELECT id, gage FROM "flowpath-attributes"').fetchall())
    finally:
        con.close()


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


def test_terminal_edit_cuts_the_flowpath_off(hydrofabric):
    patches = [downstream("wb-3", None)]
    assert upstream_wbs(hydrofabric, "cat-5", patches) == ["wb-4", "wb-5"]


def test_edits_apply_in_order(hydrofabric):
    patches = [downstream("wb-2", "wb-8"), downstream("wb-2", "wb-5")]
    assert upstream_wbs(hydrofabric, "cat-8", patches) == ["wb-7", "wb-8"]
    assert "wb-2" in upstream_wbs(hydrofabric, "cat-5", patches)


def test_edit_making_a_loop_is_rejected(hydrofabric):
    with pytest.raises(PatchError, match="loop"):
        upstream_wbs(hydrofabric, "cat-5", [downstream("wb-5", "wb-1")])


def test_edit_on_unknown_flowpath_is_rejected(hydrofabric):
    with pytest.raises(PatchError, match="wb-99 is not in the network"):
        upstream_wbs(hydrofabric, "cat-5", [downstream("wb-1", "wb-99")])


# ---- Gages ----------------------------------------------------------------------


def test_moved_gage_resolves_to_its_new_catchment(hydrofabric):
    gpkg, _ = hydrofabric
    assert get_cat_from_gage_id("10154200", gpkg, patches=[]) == "cat-1"
    assert get_cat_from_gage_id("10154200", gpkg, patches=[move("10154200", "wb-2")]) == "cat-2"


def test_gage_moves_are_written_into_a_subset(hydrofabric):
    gpkg, _ = hydrofabric
    apply_patches_to_subset(gpkg, [move("10154200", "wb-2"), move("10154200", "wb-4")])
    assert gages(gpkg) == {
        "wb-1": None,
        "wb-2": None,
        "wb-3": "01646500",
        "wb-4": "10154200",
        "wb-5": None,
        "wb-7": None,
        "wb-8": None,
    }


def test_gage_move_into_a_subset_without_the_target_just_clears_it(hydrofabric):
    gpkg, _ = hydrofabric
    apply_patches_to_subset(gpkg, [move("10154200", "wb-999")])
    assert gages(gpkg)["wb-1"] is None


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


# ---- Shape, log -----------------------------------------------------------------


@pytest.mark.parametrize(
    "patch, message",
    [
        ({"op": "delete_everything"}, "unknown op"),
        (move("1015'4200", "wb-2"), "USGS site number"),
        (move("10154200", "cat-2"), "flowpath id"),
        (downstream("wb-1", "wb-1"), "itself"),
        (downstream("nex-3", "wb-1"), "flowpath id"),
    ],
)
def test_malformed_patches_are_rejected(patch, message):
    with pytest.raises(PatchError, match=message):
        validate_patches([patch])


def test_patch_log_round_trips(tmp_path):
    log = tmp_path / "patches.json"
    assert load_patch_log(log) == []
    write_patch_log([move("1", "wb-2"), downstream("wb-1", None)], log)
    assert [p["op"] for p in load_patch_log(log)] == ["move_gage", "set_downstream"]
    assert list(tmp_path.iterdir()) == [log]


def test_saved_patches_only_apply_to_the_conus_hydrofabric(hydrofabric):
    assert patches_for(hydrofabric[0]) == []
