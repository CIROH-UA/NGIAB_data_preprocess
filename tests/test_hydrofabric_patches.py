"""Hydrofabric edits from the map app's editor: applied to the network graph
that subsetting uses and to subset geopackages, never to the source."""

import shutil
import sqlite3
from datetime import datetime

import pytest
from data_processing.file_paths import FilePaths
from data_processing.gpkg_utils import get_cat_from_gage_id
from data_processing.graph_utils import get_upstream_ids
from data_processing.hydrofabric_patches import (
    PatchError,
    apply_patches_to_subset,
    archive_patch_log,
    changed_edit_ids,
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
        con.execute("CREATE TABLE flowpaths (id TEXT, toid TEXT)")
        con.executemany(
            "INSERT INTO flowpaths VALUES (?, ?)",
            [row[:2] for row in NETWORK if row[0].startswith("wb-")],
        )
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
