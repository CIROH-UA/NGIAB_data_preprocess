import logging
import sqlite3
import struct
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pyproj
from data_processing.file_paths import FilePaths
from data_processing.hydrofabric_patches import gage_flowpaths, patches_for
from shapely.geometry import Point
from shapely.geometry.base import BaseGeometry
from shapely.ops import transform
from shapely.wkb import loads

logger = logging.getLogger(__name__)


def verify_indices(gpkg: Path = FilePaths.conus_hydrofabric) -> None:
    """
    Verify that the indices in the specified geopackage are correct.
    If they are not, create the correct indices.
    """
    logger.debug("Building database indices")
    new_indicies = [
        'CREATE INDEX "diid" ON "divides" ( "divide_id" ASC );',
        'CREATE INDEX "ditid" ON "divides" ( "toid" ASC );',
        'CREATE INDEX "diaid" ON "divide-attributes" ( "divide_id" ASC );',
        'CREATE INDEX "flaid" ON "flowpath-attributes" ( "id" ASC );',
        'CREATE INDEX "fla_gageid" ON "flowpath-attributes" ( "gage" ASC );',
        'CREATE INDEX "fla_nex_to_gageid" ON "flowpath-attributes" ( "gage_nex_id" ASC );',
        'CREATE INDEX "flamlid" ON "flowpath-attributes-ml" ( "id" ASC );',
        'CREATE INDEX "flid" ON "flowpaths" ( "id" ASC );',
        'CREATE INDEX "hlid" ON "hydrolocations" ( "id" ASC );',
        'CREATE INDEX "gageid" ON "hydrolocations" ( "hl_uri" ASC );',
        # flowpaths.id->pois.id->pois.poi_id->lakes.poi_id
        'CREATE INDEX "laid" ON "lakes" ( "poi_id" ASC );',
        'CREATE INDEX "poid" ON "pois" ( "id" ASC )',
        'CREATE INDEX "neid" ON "nexus" ( "id" ASC );',
        'CREATE INDEX "nid" ON "network" ( "id" ASC );',
        'CREATE INDEX "ntid" ON "network" ( "toid" ASC );',
        # no vpu index because the 1s query execution is tiny compared to the next steps
    ]
    # check if the gpkg has the correct indices
    con = sqlite3.connect(gpkg)
    indices = con.execute("SELECT name FROM sqlite_master WHERE type = 'index'").fetchall()
    indices = [x[0] for x in indices]
    missing = [x for x in new_indicies if x.split('"')[1] not in indices]
    if len(missing) > 0:
        logger.info("Creating indices")
    for index in new_indicies:
        if index.split('"')[1] not in indices:
            logger.info("Creating index %s", index)
            con.execute(index)
            con.commit()
        # pragma optimize after creating the indices
        con.execute("PRAGMA optimize;")
        con.commit()
    con.close()


def create_empty_gpkg(gpkg: Path) -> None:
    """
    Create an empty geopackage with the necessary tables and indices.
    """
    with open(FilePaths.template_sql, encoding="utf-8") as f:
        sql_script = f.read()

    with sqlite3.connect(gpkg) as conn:
        conn.executescript(sql_script)


def add_triggers_to_gpkg(gpkg: Path) -> None:
    """
    Adds geopackage triggers required to maintain spatial index integrity
    """
    with open(FilePaths.triggers_sql, encoding="utf-8") as f:
        triggers = f.read()
    with sqlite3.connect(gpkg) as conn:
        conn.executescript(triggers)

    logger.debug("Added triggers to subset gpkg %s", gpkg)


def blob_to_geometry(blob: bytes) -> BaseGeometry | None:
    """
    Convert a blob to a geometry.
    from http://www.geopackage.org/spec/#gpb_format
    byte 0-2 don't need
    byte 3 bit 0 (bit 24)= 0 for little endian, 1 for big endian (used for srs id and envelope type)
    byte 3 bit 1-3 (bit 25-27)= envelope type (needed to calculate envelope size)
    byte 3 bit 4 (bit 28)= empty geometry flag
    """
    envelope_type = (blob[3] & 14) >> 1
    empty = (blob[3] & 16) >> 4
    if empty:
        return None
    envelope_sizes = [0, 32, 48, 48, 64]
    envelope_size = envelope_sizes[envelope_type]
    header_byte_length = 8 + envelope_size
    # everything after the header is the geometry
    geom = blob[header_byte_length:]
    # convert to hex
    geometry = loads(geom)
    return geometry


def blob_to_centre_point(blob: bytes) -> Point | None:
    """
    Convert a blob to a geometry.
    from http://www.geopackage.org/spec/#gpb_format
    byte 0-2 don't need
    byte 3 bit 0 (bit 24)= 0 for little endian, 1 for big endian (used for srs id and envelope type)
    byte 3 bit 1-3 (bit 25-27)= envelope type (needed to calculate envelope size)
    byte 3 bit 4 (bit 28)= empty geometry flag
    """
    envelope_type = (blob[3] & 14) >> 1
    empty = (blob[3] & 16) >> 4
    if empty:
        return None
    envelope_sizes = [0, 32, 48, 48, 64]
    envelope_size = envelope_sizes[envelope_type]
    header_byte_length = 8 + envelope_size
    # everything after the header is the geometry
    envelope = blob[8:header_byte_length]
    if envelope_type != 1:
        logger.error(blob)
        raise TypeError("Envelope type not supported")
    minx = struct.unpack("d", envelope[0:8])[0]
    maxx = struct.unpack("d", envelope[8:16])[0]
    miny = struct.unpack("d", envelope[16:24])[0]
    maxy = struct.unpack("d", envelope[24:32])[0]
    x = (minx + maxx) / 2
    y = (miny + maxy) / 2

    return Point(x, y)


def _convert_to_5070(shapely_geometry: Point) -> Point:
    # convert to web mercator
    if shapely_geometry.is_empty:
        return shapely_geometry
    source_crs = pyproj.CRS("EPSG:4326")
    target_crs = pyproj.CRS("EPSG:5070")
    project = pyproj.Transformer.from_crs(source_crs, target_crs, always_xy=True).transform
    new_geometry = transform(project, shapely_geometry)
    logger.debug(" new geometry: %s", new_geometry)
    logger.debug("old geometry: %s", shapely_geometry)
    return new_geometry


def get_catid_from_point(coords: Dict[str, float]) -> str:
    """
    Retrieves the watershed boundary ID (catid) of the watershed that contains the given point.

    Args:
        coords (dict): A dictionary containing the latitude and longitude coordinates of the point.
            Example: {"lat": 40.7128, "lng": -74.0060}

    Returns:
        int: The watershed boundary ID (catid) of the watershed containing the point.

    Raises:
        IndexError: If no watershed boundary is found for the given point.

    """
    logger.info("Getting catid for %s", coords)
    q = FilePaths.conus_hydrofabric
    point = Point(coords["lng"], coords["lat"])
    point = _convert_to_5070(point)
    with sqlite3.connect(q) as con:
        sql = f"""SELECT DISTINCT d.divide_id, d.geom
                FROM divides d
                JOIN rtree_divides_geom r ON d.fid = r.id
                WHERE r.minx <= {point.x} AND r.maxx >= {point.x}
                AND r.miny <= {point.y} AND r.maxy >= {point.y}"""
        results = con.execute(sql).fetchall()
    if len(results) == 0:
        raise IndexError(f"No watershed boundary found for {coords}")
    if len(results) > 1:
        # check the geometries to see which one contains the point
        for result in results:
            geom = blob_to_geometry(result[1])
            if geom is None:
                continue
            if geom.contains(point):
                return result[0]
    return results[0][0]


def create_rTree_table(table: str, con: sqlite3.Connection) -> None:  # pylint: disable=invalid-name
    """
    Create an rTree table for the specified table.

    Args:
        table (str): The table name.
        con (sqlite3.Connection): The database connection.
    """
    con.execute(
        f'CREATE VIRTUAL TABLE "rtree_{table}_geom" '
        + 'USING rtree("id", "minx", "maxx", "miny", "maxy")'
    )
    con.commit()


def copy_rTree_tables(  # pylint: disable=invalid-name
    table: str, ids: List[str], source_db: sqlite3.Connection, dest_db: sqlite3.Connection
) -> None:
    """
    Copy rTree tables from source database to destination database.
    This contains the spatial index for the specified table.
    Copying it saves us from having to rebuild the index.
    Args:
        table (str): The table name.
        ids (List[str]): The list of IDs.
        source_db (sqlite3.Connection): The source database connection.
        dest_db (sqlite3.Connection): The destination database connection.
    """
    rTree_table = f"rtree_{table}_geom"  # pylint: disable=invalid-name

    create_rTree_table(table, dest_db)

    geom_data = source_db.execute(
        f"SELECT * FROM {rTree_table} WHERE id in ({','.join(ids)})"
    ).fetchall()
    insert_data(dest_db, rTree_table, geom_data)


def insert_data(con: sqlite3.Connection, table: str, contents: List[Tuple]) -> None:
    """
    Insert data into the specified table.

    Args:
        con (sqlite3.Connection): The database connection.
        table (str): The table name.
        contents (List[Tuple]): The data to be inserted.
    """
    if len(contents) == 0:
        return

    logger.debug("Inserting %s", table)
    placeholders = ",".join("?" * len(contents[0]))
    con.executemany(f"INSERT INTO '{table}' VALUES ({placeholders})", contents)
    con.commit()


def update_geopackage_metadata(gpkg: Path, hydrofabric: Path = FilePaths.conus_hydrofabric) -> None:
    """
    Update the contents of the gpkg_contents table in the specified geopackage.
    """
    # table_name, data_type, identifier, description, last_change, min_x, min_y, max_x, max_y, srs_id
    tables = get_feature_tables(hydrofabric)
    con = sqlite3.connect(gpkg)
    for table in tables:
        min_x = con.execute(f"SELECT MIN(minx) FROM rtree_{table}_geom").fetchone()[0]
        min_y = con.execute(f"SELECT MIN(miny) FROM rtree_{table}_geom").fetchone()[0]
        max_x = con.execute(f"SELECT MAX(maxx) FROM rtree_{table}_geom").fetchone()[0]
        max_y = con.execute(f"SELECT MAX(maxy) FROM rtree_{table}_geom").fetchone()[0]
        srs_id = con.execute(
            f"SELECT srs_id FROM gpkg_geometry_columns WHERE table_name = '{table}'"
        ).fetchone()[0]
        sql_command = (
            "INSERT INTO gpkg_contents (table_name, data_type, identifier, description, "
            + f"last_change, min_x, min_y, max_x, max_y, srs_id) VALUES ('{table}', 'features', "
            + f"'{table}', '', datetime('now'), {min_x}, {min_y}, {max_x}, {max_y}, {srs_id})"
        )
        sql_command = sql_command.replace("None", "NULL")
        con.execute(sql_command)
    con.commit()

    # do some gpkg spec updating
    con.execute("PRAGMA application_id = '0x47504B47'")
    con.execute("PRAGMA user_version = 10200")
    con.commit()

    # update the gpkg_ogr_contents table with table_name and number of features
    for table in tables:
        num_features = con.execute(f"SELECT COUNT(*) FROM '{table}'").fetchone()[0]
        con.execute(
            "INSERT INTO gpkg_ogr_contents (table_name, feature_count) "
            + f"VALUES ('{table}', {num_features})"
        )

    con.close()


def subset_table_by_vpu(table: str, vpu: str, hydrofabric: Path, subset_gpkg_name: Path) -> None:
    """
    Subset the specified table from the hydrofabric database by vpuid and save it to the subset
    geopackage.
    vpus can be selected by section or as a whole e.g. 03=03N,03S,03W

    Args:
        table (str): The table name.
        vpu (str): The VPU ID.
            e.g. 01,02,03N,03S,03W,04,05,06,07,08,09,10L,10U,11,12,13,14,15,16,17,18
        hydrofabric (Path): The path to the hydrofabric database.
        subset_gpkg_name (Path): The name of the subset geopackage.
    """
    logger.debug("Subsetting %s in %s", table, subset_gpkg_name)
    source_db = sqlite3.connect(f"file:{hydrofabric}?mode=ro", uri=True)
    dest_db = sqlite3.connect(subset_gpkg_name)

    if vpu == "03":
        vpus = ["03N", "03S", "03W"]
    elif vpu == "10":
        vpus = ["10L", "10U"]
    else:
        vpus = [vpu]

    vpus = [f"'{x}'" for x in vpus]
    # in hf v2.2 every table has a vpuid column so subsetting is much easier
    sql_query = f"SELECT * FROM '{table}' WHERE vpuid IN ({','.join(vpus)})"
    contents = source_db.execute(sql_query).fetchall()

    if table == "network":
        # Look for the network entry that has a toid not in the flowpath or nexus tables
        network_toids = [x[2] for x in contents]
        logger.debug("Network toids: %s", len(network_toids))
        sql = "SELECT id FROM flowpaths"
        flowpath_ids = [x[0] for x in dest_db.execute(sql).fetchall()]
        logger.debug("Flowpath ids: %s", len(flowpath_ids))
        sql = "SELECT id FROM nexus"
        nexus_ids = [x[0] for x in dest_db.execute(sql).fetchall()]
        logger.debug("Nexus ids: %s", len(nexus_ids))
        bad_ids = set(network_toids) - set(flowpath_ids + nexus_ids)
        logger.debug(bad_ids)
        logger.info(
            "Removing %s network entries that are not in flowpaths or nexuses", len(bad_ids)
        )
        # id column is second after fid
        contents = [x for x in contents if x[1] not in bad_ids]

    insert_data(dest_db, table, contents)

    if table in get_feature_tables(hydrofabric):
        fids = [str(x[0]) for x in contents]
        copy_rTree_tables(table, fids, source_db, dest_db)

    dest_db.commit()
    source_db.close()
    dest_db.close()


def subset_table(table: str, ids: List[str], hydrofabric: Path, subset_gpkg_name: Path) -> None:
    """
    Subset the specified table from the hydrofabric database and save it to the subset geopackage.

    Args:
        table (str): The table name.
        ids (List[str]): The list of IDs.
        hydrofabric (str): The path to the hydrofabric database.
        subset_gpkg_name (str): The name of the subset geopackage.
    """
    logger.debug("Subsetting %s in %s", table, subset_gpkg_name)
    source_db = sqlite3.connect(f"file:{hydrofabric}?mode=ro", uri=True)
    dest_db = sqlite3.connect(subset_gpkg_name)

    table_keys = {"divide-attributes": "divide_id", "lakes": "poi_id"}

    if table == "lakes":
        # lakes subset we get from the pois table which was already subset by water body id
        sql_query = "SELECT poi_id FROM 'pois'"
        contents = dest_db.execute(sql_query).fetchall()
        ids = [str(x[0]) for x in contents]

    if table == "divide-attributes":
        # get the divide ids from the divides that have been subset already
        sql_query = "SELECT divide_id FROM 'divides'"
        contents = dest_db.execute(sql_query).fetchall()
        ids = [str(x[0]) for x in contents]

    if table == "nexus":
        # add the nexuses in the toid column from the flowpaths table
        sql_query = "SELECT toid FROM 'flowpaths'"
        contents = dest_db.execute(sql_query).fetchall()
        new_ids = [str(x[0]) for x in contents]
        ids.extend(new_ids)

    ids = [f"'{x}'" for x in ids]
    key_name = "id"
    if table in table_keys:
        key_name = table_keys[table]
    sql_query = f"SELECT * FROM '{table}' WHERE {key_name} IN ({','.join(ids)})"
    contents = source_db.execute(sql_query).fetchall()

    insert_data(dest_db, table, contents)

    if table in get_feature_tables(hydrofabric):
        fids = [str(x[0]) for x in contents]
        copy_rTree_tables(table, fids, source_db, dest_db)

    dest_db.commit()
    source_db.close()
    dest_db.close()


def get_table_crs_short(gpkg: str | Path, table: str) -> str:
    """
    Gets the CRS of the specified table in the specified geopackage as a short string.
    e.g. EPSG:5070

    Args:
        gpkg (str): The path to the geopackage.
        table (str): The table name.
    """
    with sqlite3.connect(gpkg) as con:
        sql_query = f"""SELECT organization || ':' || organization_coordsys_id
                    FROM gpkg_spatial_ref_sys
                    WHERE srs_id = (
                        SELECT srs_id
                        FROM gpkg_geometry_columns
                        WHERE table_name = '{table}'
                    )"""
        crs = con.execute(sql_query).fetchone()[0]
    return crs


def get_table_crs(gpkg: str, table: str) -> str:
    """
    Get the CRS of the specified table in the specified geopackage.

    Args:
        gpkg (str): The path to the geopackage.
        table (str): The table name.

    Returns:
        str: The CRS of the table.
    """
    con = sqlite3.connect(gpkg)
    sql_query = (
        "SELECT g.definition FROM gpkg_geometry_columns AS c JOIN gpkg_spatial_ref_sys AS g "
        + f"ON c.srs_id = g.srs_id WHERE c.table_name = '{table}'"
    )
    crs = con.execute(sql_query).fetchone()[0]
    con.close()
    return crs


# Input prefixes that mark a gage, e.g. gage-01646500 or USGS-01646500 (the USGS
# monitoring location id format).
GAGE_PREFIXES = ("gage", "gages", "usgs")


def gage_id_from_input(feature: str) -> str | None:
    """gage-<site number> if feature is a prefixed gage ID like gage-01646500 or
    USGS-01646500, otherwise None."""
    prefix, sep, site = feature.strip().replace("_", "-").rpartition("-")
    if sep and prefix.lower() in GAGE_PREFIXES and site.isdigit():
        return f"gage-{site}"
    return None


def get_cat_from_gage_id(
    gage_id: str, gpkg: Path = FilePaths.conus_hydrofabric, patches: Optional[List[dict]] = None
) -> str:
    """
    Get the catchment id associated with a gage id.

    Args:
        gage_id (str): The gage ID.
        gpkg (Path): The hydrofabric to look in.
        patches (List[dict], optional): Hydrofabric edits that may have moved the gage; by
            default the ones saved for the hydrofabric (see hydrofabric_patches).

    Returns:
        str: The catchment id of the watershed containing the gage ID.

    Raises:
        IndexError: If catchment is found for the given gage ID.

    """
    gage_id = "".join([x for x in gage_id if x.isdigit()])

    if len(gage_id) < 8:
        logger.warning("Gages in the hydrofabric are at least 8 digits %s", gage_id)
        old_gage_id = gage_id
        gage_id = f"{int(gage_id):08d}"
        logger.warning("Converted %s to %s", old_gage_id, gage_id)

    moved_to = gage_flowpaths(patches_for(gpkg) if patches is None else patches).get(gage_id)
    if moved_to:
        logger.info("Gage %s was moved to %s by a hydrofabric edit", gage_id, moved_to)
        return moved_to.replace("wb", "cat")

    logger.info("Getting catid for %s, in %s", gage_id, gpkg)

    with sqlite3.connect(gpkg) as con:
        sql_query = f"SELECT id FROM 'flowpath-attributes' WHERE gage = '{gage_id}'"
        result = con.execute(sql_query).fetchall()
        if len(result) == 0:
            logger.critical("Gage ID %s is not associated with any waterbodies", gage_id)
            raise IndexError(f"Could not find a waterbody for gage {gage_id}")
        if len(result) > 1:
            logger.critical("Gage ID %s is associated with multiple waterbodies", gage_id)
            raise IndexError(f"Could not find a unique waterbody for gage {gage_id}")

        wb_id = result[0][0]
        cat_id = wb_id.replace("wb", "cat")

    return cat_id


def get_cat_to_nex_flowpairs(hydrofabric: Path = FilePaths.conus_hydrofabric) -> List[Tuple]:
    """
    Retrieves the from and to IDs from the specified hydrofabric.

    This functions returns a list of tuples containing (catchment ID, nexus ID).
    The true network flows catchment to waterbody to nexus, this bypasses the waterbody and returns
    catchment to nexus.

    Args:
        hydrofabric (Path, optional): The file path to the hydrofabric. Defaults to
            FilePaths.conus_hydrofabric.
    Returns:
        List[tuple]: A list of tuples containing the from and to IDs.
    """
    sql_query = "SELECT divide_id, toid FROM divides"
    try:
        con = sqlite3.connect(str(hydrofabric.absolute()))
        edges = con.execute(sql_query).fetchall()
        con.close()
    except sqlite3.Error as e:
        logger.error("SQLite error: %s", e)
        raise
    unique_edges = list(set(edges))
    return unique_edges


def get_feature_tables(gpkg: Path) -> List[str]:
    """Takes a Path to a geopackage and returns a list of tables containing geometries."""
    sql_query = "SELECT table_name FROM gpkg_contents WHERE data_type='features'"
    with sqlite3.connect(gpkg) as conn:
        tables = conn.execute(sql_query).fetchall()
    tables = [i[0] for i in tables]
    return tables


def get_available_tables(gpkg: Path) -> List[str]:
    """
    Takes a Path to a geopackage and returns a list of non-metadata tables. aka gpd.list_layers()
    """
    sql_query = "SELECT table_name FROM gpkg_contents"
    with sqlite3.connect(gpkg) as conn:
        tables = conn.execute(sql_query).fetchall()
    tables = [i[0] for i in tables]
    return tables


def get_cat_to_nhd_feature_id(gpkg: Path = FilePaths.conus_hydrofabric) -> Dict[str, int]:
    available_tables = get_available_tables(gpkg)
    possible_tables = ["flowpath_edge_list", "network"]

    # get the intersection, less clear than an if else, but allows for more possible_tables
    tables = set(available_tables) & set(possible_tables)
    if len(tables) > 1:
        raise IndexError(f"More than one of the possible tables exists: {possible_tables}")
    if len(tables) == 0:
        raise IndexError(
            f"No source data found for NHD ID in {available_tables}, "
            + f"expected one of {possible_tables}"
        )

    table_name = list(tables)[0]
    sql_query = (
        f"SELECT divide_id, hf_id FROM {table_name} WHERE divide_id IS NOT NULL "
        + "AND hf_id IS NOT NULL ORDER BY hf_hydroseq DESC"
    )

    with sqlite3.connect(gpkg) as conn:
        result: List[Tuple[str, str]] = conn.execute(sql_query).fetchall()

    mapping = {}
    for cat, feature in result:
        # the ids are stored as floats this converts to int to match nwm output
        # numeric ids should be stored as strings.
        # Because of the ORDER BY above, the lowest hf_hydroseq "wins"
        mapping[cat] = int(feature)

    return mapping
