import logging
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import Union

import geopandas as gpd
import numpy as np
import xarray as xr
from dask.distributed import Client, progress, wait
from data_processing.dask_utils import no_cluster, temp_cluster
from distributed import Future

logger = logging.getLogger(__name__)

# known ngen variable names
# https://github.com/CIROH-UA/ngen/blob/4fb5bb68dc397298bca470dfec94db2c1dcb42fe/include/forcing/AorcForcing.hpp#L77


def validate_dataset_format(dataset: xr.Dataset) -> None:
    """
    Validate the format of the dataset.

    Parameters
    ----------
    dataset : xr.Dataset
        Dataset to be validated.

    Raises
    ------
    ValueError
        If the dataset is not in the correct format.
    """
    if "time" not in dataset.coords:
        raise ValueError("Dataset must have a 'time' coordinate")
    if not np.issubdtype(dataset.time.dtype, np.datetime64):
        raise ValueError("Time coordinate must be a numpy datetime64 type")
    if "x" not in dataset.coords:
        raise ValueError("Dataset must have an 'x' coordinate")
    if "y" not in dataset.coords:
        raise ValueError("Dataset must have a 'y' coordinate")
    if "crs" not in dataset.attrs:
        raise ValueError("Dataset must have a 'crs' attribute")
    if "name" not in dataset.attrs:
        raise ValueError("Dataset must have a name attribute to identify it")


def validate_time_range(dataset: xr.Dataset, start_time: str, end_time: str) -> tuple[str, str]:
    """
    Ensure that all selected times are in the passed dataset.

    Parameters
    ----------
    dataset : xr.Dataset
        Dataset with a time coordinate.
    start_time : str
        Desired start time in YYYY/MM/DD HH:MM:SS format.
    end_time : str
        Desired end time in YYYY/MM/DD HH:MM:SS format.

    Returns
    -------
    str
        start_time, or if not available, earliest available timestep in dataset.
    str
        end_time, or if not available, latest available timestep in dataset.
    """
    end_time_in_dataset = dataset.time.isel(time=-1).values
    start_time_in_dataset = dataset.time.isel(time=0).values
    if np.datetime64(start_time) < start_time_in_dataset:
        logger.warning(
            "provided start %s is before the start of the dataset %s, selecting from %s",
            start_time,
            start_time_in_dataset,
            start_time_in_dataset,
        )
        start_time = start_time_in_dataset
    if np.datetime64(end_time) > end_time_in_dataset:
        logger.warning(
            "provided end %s is after the end of the dataset %s, selecting until %s",
            end_time,
            end_time_in_dataset,
            end_time_in_dataset,
        )
        end_time = end_time_in_dataset
    return start_time, end_time


def clip_dataset_to_zarr_bounds(
    dataset: xr.Dataset,
    bounds: tuple[float, float, float, float] | np.ndarray[tuple[int], np.dtype[np.float64]],
    start_time: str,
    end_time: str,
) -> xr.Dataset:
    """
    Clip the dataset to zarr chunk boundaries which fit the specified geographical bounds.
    Useful for reducing rechunking and dask operations while downloading to improve performance.

    Parameters
    ----------
    dataset : xr.Dataset
        Dataset to be clipped.
    bounds : tuple[float, float, float, float] | np.ndarray[tuple[int], np.dtype[np.float64]]
        Corners of bounding box. bounds[0] is x_min, bounds[1] is y_min,
        bounds[2] is x_max, bounds[3] is y_max.
    start_time : str
        Desired start time in YYYY/MM/DD HH:MM:SS format.
    end_time : str
        Desired end time in YYYY/MM/DD HH:MM:SS format.

    Returns
    -------
    xr.Dataset
        Clipped dataset.
    """
    # check time range here in case just this function is imported and not the whole module
    start_time, end_time = validate_time_range(dataset, start_time, end_time)
    sampletime = dataset.time.values[:2]
    intervaltime = sampletime[1] - sampletime[0]
    samplex = dataset.x.values[:2]
    intervalx = samplex[1] - samplex[0]
    sampley = dataset.y.values[:2]
    intervaly = sampley[1] - sampley[0]
    geographic_bounds = dataset.sel(
        x=slice(bounds[0], bounds[2]),
        y=slice(bounds[1], bounds[3]),
        time=slice(start_time, end_time),
    )
    time_chunks = geographic_bounds.chunks["time"]
    x_chunks = geographic_bounds.chunks["x"]
    y_chunks = geographic_bounds.chunks["y"]
    # Take the chunk size from the unclipped dataset: for a small selection the clipped chunks
    # can all be partial, so their max isn't the store's real chunk size.
    time_max = max(dataset.chunks["time"])
    x_max = max(dataset.chunks["x"])
    y_max = max(dataset.chunks["y"])
    original_starttime = geographic_bounds.time.values[0]
    chunk_bounds = dataset.sel(
        x=slice(bounds[0] - ((x_max - x_chunks[0]) * intervalx), bounds[2]),
        y=slice(bounds[1] - ((y_max - y_chunks[0]) * intervaly), bounds[3]),
        time=slice(original_starttime - ((time_max - time_chunks[0]) * intervaltime), end_time),
    )
    logger.info(
        f"Selected time range and clipped to bounds. x_chunks: {x_chunks}, y_chunks: {y_chunks}"
    )
    return chunk_bounds


def clip_dataset_to_bounds(
    dataset: xr.Dataset,
    bounds: tuple[float, float, float, float] | np.ndarray[tuple[int], np.dtype[np.float64]],
    start_time: str,
    end_time: str,
) -> xr.Dataset:
    """
    Clip the dataset to specified geographical bounds.

    Parameters
    ----------
    dataset : xr.Dataset
        Dataset to be clipped.
    bounds : tuple[float, float, float, float] | np.ndarray[tuple[int], np.dtype[np.float64]]
        Corners of bounding box. bounds[0] is x_min, bounds[1] is y_min,
        bounds[2] is x_max, bounds[3] is y_max.
    start_time : str
        Desired start time in YYYY/MM/DD HH:MM:SS format.
    end_time : str
        Desired end time in YYYY/MM/DD HH:MM:SS format.

    Returns
    -------
    xr.Dataset
        Clipped dataset.
    """
    # check time range here in case just this function is imported and not the whole module
    start_time, end_time = validate_time_range(dataset, start_time, end_time)
    samplex = dataset.x.values[:2]
    intervalx = samplex[1] - samplex[0]
    sampley = dataset.y.values[:2]
    intervaly = sampley[1] - sampley[0]
    dataset = dataset.sel(
        x=slice(bounds[0] - intervalx, bounds[2] + intervalx),
        y=slice(bounds[1] - intervaly, bounds[3] + intervaly),
        time=slice(start_time, end_time),
    )
    logger.info("Selected time range and clipped to bounds")
    return dataset


@temp_cluster
def save_dataset(
    ds_to_save: xr.Dataset,
    target_path: Path,
):
    """
    Helper function to compute and save an xarray.Dataset (specifically, the raw
    forcing data) to a Zarr archive.
    Uses a temporary file and rename for atomicity.
    """
    if not target_path.parent.exists():
        target_path.parent.mkdir(parents=True, exist_ok=True)

    temp_file_path = target_path.with_suffix(".saving.zarr")
    if temp_file_path.exists():
        shutil.rmtree(temp_file_path)

    for var in ds_to_save.data_vars:
        chunks = [max(chunk_lens) for chunk_lens in ds_to_save[var].chunks]
        ds_to_save[var] = ds_to_save[var].chunk(chunks)

    client = Client.current()
    future: Future = client.compute(ds_to_save.to_zarr(temp_file_path, compute=False))  # type: ignore
    logger.debug(
        "Zarr write task submitted to Dask. Waiting for completion to %s...", temp_file_path
    )
    logger.info("For more detailed progress, see the Dask dashboard http://localhost:8787/status")
    progress(future)
    wait(future)
    try:
        # wait()/progress() return even if the task failed; result() re-raises the error so a
        # partially written store is never promoted to the cache.
        future.result()
    except Exception:
        logger.error("Failed to write %s; discarding the partial store", temp_file_path)
        shutil.rmtree(temp_file_path, ignore_errors=True)
        raise
    if target_path.exists():
        shutil.rmtree(target_path)
    temp_file_path.rename(target_path)
    logger.info("Successfully saved data to: %s", target_path)


@no_cluster
def save_to_cache(stores: xr.Dataset, cached_zarr_path: Path) -> xr.Dataset:
    """
    Compute the store and save it to a cached Zarr archive. This is not required but will save time
    and bandwidth.
    """
    logger.debug("Processing dataset for caching. Final cache target: %s", cached_zarr_path)

    # lasily cast all numbers to f32
    for name, var in stores.data_vars.items():
        if np.issubdtype(var.dtype, np.number):
            stores[name] = var.astype("float32", casting="same_kind")

    # save dataset locally before manipulating it
    save_dataset(stores, cached_zarr_path)

    stores = xr.open_mfdataset(cached_zarr_path, parallel=True, engine="zarr")
    return stores


def check_local_cache(
    cached_zarr_path: Path,
    start_time: str,
    end_time: str,
    gdf: gpd.GeoDataFrame,
    remote_dataset: xr.Dataset,
) -> Union[xr.Dataset, None]:
    merged_data = None

    if not os.path.exists(cached_zarr_path):
        logger.info("No cache found")
        return

    logger.info("Found cached zarr archive")
    # open the cached file and check that the time range is correct
    try:
        cached_data = xr.open_mfdataset(cached_zarr_path, parallel=True, engine="zarr")
    except:  # noqa
        logger.info("Cache produced with outdated backend, redownloading")
        return

    if "name" not in cached_data.attrs or "name" not in remote_dataset.attrs:
        logger.warning("No name attribute found to compare datasets")
        return
    if cached_data.name != remote_dataset.name:
        logger.warning("Cached data from different source, .name attr doesn't match")
        return

    range_in_cache = cached_data.time[0].values <= np.datetime64(start_time) and cached_data.time[
        -1
    ].values >= np.datetime64(end_time)

    if not range_in_cache:
        # the cache does not contain the desired time range
        logger.warning("Requested time range not in cache")
        return

    cached_vars = cached_data.data_vars.keys()
    forcing_vars = remote_dataset.data_vars.keys()
    # replace rainrate with precip
    missing_vars = set(forcing_vars) - set(cached_vars)
    if len(missing_vars) > 0:
        logger.warning("Missing forcing vars in cache: %s", missing_vars)
        return

    if range_in_cache:
        logger.info("Time range is within cached data")
        logger.debug("Opened cached zarr archive: [%s]", cached_zarr_path)
        merged_data = clip_dataset_to_bounds(cached_data, gdf.total_bounds, start_time, end_time)
        logger.debug("Clipped stores")

    return merged_data


def save_and_clip_dataset(
    dataset: xr.Dataset,
    gdf: gpd.GeoDataFrame,
    start_time: datetime,
    end_time: datetime,
    cache_location: Path,
) -> xr.Dataset:
    """convenience function clip the remote dataset, and either load from cache or save to cache if
    it's not present"""
    gdf = gdf.to_crs(dataset.crs)

    cached_data = check_local_cache(
        cache_location,
        start_time,  # type: ignore
        end_time,  # type: ignore
        gdf,
        dataset,
    )

    if not cached_data:
        clipped_data = clip_dataset_to_zarr_bounds(
            dataset,
            gdf.total_bounds,
            start_time,  # type: ignore
            end_time,  # type: ignore
        )
        cached_data = save_to_cache(clipped_data, cache_location)

        cached_data = clip_dataset_to_bounds(
            cached_data,
            gdf.total_bounds,
            start_time,  # type: ignore
            end_time,  # type: ignore
        )

    return cached_data
