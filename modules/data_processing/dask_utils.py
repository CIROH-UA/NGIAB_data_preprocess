import logging
import os

from dask.distributed import Client
from dask.system import CPU_COUNT

logger = logging.getLogger(__name__)


def _env_positive_int(name, default):
    # Read a positive integer from an environment variable, falling back to the default.
    value = os.environ.get(name)
    if value:
        try:
            parsed = int(value)
            if parsed > 0:
                return parsed
        except ValueError:
            pass
        logger.warning("Invalid %s=%r, ignoring", name, value)
    return default


# Downloading forcings is I/O bound, so by default use a few worker processes
# with many threads each: a quarter of the CPUs as workers (at least one).
# dask.system.CPU_COUNT respects cgroup CPU quotas and affinity, unlike
# multiprocessing.cpu_count(), so containers aren't oversubscribed.
_n_workers = _env_positive_int("NGIAB_DASK_WORKERS", max(1, CPU_COUNT // 4))
_threads_per_worker = _env_positive_int("NGIAB_DASK_THREADS", 16)


# set n_workers from CLI or other code
def set_n_workers(n_workers):
    """Set the number of workers used whenever this package creates a Dask cluster."""
    global _n_workers  # pylint: disable=global-statement
    _n_workers = n_workers


# replace of Client()
def _new_client():
    logger.info(
        "Starting Dask cluster with %d workers, %d threads each", _n_workers, _threads_per_worker
    )
    return Client(n_workers=_n_workers, threads_per_worker=_threads_per_worker)


def shutdown_cluster():
    try:
        client = Client.current()
        client.shutdown()
    except ValueError:
        logger.debug("No cluster found to shutdown")


def no_cluster(func):
    """
    Decorator that ensures the wrapped function runs with no active Dask cluster.

    This decorator attempts to shut down any existing Dask cluster before
    executing the wrapped function. If no cluster is found, it logs a debug message
    and continues execution.

    Parameters:
        func: The function to be executed without a Dask cluster

    Returns:
        wrapper: The wrapped function that will be executed without a Dask cluster
    """

    def wrapper(*args, **kwargs):
        shutdown_cluster()
        result = func(*args, **kwargs)
        return result

    return wrapper


def use_cluster(func):
    """
    Decorator that ensures the wrapped function has access to a Dask cluster.

    If a Dask cluster is already running, it uses the existing one.
    If no cluster is available, it creates a new one before executing the function.
    The cluster remains active after the function completes.

    Parameters:
        func: The function to be executed with a Dask cluster

    Returns:
        wrapper: The wrapped function with access to a Dask cluster
    """

    def wrapper(*args, **kwargs):
        try:
            client = Client.current()  # pylint: disable=unused-variable
        except ValueError:
            client = _new_client()  # noqa
        result = func(*args, **kwargs)
        return result

    return wrapper


def temp_cluster(func):
    """
    Decorator that provides a temporary Dask cluster for the wrapped function.

    If a Dask cluster is already running, it uses the existing one and leaves it running.
    If no cluster exists, it creates a temporary one and shuts it down after
    the function completes.

    Parameters:
        func: The function to be executed with a Dask cluster

    Returns:
        wrapper: The wrapped function with access to a Dask cluster
    """

    def wrapper(*args, **kwargs):
        cluster_was_running = True
        try:
            client = Client.current()
        except ValueError:
            cluster_was_running = False
            client = _new_client()
        result = func(*args, **kwargs)
        if not cluster_was_running:
            client.shutdown()
        return result

    return wrapper
