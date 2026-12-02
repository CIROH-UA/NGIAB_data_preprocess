import gzip
import json
import os
import shutil
import sqlite3
import sys
import tarfile
import warnings
from time import sleep

import boto3
import botocore
import psutil
import requests
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError
from data_processing.file_paths import FilePaths
from data_processing.gpkg_utils import verify_indices
from data_processing.hydrofabric_patches import (
    archive_patch_log,
    changed_edit_ids,
    load_patch_log,
)
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TransferSpeedColumn,
)
from rich.prompt import Prompt
from tqdm import TqdmExperimentalWarning

warnings.filterwarnings("ignore", category=TqdmExperimentalWarning)

console = Console()
S3_BUCKET = "communityhydrofabric"
S3_KEY = "hydrofabrics/community/conus_nextgen.tar.gz"
S3_REGION = "us-east-1"
HYDROFABRIC_URL = f"https://{S3_BUCKET}.s3.{S3_REGION}.amazonaws.com/{S3_KEY}"


def _decompress_gzip_tar(file_path, output_dir):
    console.print("Decompressing Hydrofabric...", style="bold green")
    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        TimeElapsedColumn(),
    )
    task = progress.add_task("Decompressing", total=1)
    with progress:
        with gzip.open(file_path, "rb") as f_in:
            with tarfile.open(fileobj=f_in) as tar:  # type: ignore
                # Extract all contents
                for member in tar:
                    tar.extract(member, path=output_dir)
                    progress.update(task, advance=1 / len(tar.getmembers()))


def download_from_s3(save_path, bucket=S3_BUCKET, key=S3_KEY, region=S3_REGION):
    """Download file from S3 with optimal multipart configuration"""
    if not os.path.exists(os.path.dirname(save_path)):
        os.makedirs(os.path.dirname(save_path))

    # Check if file already exists
    if os.path.exists(save_path):
        console.print(f"File already exists: {save_path}", style="bold yellow")
        os.remove(save_path)

    client_config = botocore.config.Config(max_pool_connections=75)  # type: ignore
    # Initialize S3 client
    s3_client = boto3.client(
        "s3",
        aws_access_key_id="",
        aws_secret_access_key="",
        region_name=region,
        config=client_config,
    )
    # Disable request signing for public buckets
    s3_client._request_signer.sign = lambda *args, **kwargs: None  # pylint: disable=protected-access

    # Get object size
    try:
        response = s3_client.head_object(Bucket=bucket, Key=key)
        total_size = int(response.get("ContentLength", 0))
    except ClientError as e:
        console.print(f"Error getting object info: {e}", style="bold red")
        return False

    # Configure transfer settings for maximum speed
    # Use more CPU cores for parallel processing
    cpu_count = os.cpu_count() or 8
    max_threads = cpu_count * 4

    # Optimize chunk size based on file size and available memory
    memory = psutil.virtual_memory()
    available_mem_mb = memory.available / (1024 * 1024)

    # Calculate optimal chunk size (min 8MB, max 100MB)
    # Larger files get larger chunks for better throughput
    optimal_chunk_mb = min(max(8, total_size / (50 * 1024 * 1024)), 100)
    # Ensure we don't use too much memory
    optimal_chunk_mb = min(optimal_chunk_mb, available_mem_mb / (max_threads * 2))

    # Create transfer config
    config = TransferConfig(
        # multipart_threshold=8 * 1024 * 1024,  # 8MB
        max_concurrency=max_threads,
        multipart_chunksize=int(optimal_chunk_mb * 1024 * 1024),
        use_threads=True,
    )

    try:
        dl_progress = Progress(BarColumn(), DownloadColumn(), TransferSpeedColumn())
        # Download file using optimized transfer config
        with dl_progress:
            task = dl_progress.add_task("Downloading...", total=total_size)
            s3_client.download_file(
                Bucket=bucket,
                Key=key,
                Filename=save_path,
                Config=config,
                Callback=lambda bytes_downloaded: dl_progress.update(
                    task, advance=bytes_downloaded
                ),
            )
        return True
    except Exception as e:
        console.print(f"Error downloading file: {e}", style="bold red")
        return False


def _get_headers(url: str = HYDROFABRIC_URL):
    # for versioning
    # Useful Headers: { 'Last-Modified': 'Wed, 20 Nov 2024 18:45:59 GMT',
    # 'ETag': '"cc1452838886a7ab3065a61073fa991b-207"'}
    try:
        response = requests.head(url, timeout=10)
    except requests.exceptions.ConnectionError:
        return 500, {}
    return response.status_code, response.headers


def _confirm_edits_survive_update(new_gpkg) -> bool:
    """Whether to install a new version of the hydrofabric, given the edits
    saved for the current one (hydrofabric_patches). If the new version
    changes the flowpaths or gages they refer to, they'd no longer mean the
    same thing: ask, and if the update goes ahead, set them aside in a dated
    file so they can be recovered."""
    patches = load_patch_log()
    if not patches:
        return True
    changes = changed_edit_ids(FilePaths.conus_hydrofabric, new_gpkg, patches)
    if not changes:
        console.print(
            f"Your {len(patches)} hydrofabric edit(s) still apply to the new version.",
            style="bold green",
        )
        return True

    console.print(
        f"The new hydrofabric changes features your {len(patches)} saved edit(s) refer to:",
        style="bold yellow",
    )
    for line in changes[:20]:
        console.print(f"  {line}", style="yellow")
    if len(changes) > 20:
        console.print(f"  ...and {len(changes) - 20} more", style="yellow")
    console.print(
        "Updating will discard your edits (a dated copy is kept so they can be recovered).",
        style="bold yellow",
    )
    response = Prompt.ask("Update the hydrofabric anyway?", default="n", choices=["y", "n"])
    if response != "y":
        return False
    archive = archive_patch_log()
    console.print(f"Your edits were moved to {archive} and no longer apply.", style="bold yellow")
    return True


def _download_and_update_hf() -> bool:
    """Download the latest hydrofabric and install it, unless the user keeps
    the current one to keep their edits. Returns whether it was installed."""
    tarball = FilePaths.conus_hydrofabric.with_suffix(".tar.gz")
    download_from_s3(
        tarball,
        bucket="communityhydrofabric",
        key="hydrofabrics/community/conus_nextgen.tar.gz",
    )

    # Unpack beside the current copy, so it can be compared and kept.
    staging = FilePaths.hydrofabric_dir / "update"
    shutil.rmtree(staging, ignore_errors=True)
    try:
        _decompress_gzip_tar(tarball, staging)
        new_gpkg = staging / FilePaths.conus_hydrofabric.name
        if not _confirm_edits_survive_update(new_gpkg):
            console.print(
                "Keeping the current hydrofabric. To stop being asked to update, create an "
                + f"empty file called {FilePaths.no_update_hf.resolve()}",
                style="bold yellow",
            )
            return False
        if FilePaths.conus_hydrofabric.is_file():
            console.print(
                f"Replacing {FilePaths.conus_hydrofabric} with the latest version.",
                style="bold yellow",
            )
        new_gpkg.replace(FilePaths.conus_hydrofabric)
    finally:
        shutil.rmtree(staging, ignore_errors=True)

    if FilePaths.hydrofabric_graph.is_file():
        console.print(
            f"Hydrofabric graph already exists at {FilePaths.hydrofabric_graph}, removing it to "
            + "download the latest version.",
            style="bold yellow",
        )
        FilePaths.hydrofabric_graph.unlink()

    download_from_s3(
        FilePaths.hydrofabric_graph,
        bucket="communityhydrofabric",
        key="hydrofabrics/community/conus_igraph_network.gpickle",
    )

    status, headers = _get_headers()

    if status == 200:
        # write headers to a file
        with open(FilePaths.hydrofabric_download_log, "w", encoding="utf-8") as f:
            json.dump(dict(headers), f)
    return True


def validate_hydrofabric():
    if not FilePaths.conus_hydrofabric.is_file():
        response = Prompt.ask(
            "Hydrofabric files are missing. Would you like to download them now?",
            default="y",
            choices=["y", "n"],
        )
        if response == "y":
            _download_and_update_hf()
        else:
            console.print("Exiting...", style="bold red")
            sys.exit()

    if FilePaths.no_update_hf.exists():
        # skip the updates
        return

    if not FilePaths.hydrofabric_download_log.is_file():
        response = Prompt.ask(
            "Hydrofabric version information unavailable, Would you like to fetch the updated "
            + "version?",
            default="y",
            choices=["y", "n"],
        )
        if response == "y":
            _download_and_update_hf()
        else:
            console.print("Continuing... ", style="bold yellow")
            console.print(
                "To disable this warning, create an empty file called "
                + f"{FilePaths.no_update_hf.resolve()}",
                style="bold yellow",
            )
            sleep(2)
            return

    with open(FilePaths.hydrofabric_download_log, "r", encoding="utf-8") as f:
        content = f.read()
        headers = json.loads(content)

    status, latest_headers = _get_headers()

    if status != 200:
        console.print(
            "Unable to contact servers, proceeding without updating hydrofabric", style="bold red"
        )
        sleep(2)

    if headers.get("ETag", "") != latest_headers.get("ETag", ""):
        console.print("Local and remote Hydrofabric Differ", style="bold yellow")
        console.print(
            f"Local last updated at {headers.get('Last-Modified', 'NA')}, remote last updated at "
            + f"{latest_headers.get('Last-Modified', 'NA')}",
            style="bold yellow",
        )
        response = Prompt.ask(
            "Would you like to fetch the updated version?",
            default="y",
            choices=["y", "n"],
        )
        if response == "y":
            _download_and_update_hf()
        else:
            console.print("Continuing... ", style="bold yellow")
            console.print(
                "To disable this warning, create an empty file called "
                + f"{FilePaths.no_update_hf.resolve()}",
                style="bold yellow",
            )
            sleep(2)
            return

    # moved this from gpkg_utils to here to avoid potential nested rich live displays
    if FilePaths.conus_hydrofabric.is_file():
        valid_hf = False
        while not valid_hf:
            try:
                verify_indices()
                valid_hf = True
            except sqlite3.DatabaseError:
                console.print(
                    f"Hydrofabric {FilePaths.conus_hydrofabric} is corrupted. Redownloading...",
                    style="red",
                )
                if not _download_and_update_hf():
                    console.print("Can't continue with a corrupt hydrofabric.", style="bold red")
                    sys.exit(1)


def validate_output_dir():
    if not FilePaths.config_file.is_file():
        response = Prompt.ask(
            "Output directory is not set. Would you like to use the default? "
            + "~/ngiab_preprocess_output/",
            default="y",
            choices=["y", "n"],
        )
        if response.lower() == "n":
            response = Prompt.ask("Enter the path to the working directory")
        if response == "" or response.lower() == "y":
            response = "~/ngiab_preprocess_output/"
        FilePaths.set_working_dir(response)  # type: ignore


def validate_all():
    validate_hydrofabric()
    validate_output_dir()


if __name__ == "__main__":
    validate_all()
