import argparse
import logging
from datetime import datetime

from data_processing.create_realization import MODEL_REGISTRY

# Constants
DATE_FORMAT = "%Y-%m-%d"  # used for datetime parsing
DATE_FORMAT2 = "%Y-%m-%d %H:%M"  # used for datetime parsing
DATE_FORMAT_HINT = "YYYY-MM-DD"  # printed in help message

logger = logging.getLogger(__name__)

# Single-model flags from before --models existed, mapped to the model chain each one
# used to build. All of them included t-route. Any other --<model> flag that matches a
# MODEL_REGISTRY key is treated as --models <model>.
LEGACY_MODEL_FLAGS = {
    "lstm": ["lstm"],
    "lstm_rust": ["lstm_rust"],
    "dhbv2": ["dhbv2"],
    "dhbv2_daily": ["dhbv2_daily"],
    "summa": ["summa"],
    "snow17": ["sloth", "snow17", "nom", "cfe"],
    "sacsma": ["snow17", "nom", "sac-sma"],
}


def _legacy_flag_models(arg: str) -> list[str] | None:
    """Return the model chain for a legacy --<model> flag, or None if it isn't one."""
    if not arg.startswith("--") or "=" in arg:
        return None
    name = arg[2:]
    for candidate in (name, name.replace("-", "_"), name.replace("_", "-")):
        if candidate in LEGACY_MODEL_FLAGS:
            return LEGACY_MODEL_FLAGS[candidate]
        if candidate in MODEL_REGISTRY:
            return [candidate]
    return None


def _apply_legacy_model_flags(
    parser: argparse.ArgumentParser, args: argparse.Namespace, unknown: list[str]
) -> None:
    """Translate old single-model flags (e.g. --lstm) into --models, with a warning.

    Anything else left unparsed is reported the same way argparse would report it.
    """
    legacy = [(arg, models) for arg in unknown if (models := _legacy_flag_models(arg))]
    leftover = [arg for arg in unknown if not _legacy_flag_models(arg)]
    if leftover:
        parser.error(f"unrecognized arguments: {' '.join(leftover)}")
    if not legacy:
        return

    flags = " ".join(arg for arg, _ in legacy)
    if args.models:
        parser.error(f"{flags} cannot be combined with --models; use --models only")
    if len(legacy) > 1:
        parser.error(
            f"only one model flag can be used at a time, got {flags}; use --models instead"
        )

    arg, models = legacy[0]
    args.models = models
    logger.warning(
        "%s is deprecated and will be removed in a future release; treating it as --models %s",
        arg,
        " ".join(models),
    )


def parse_arguments() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Subsetting hydrofabrics, forcing generation, and realization creation"
    )
    group = parser.add_mutually_exclusive_group(required=False)

    parser.add_argument(
        "--output_root",
        type=str,
        help="Path to new default directory where outputs in the future will be stored",
    )

    group.add_argument(
        "-i",
        "--input_feature",
        "--input_file",
        type=str,
        help=(
            "ID of feature to subset, providing a prefix will automatically convert to catid, \n"
            + "e.g. cat-5173 or gage-01646500 or USGS-01646500 or wb-1234"
        ),
    )
    group.add_argument(
        "--vpu",
        type=str,
        help="The VPU to subset, e.g. 01",
        choices=[
            "01",
            "02",
            "03",
            "03N",
            "03S",
            "03W",
            "04",
            "05",
            "06",
            "07",
            "08",
            "09",
            "10",
            "10L",
            "10U",
            "11",
            "12",
            "13",
            "14",
            "15",
            "16",
            "17",
            "18",
        ],
    )

    parser.add_argument(
        "-l",
        "--latlon",
        action="store_true",
        help="Use lat lon instead of catid, expects \
            comma separated via the cli \n e.g. python -m ngiab_data_cli -i 54.33,-69.4 -l -s",
    )
    parser.add_argument(
        "-g",
        "--gage",
        action="store_true",
        help=(
            "Use gage ID instead of catid, expects a single gage ID via the cli \n "
            + "e.g. python -m ngiab_data_cli -i 01646500 -g -s"
        ),
    )
    parser.add_argument(
        "-s",
        "--subset",
        action="store_true",
        help="Subset the hydrofabric to the given feature",
    )
    parser.add_argument(
        "-f",
        "--forcings",
        action="store_true",
        help="Generate forcings for the given feature",
    )
    parser.add_argument(
        "-r",
        "--realization",
        action="store_true",
        help="Create a realization for the given feature",
    )
    parser.add_argument(
        "--start_date",
        "--start",
        type=lambda s: (
            datetime.strptime(s, DATE_FORMAT)
            if len(s) == 10
            else datetime.strptime(s, DATE_FORMAT2)
        ),
        help=f"Start date for forcings/realization (format {DATE_FORMAT_HINT})",
    )
    parser.add_argument(
        "--end_date",
        "--end",
        type=lambda s: (
            datetime.strptime(s, DATE_FORMAT)
            if len(s) == 10
            else datetime.strptime(s, DATE_FORMAT2)
        ),
        help=f"End date for forcings/realization (format {DATE_FORMAT_HINT})",
    )
    parser.add_argument(
        "-o",
        "--output_name",
        type=str,
        help=(
            "Custom data output folder name in lieu of the default, which is the ID of the "
            + "input feature"
        ),
    )
    parser.add_argument(
        "-D",
        "--debug",
        action="store_true",
        help="enable debug logging",
    )

    parser.add_argument(
        "--models",
        type=str,
        nargs="+",
        help=(
            "List of models to couple together in the order of execution, e.g. "
            + "--models sloth nom cfe"
        ),
        choices=list(MODEL_REGISTRY.keys()),
    )

    parser.add_argument(
        "--no-routing",
        "--no_routing",
        dest="routing",
        action="store_false",
        help=(
            "disable t-route. The t-route config is still generated and the realization's "
            + '"routing" key is written as "no_routing"; rename it back to re-enable routing'
        ),
    )
    # routing used to be opt-in with --routing; it's now the default, so accept and ignore it
    parser.add_argument(
        "--routing", dest="routing_flag", action="store_true", help=argparse.SUPPRESS
    )

    parser.add_argument(
        "--nwm_gw",
        action="store_true",
        help="use NWM retrospective output groundwater level for CFE initial gw state",
    )
    parser.add_argument(
        "--run", action="store_true", help="Automatically run Next Gen against the output folder"
    )
    parser.add_argument(
        "--validate", action="store_true", help="Run every missing step required to run ngiab"
    )
    parser.add_argument(
        "--eval", action="store_true", help="Evaluate performance of the model after running"
    )
    parser.add_argument(
        "--vis", "--visualise", action="store_true", help="Visualize the model output"
    )
    parser.add_argument(
        "--source",
        type=str,
        help="source of the data",
        choices=["aorc", "nwm"],
        default="nwm",
    )
    parser.add_argument(
        "--precip_max_gap",
        type=int,
        default=6,
        help="Most missing time steps in a row to interpolate precipitation across; longer gaps are set to zero (default: 6)",
    )
    parser.add_argument(
        "--subset_type",
        type=str,
        help=(
            "By nexus: get everything flowing into the downstream nexus of the selected "
            + "catchment. By catchment: get everything flowing into the selected catchment."
        ),
        choices=["nexus", "catchment"],
        default="nexus",
    )
    parser.add_argument(
        "-a",
        "--all",
        action="store_true",
        help="Run all operations: subset, forcings, realization, and run Next Gen",
    )
    parser.add_argument(
        "--dask-workers",
        type=int,
        default=None,
        help="Number of Dask workers for forcings/data processing (default: auto)",
    )

    args, unknown = parser.parse_known_args()
    _apply_legacy_model_flags(parser, args, unknown)

    if args.routing_flag:
        if not args.routing:
            parser.error("--routing and --no-routing cannot be used together")
        logger.warning("--routing is no longer needed, routing is on by default")
    del args.routing_flag

    if args.all:
        args.subset = True
        args.forcings = True
        args.realization = True
        args.run = True

    if args.vis:
        args.eval = True

    if args.run:
        args.validate = True

    return args
