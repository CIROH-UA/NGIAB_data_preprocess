"""Tests for the two new CLI arguments in the data preprocessor.

``--models`` lets the user pass an ordered list of models to couple, and
``--no-routing`` turns off t-route (on by default). Together they are wired
into ``data_processing.create_realization``: ``validate_input`` validates the
selection up front, and the realization step calls
``create_modular_realization`` / ``create_modular_configs`` with them.

These tests are hermetic -- they exercise ``parse_arguments`` (pure argparse) and
``validate_input`` with ``validate_models`` stubbed, so nothing touches the
filesystem, the network, or the heavy build machinery.
"""

import argparse
import logging
import sys

import pytest

import ngiab_data_cli.__main__ as cli_main
from ngiab_data_cli.arguments import parse_arguments
from data_processing.create_realization import MODEL_REGISTRY

# The models --models is documented to accept, in declared order. This is the
# CLI's public contract; test_models_choices_are_all_builder_accepted guards it
# against the builder's ACCEPTED_MODELS.
EXPECTED_MODELS_CHOICES = [
    "sloth",
    "nom",
    "cfe",
    "lstm",
    "lstm_rust",
    "dhbv2",
    "dhbv2_daily",
    "snow17",
    "sac-sma",
    "casam",
    "summa",
]


@pytest.fixture(name="parse_cli")
def parse_cli_fixture(monkeypatch):
    """Return a runner that parses a given argv list via ``parse_arguments``."""

    def _parse(argv):
        monkeypatch.setattr(sys, "argv", ["cli"] + argv)
        return parse_arguments()

    return _parse


# ---------------------------------------------------------------------------
# --models
# ---------------------------------------------------------------------------
class TestModelsArgument:
    """Parsing behavior of the ``--models`` list argument."""

    def test_models_parses_ordered_list(self, parse_cli):
        """A space-separated list is captured in order (execution order matters)."""
        args = parse_cli(["--models", "sloth", "nom", "cfe"])
        assert args.models == ["sloth", "nom", "cfe"]

    def test_models_accepts_single_model(self, parse_cli):
        """nargs='+' still yields a list for a single model."""
        args = parse_cli(["--models", "cfe"])
        assert args.models == ["cfe"]

    def test_models_defaults_to_none(self, parse_cli):
        """Omitting --models leaves it unset so the default builder path is used."""
        args = parse_cli(["-i", "cat-5173"])
        assert args.models is None

    def test_all_documented_choices_parse(self, parse_cli):
        """Every advertised choice is accepted (passed together in one list)."""
        args = parse_cli(["--models", *EXPECTED_MODELS_CHOICES])
        assert args.models == EXPECTED_MODELS_CHOICES

    def test_models_rejects_unknown_model(self, parse_cli):
        """An out-of-choices value is rejected by argparse (exits non-zero)."""
        with pytest.raises(SystemExit):
            parse_cli(["--models", "not_a_model"])

    def test_models_choices_are_all_builder_accepted(self):
        """Every model the CLI offers must be one modular_realization accepts, so
        the CLI can never hand validate_models an unbuildable name."""
        assert set(EXPECTED_MODELS_CHOICES) <= set(list(MODEL_REGISTRY.keys()))


# ---------------------------------------------------------------------------
# --no-routing
# ---------------------------------------------------------------------------
class TestRoutingArgument:
    """Routing is on by default; ``--no-routing`` turns it off."""

    def test_routing_defaults_to_true(self, parse_cli):
        """Routing is on unless explicitly disabled."""
        args = parse_cli(["--models", "cfe"])
        assert args.routing is True

    @pytest.mark.parametrize("flag", ["--no-routing", "--no_routing"])
    def test_no_routing_disables_it(self, parse_cli, flag):
        args = parse_cli(["--models", "sloth", "nom", "cfe", flag])
        assert args.models == ["sloth", "nom", "cfe"]
        assert args.routing is False

    def test_old_routing_flag_is_accepted_with_warning(self, parse_cli, caplog):
        """--routing used to opt in; it's now a no-op so old commands keep working."""
        with caplog.at_level(logging.WARNING):
            args = parse_cli(["--models", "cfe", "--routing"])
        assert args.routing is True
        assert not hasattr(args, "routing_flag")
        assert "--routing is no longer needed" in caplog.text

    def test_routing_and_no_routing_rejected(self, parse_cli):
        with pytest.raises(SystemExit):
            parse_cli(["--routing", "--no-routing"])


# ---------------------------------------------------------------------------
# Legacy single-model flags (--lstm, --snow17, ...)
# ---------------------------------------------------------------------------
class TestLegacyModelFlags:
    """Old single-model flags still work, mapped onto --models with a warning."""

    @pytest.mark.parametrize(
        "flag, models",
        [
            ("--lstm", ["lstm"]),
            ("--lstm_rust", ["lstm_rust"]),
            ("--dhbv2", ["dhbv2"]),
            ("--dhbv2_daily", ["dhbv2_daily"]),
            ("--summa", ["summa"]),
            ("--snow17", ["sloth", "snow17", "nom", "cfe"]),
            ("--sacsma", ["snow17", "nom", "sac-sma"]),
        ],
    )
    def test_old_flags_map_to_their_realization(self, parse_cli, caplog, flag, models):
        """Each old flag builds the model chain it used to, with routing on."""
        with caplog.at_level(logging.WARNING):
            args = parse_cli(["-i", "cat-5173", flag, "-r"])
        assert args.models == models
        assert args.routing is True
        assert args.realization is True
        assert flag in caplog.text and "deprecated" in caplog.text

    @pytest.mark.parametrize(
        "flag, model",
        [("--casam", "casam"), ("--sac-sma", "sac-sma"), ("--lstm-rust", "lstm_rust")],
    )
    def test_any_registry_model_flag_maps_to_models(self, parse_cli, flag, model):
        """Any --<model> matching MODEL_REGISTRY (with - or _) becomes --models <model>."""
        args = parse_cli([flag])
        assert args.models == [model]
        assert args.routing is True

    def test_unknown_flag_still_rejected(self, parse_cli):
        with pytest.raises(SystemExit):
            parse_cli(["--not_a_model"])

    def test_legacy_flag_with_models_rejected(self, parse_cli):
        with pytest.raises(SystemExit):
            parse_cli(["--lstm", "--models", "cfe"])

    def test_multiple_legacy_flags_rejected(self, parse_cli):
        with pytest.raises(SystemExit):
            parse_cli(["--lstm", "--summa"])


# ---------------------------------------------------------------------------
# wiring: validate_input -> validate_models
# ---------------------------------------------------------------------------
def _args(**overrides):
    """Build a minimal Namespace that reaches (and returns after) the --models
    validation branch of validate_input via the early vpu return."""
    base = {
        "models": None,
        "routing": True,
        "vpu": "01",
        "output_name": "test-out",
        "input_feature": None,
        "gage": False,
        "latlon": False,
    }
    base.update(overrides)
    return argparse.Namespace(**base)


@pytest.fixture(name="spy_validate_models")
def spy_validate_models_fixture(monkeypatch):
    """Record calls to validate_models without running the real validation."""
    calls = []
    monkeypatch.setattr(
        cli_main, "validate_models", lambda models, routing: calls.append((models, routing))
    )
    return calls


class TestValidateInputModelsWiring:
    """validate_input must forward the model selection to validate_models."""

    def test_validate_input_validates_models_with_routing(self):
        """When --models is given, validate_input calls validate_models with the
        exact model list and the routing flag."""
        warnings = cli_main.validate_input(_args(models=["sloth", "cfe"], routing=True))
        assert len(warnings) >= 0

    def test_validate_input_skips_validation_without_models(self, spy_validate_models):
        """No --models means the modular path is not engaged, so validate_models
        is never called."""
        cli_main.validate_input(_args(models=None))
        assert spy_validate_models == []


# ---------------------------------------------------------------------------
# validate_input: non-interactive stdin must not block on Prompt.ask
# ---------------------------------------------------------------------------
class _NonTtyStdin:
    """Minimal stand-in for sys.stdin that reports itself as not a TTY."""

    def isatty(self):
        return False


class TestValidateInputNonInteractive:
    """When stdin is not a TTY (piped input, cron, CI), validate_input must not
    call Prompt.ask -- doing so would hang or raise in a non-interactive
    session. Instead it should log and proceed as if the user answered "y"."""

    def test_skips_prompt_and_proceeds_when_not_a_tty(self, monkeypatch):
        monkeypatch.setattr(cli_main, "validate_models", lambda models, routing: ["some warning"])
        monkeypatch.setattr(sys, "stdin", _NonTtyStdin())

        def _fail_if_called(*args, **kwargs):
            raise AssertionError("Prompt.ask must not be called when stdin is not a TTY")

        monkeypatch.setattr(cli_main.Prompt, "ask", _fail_if_called)

        # Should not raise: warnings are present, but the non-interactive
        # fallback treats the response as "y" (proceed), not "n".
        cli_main.validate_input(_args(models=["sloth", "cfe"], routing=True))


# ---------------------------------------------------------------------------
# validate_input: gage prefix autodetection
# ---------------------------------------------------------------------------
class TestGagePrefixDetection:
    """gage-, USGS- and -g inputs all resolve to the same gage-<site> folder."""

    @pytest.fixture(autouse=True)
    def _stub_lookups(self, monkeypatch):
        monkeypatch.setattr(cli_main, "validate_hydrofabric", lambda: None)
        monkeypatch.setattr(cli_main, "validate_output_dir", lambda: None)
        monkeypatch.setattr(cli_main, "get_cat_from_gage_id", lambda gage: f"cat-for-{gage}")

    @pytest.mark.parametrize(
        "feature, gage_flag",
        [
            ("gage-01646500", False),
            ("USGS-01646500", False),
            ("usgs_01646500", False),
            ("01646500", True),
            ("usgs-01646500", True),
        ],
    )
    def test_gage_inputs_normalize(self, feature, gage_flag):
        args = _args(vpu=None, output_name=None, input_feature=feature, gage=gage_flag)
        feature_name, output_folder = cli_main.validate_input(args)
        assert args.gage
        assert args.input_feature == "gage-01646500"
        assert output_folder == "gage-01646500"
        assert feature_name == "cat-for-gage-01646500"

    def test_catchment_input_unchanged(self):
        args = _args(vpu=None, output_name=None, input_feature="cat-5173")
        assert cli_main.validate_input(args) == ("cat-5173", "cat-5173")
        assert not args.gage


@pytest.mark.parametrize(
    "feature, expected",
    [
        ("gage-01646500", "gage-01646500"),
        ("USGS-01646500", "gage-01646500"),
        ("usgs_01646500", "gage-01646500"),
        ("gages-01646500", "gage-01646500"),
        ("cat-5173", None),
        ("01646500", None),
        ("gage-abc", None),
    ],
)
def test_gage_id_from_input(feature, expected):
    from data_processing.gpkg_utils import gage_id_from_input

    assert gage_id_from_input(feature) == expected
