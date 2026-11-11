"""SDK-001 / DATA-023 / EXT-001: QuantLab from Python, plugin data providers and the ``plugin`` CLI.
Synthetic data only."""

import json

import numpy as np
import pandas as pd
import pytest
from typer.testing import CliRunner

import quantlab as ql
from quantlab import sdk
from quantlab.cli.main import app
from quantlab.core.config import load_settings
from quantlab.core.secret_store import SecretStore
from quantlab.data.catalog import DataValidationError
from quantlab.data.factory import historical_provider
from quantlab.data.providers.base import ProviderError
from quantlab.research import NonRealDataWarning
from tests.fixtures.m1 import EXAMPLE_STRATEGY, configure_fake_engine

runner = CliRunner()

PROVIDER_PLUGIN = """
import pandas as pd
import quantlab as ql
from quantlab.data.providers.base import LicenseInfo, RawBars

class Walk:
    name = "walk"
    license = LicenseInfo("generated for a test", redistribution_allowed=False)

    def __init__(self, token):
        self.token = token

    def fetch_bars(self, request):
        ts = pd.date_range("2024-07-01 20:00", periods=3, freq="D", tz="UTC")
        rows = [
            {"symbol": s, "ts": t, "open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "volume": 100.0}
            for s in request.symbols for t in ts
        ]
        return RawBars(pd.DataFrame(rows), source="walk:" + self.token)

@ql.data_provider("walk")
def walk(ctx):
    return Walk(ctx.secret("walk/api-key"))

@ql.data_provider("not-a-provider")
def wrong(ctx):
    return object()
"""


def cli(*args):
    return runner.invoke(app, [str(a) for a in args], catch_exceptions=False)


def _frame(n=420, seed=2):
    rng = np.random.default_rng(seed)
    close = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.012, n)))
    index = pd.bdate_range("2021-01-04", periods=n, name="date")
    return pd.DataFrame(
        {"open": close, "high": close * 1.01, "low": close * 0.99, "close": close,
         "volume": rng.integers(1000, 5000, n).astype(float)},
        index=index,
    )  # fmt: skip


@pytest.fixture
def home(ql_home, memory_keyring, monkeypatch, tmp_path):
    monkeypatch.setenv("FAKE_DOCKER_STATE", str(tmp_path / "fake"))
    assert cli("init").exit_code == 0
    configure_fake_engine(ql_home)
    return ql_home


@pytest.fixture
def lab(home):
    with ql.open() as opened:
        opened.data.create("syn", provenance="synthetic", source="test", calendar="weekdays")
        opened.data.import_frame("syn", _frame(), symbol="AAA")
        yield opened


# ---- the package surface ---------------------------------------------------------------------------
def test_top_level_names_are_loaded_on_first_use():
    assert ql.open is sdk.open_lab and ql.QuantLab is sdk.QuantLab
    assert {"open", "feature_set", "label", "model", "data_provider", "Research"} <= set(dir(ql))
    with pytest.raises(AttributeError, match="no attribute 'nonsense'"):
        _ = ql.nonsense


def test_open_needs_an_initialised_home(ql_home):
    with pytest.raises(Exception, match="quantlab init"):
        ql.open()


# ---- data ------------------------------------------------------------------------------------------
def test_a_dataframe_becomes_a_validated_version_with_its_provenance(lab):
    listing = lab.data.list()
    assert listing.loc[0, "name"] == "syn" and listing.loc[0, "provenance"] == "synthetic"
    assert listing.loc[0, "rows"] == 420
    with pytest.warns(NonRealDataWarning, match="synthetic"):
        bars = lab.data.bars("syn", symbols=["AAA"])
    assert len(bars) == 420 and str(bars["ts"].dt.tz) == "UTC"
    assert bars.attrs["quantlab"]["provenance"] == "synthetic"
    with pytest.warns(NonRealDataWarning):
        assert list(lab.data.closes("syn").columns) == ["AAA"]

    more = _frame(425).iloc[420:].reset_index()  # a date column instead of an index
    summary = lab.data.import_frame("syn", more, symbol="AAA")
    assert summary["created"] and summary["rows"] == 425 and len(summary["version"]) == 64
    assert lab.data.import_frame("syn", more, symbol="AAA")["created"] is False  # nothing new


def test_bad_frames_are_refused_like_bad_files(lab):
    broken = _frame(10)
    broken["high"] = broken["low"] - 1  # high below low
    with pytest.raises(DataValidationError):
        lab.data.import_frame("syn", broken.set_index(broken.index + pd.Timedelta(days=3650)), symbol="AAA")
    with pytest.raises(ProviderError, match="non-empty pandas DataFrame"):
        lab.data.import_frame("syn", pd.DataFrame(), symbol="AAA")
    with pytest.raises(ProviderError, match="no symbol column"):
        lab.data.import_frame("syn", _frame(5))
    with pytest.raises(ValueError, match="'made-up' is not a valid Provenance"):
        lab.data.create("other", provenance="made-up", source="x")
    with pytest.raises(TypeError):
        lab.data.create("other", source="x")  # provenance has no default


# ---- machine learning ------------------------------------------------------------------------------
def test_train_predict_and_inspect_from_python(lab, tmp_path):
    @ql.feature_set("sdk-factors")
    def sdk_factors(bars):
        close = bars["close"].astype(float)
        return pd.DataFrame({"mom_5": close.pct_change(5), "mom_20": close.pct_change(20)})

    sdk_factors.__module__ = "__main__"  # as in a notebook
    ql.feature_set("sdk-factors")(sdk_factors)

    features = lab.ml.features("syn", "sdk-factors")
    assert list(features.columns) == ["mom_5", "mom_20"] and features.index.names == ["symbol", "ts"]
    table = lab.ml.table("syn", feature_set="sdk-factors", label="forward_return", horizon=3, lookback=2)
    assert table.task == "regression" and table.x.shape[1] == 4 and len(table.y) == len(table.frame)
    for train, test in lab.ml.splits(table, n_splits=3):
        assert table.t_end[train].max() < table.t_start[test].min() or (
            table.t_start[train].min() > table.t_end[test].max() or not set(train) & set(test)
        )

    with pytest.warns(NonRealDataWarning, match="synthetic"):
        model = lab.ml.train(
            "sdk-model", "syn", model="ridge", label="forward_return", feature_set="sdk-factors",
            horizon=3, splits=3, params={"alpha": 2.0},
        )  # fmt: skip
    assert model.reference == "sdk-model:1" and not model.is_real
    assert "synthetic data: not evidence of real skill" in repr(model) and "rmse" in repr(model)
    assert model.spec["params"] == {"alpha": 2.0} and model.metadata["feature_names"] == ["mom_5", "mom_20"]
    assert model.estimator.named_steps["ridge"].alpha == 2.0
    assert list(model.predict("syn").columns) == ["prediction"]
    assert model.drift("syn")["status"] in {"stable", "warning", "drift"}
    listing = lab.ml.models()
    assert listing.loc[0, "task"] == "regression" and listing.loc[0, "data_provenance"] == "synthetic"
    assert lab.ml.get("sdk-model").id == model.id

    with pytest.warns(NonRealDataWarning):
        searched = lab.ml.train("sdk-search", "syn", splits=3, search={"max_depth": [2, 3]})
    assert len(searched.metrics["search"]["trials"]) == 2 and "accuracy" in repr(searched)
    strategy = tmp_path / "strategy"
    strategy.mkdir()
    assert (searched.attach(strategy) / "model.joblib").is_file()
    with pytest.raises(TypeError, match="unknown option"):
        lab.ml.train("x", "syn", modle="ridge")


def test_extensions_lists_builtins_and_user_code(lab):
    @ql.label("sdk-label")
    def sdk_label(bars, horizon):
        return bars["close"].shift(-horizon).gt(bars["close"]).astype(float)

    table = lab.extensions()
    names = {(r.kind, r.name): r.origin for r in table.itertuples()}
    assert names[("model kind", "torch_lstm")] == "built-in"
    assert names[("data provider", "tiingo")] == "built-in"
    assert names[("label", "sdk-label")] == __name__
    assert lab.plugins().empty


def test_the_plugin_folder_is_loaded_when_the_lab_opens(home):
    folder = home / "plugins"
    assert folder.is_dir()  # created by init
    (folder / "extra.py").write_text(
        "import quantlab as ql\n\n@ql.label('from-file')\n"
        "def from_file(bars, horizon):\n    return bars['close']\n",
        encoding="utf-8",
    )
    (folder / "oops.py").write_text("import not_installed_anywhere\n", encoding="utf-8")
    with ql.open() as opened:
        loaded = opened.plugins().set_index("module")
        assert loaded.loc["quantlab_plugins.extra", "error"] == ""
        assert "ModuleNotFoundError" in loaded.loc["quantlab_plugins.oops", "error"]
        assert "from-file" in set(opened.extensions()["name"])
    with ql.open(plugins=False) as opened:
        assert "from-file" in set(opened.extensions()["name"])  # still registered in this process

    import zipfile

    from quantlab.ops.backup import create_backup

    with zipfile.ZipFile(create_backup(home).path) as archive:  # plugins are the owner's code: backed up
        assert "plugins/extra.py" in archive.namelist()


# ---- strategies and backtests ----------------------------------------------------------------------
def test_strategies_and_a_backtest_from_python(lab, tmp_path):
    assert lab.strategies.list().empty
    assert "rsi_mean_reversion" in lab.strategies.templates()
    created = lab.strategies.create("mine", "rsi_mean_reversion")
    assert (created / "main.py").is_file() and lab.strategies.path("mine") == created
    with pytest.raises(ValueError, match="unknown template"):
        lab.strategies.create("other", "no-such-template")
    lab.strategies.add("sma", EXAMPLE_STRATEGY)
    assert set(lab.strategies.list()["name"]) == {"mine", "sma"}

    run = lab.backtest("sma")
    assert run.ok and run.data_provenance == "sample" and "on sample data" in repr(run)
    assert isinstance(run.equity, pd.Series) and run.equity.index.tz is not None and len(run.equity) > 1
    assert {"symbol", "quantity", "time"} <= set(run.orders.columns)
    assert run.metrics["total_return"] == pytest.approx(run.equity.iloc[-1] / run.equity.iloc[0] - 1)
    report = run.report(tmp_path / "report.html")
    assert "<html" in report.read_text(encoding="utf-8").lower()
    with pytest.raises(FileExistsError):
        run.report(report)
    assert lab.backtests.get(run.id).status == "succeeded"
    assert lab.backtests.list("sma").loc[0, "id"] == run.id


# ---- data providers --------------------------------------------------------------------------------
def test_a_plugin_data_provider_is_used_by_name(home, lab):
    (home / "plugins" / "vendor.py").write_text(PROVIDER_PLUGIN, encoding="utf-8")
    assert lab.plugins()["error"].tolist() == [""]
    lab.data.create("fetched", provenance="synthetic", source="walk")
    with pytest.raises(ProviderError, match="secret 'walk/api-key' is not configured"):
        lab.data.fetch("fetched", ["SPY"], provider="walk")
    with lab.context.sessions() as session:
        lab.context.secrets.set("secret://quantlab/walk/api-key", "t0ken", session=session, actor="owner")
        session.commit()
    from quantlab.data.providers.registry import ProviderContext

    ctx = ProviderContext(lab.context.settings, lab.context.secrets, "XNYS")
    assert ctx.secret("walk/api-key") == "t0ken"
    with pytest.raises(ProviderError, match="live trading credentials are not available"):
        ctx.secret("live/passphrase")
    with pytest.raises(ProviderError, match="invalid secret reference"):
        ctx.secret("Not A Name")
    summary = lab.data.fetch("fetched", ["SPY", "QQQ"], provider="walk", start="2024-07-01")
    assert summary["created"] and summary["rows"] == 6
    with pytest.raises(ProviderError, match="must return an object with name, license and fetch_bars"):
        lab.data.fetch("fetched", ["SPY"], provider="not-a-provider")
    with pytest.raises(ProviderError, match=r"unknown data provider 'nope' \(available: .*walk"):
        lab.data.fetch("fetched", ["SPY"], provider="nope")

    class Inline:
        name = "inline"
        license = lab.context.data.get  # replaced below

    from quantlab.data.providers.base import LicenseInfo, RawBars

    Inline.license = LicenseInfo("inline test", False)
    Inline.fetch_bars = lambda self, request: RawBars(
        pd.DataFrame(
            [{"symbol": "IWM", "ts": pd.Timestamp("2024-07-08 20:00", tz="UTC"), "open": 1.0, "high": 2.0,
              "low": 1.0, "close": 1.5, "volume": 10.0}]
        ),
        source="inline",
    )  # fmt: skip
    assert lab.data.fetch("fetched", ["IWM"], provider=Inline())["rows"] == 7


def test_the_configured_provider_may_be_a_plugin_name(home):
    settings = load_settings(overrides={"market_data": {"historical": "walk"}})
    assert settings.market_data.historical == "walk"
    with pytest.raises(ProviderError, match="unknown data provider 'walk'"):
        historical_provider(settings, SecretStore(), "XNYS")
    assert (
        type(historical_provider(load_settings(), SecretStore(), "XNYS", "ibkr")).__name__ == "IBKRProvider"
    )


# ---- the command line ------------------------------------------------------------------------------
def test_plugin_new_list_and_training_with_plugin_names(home, tmp_path):
    made = cli("plugin", "new", "my-factors")
    assert made.exit_code == 0 and (home / "plugins" / "my_factors.py").is_file()
    assert cli("plugin", "new", "my-factors").exit_code == 1  # never overwrites
    assert cli("plugin", "new", "my-label", "--kind", "label").exit_code == 0
    assert cli("plugin", "new", "x", "--kind", "strategy").exit_code == 1
    listing = json.loads(cli("plugin", "list", "--json").stdout)
    by_name = {e["name"]: e for e in listing["extensions"]}
    assert by_name["my-factors"]["origin"] == "quantlab_plugins.my_factors"
    assert by_name["my-label"]["task"] == "classification" and by_name["default"]["origin"] == "built-in"
    assert listing["folder"] == str(home / "plugins")
    text = cli("plugin", "list").output
    assert "feature set:" in text and "my-factors" in text and "torch_transformer" in text

    with ql.open(plugins=False) as opened:
        opened.data.create("syn", provenance="synthetic", source="test", calendar="weekdays")
        opened.data.import_frame("syn", _frame(), symbol="AAA")
    trained = cli(
        "ml", "train", "cli-model", "syn", "--kind", "random_forest", "--features", "my-factors",
        "--label", "my-label", "--label-param", "threshold=0.0", "--lookback", "2", "--splits", "3",
        "-p", "n_estimators=20", "-p", "max_depth=3", "--json",
    )  # fmt: skip
    assert trained.exit_code == 0, trained.output
    row = json.loads(trained.stdout)
    assert row["spec"]["feature_set"] == "my-factors" and row["spec"]["lookback"] == 2
    assert row["spec"]["params"] == {"n_estimators": 20, "max_depth": 3}
    assert row["spec"]["label_params"] == {"threshold": 0.0}
    shown = cli("ml", "show", "cli-model").output
    assert "feature set my-factors, lookback 2 bars" in shown and "label     my-label over 5 bars" in shown

    regression = cli(
        "ml", "train", "cli-reg", "syn", "--kind", "ridge", "--label", "forward_return", "--splits", "3"
    )
    assert regression.exit_code == 0 and "RMSE" in regression.output and "rank IC" in regression.output
    assert "rmse" in cli("ml", "list").output and "acc" in cli("ml", "list").output
    assert "prediction" in cli("ml", "predict", "cli-reg", "syn").output
    assert cli("ml", "train", "bad", "syn", "-p", "novalue").exit_code == 1
    refused = cli("ml", "train", "bad", "syn", "--kind", "ridge")
    assert refused.exit_code == 1 and "does regression" in refused.output

    (home / "plugins" / "broken.py").write_text("1 / 0\n", encoding="utf-8")
    failing = cli("plugin", "list")
    assert failing.exit_code == 1 and "ZeroDivisionError" in failing.output


def test_strategy_new_lists_templates_and_creates_from_one(home):
    listing = cli("strategy", "new", "mine")
    assert (
        listing.exit_code == 1
        and "ml_signal" in listing.output
        and "choose one with --template" in listing.output
    )
    assert cli("strategy", "new", "mine", "--template", "nope").exit_code == 1
    made = cli("strategy", "new", "mine", "--template", "ml_signal")
    assert made.exit_code == 0 and (home / "strategies" / "mine" / "main.py").is_file()
    assert "mine" in cli("strategy", "list").output
    assert cli("strategy", "new", "mine", "--template", "ml_signal").exit_code == 1  # never overwrites


def test_data_fetch_uses_a_plugin_provider(home):
    (home / "plugins" / "vendor.py").write_text(PROVIDER_PLUGIN, encoding="utf-8")
    created = cli(
        "data", "create", "fetched", "--asset-class", "equity", "--market", "usa", "--resolution", "daily",
        "--provenance", "synthetic", "--adjustment", "raw", "--source", "walk",
    )  # fmt: skip
    assert created.exit_code == 0
    assert runner.invoke(app, ["secret", "set", "walk/api-key"], input="t0ken\nt0ken\n").exit_code == 0
    fetched = cli("data", "fetch", "fetched", "-s", "SPY", "--provider", "walk", "--start", "2024-07-01")
    assert fetched.exit_code == 0, fetched.output
    assert "3 rows" in fetched.output
