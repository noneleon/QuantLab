# QuantLab 使用手册

QuantLab 是装在你自己电脑上的量化研究与交易平台，回测引擎是开源的 QuantConnect LEAN。
这份手册讲怎么用它，重点是三件事：用 Python 直接操作平台、用插件加入你自己的因子/标签/模型/数据源、训练深度学习模型并放进策略里回测。

手册里的命令和代码都在本机实际运行过（第 3 节的完整流程在真实 LEAN 引擎上跑通）。
没有验证过的部分在第 12 节单独列出，请先读那一节再决定怎么用。

---

## 1. 安装与初始化

需要 Python 3.11（和 LEAN 内嵌的 Python 版本一致）和 [uv](https://docs.astral.sh/uv/)。

```bash
uv python install 3.11
uv sync                          # 基础环境
uv sync --extra ml --extra dl --extra research --extra optimize
uv run quantlab init             # 建立数据目录、配置文件、数据库、本地访问令牌
```

可选组件按需安装：

| 组件 | 内容 | 用途 |
|---|---|---|
| `ml` | scikit-learn、LightGBM、XGBoost、joblib | 机器学习模型（训练任何模型都需要 joblib） |
| `dl` | PyTorch | 深度学习模型（MLP、LSTM、GRU、Transformer、你自己的网络） |
| `research` | JupyterLab、matplotlib | 研究用笔记本 |
| `optimize` | Optuna | 贝叶斯参数搜索 |
| `ibkr` | ib_async | 连接盈透（行情、模拟、实盘） |

注意：`uv sync --extra X` 只保留你这次列出的组件，要用哪些就一次写全。

### 回测引擎

两种方式，二选一，在 `quantlab.toml`（`quantlab init` 会打印它的位置）里设置：

- **本机运行（native）**：需要 .NET 10 SDK。运行一次 `uv run quantlab engine native-install`，然后设置

  ```toml
  [engine.lean]
  launcher = "native"
  ```

- **Docker**：把 LEAN 镜像按摘要固定在配置里，再运行 `uv run quantlab engine pull`。

  ```toml
  [engine.lean]
  launcher = "docker"
  image = "quantconnect/lean@sha256:<摘要>"
  ```

检查引擎是否可用：`uv run quantlab engine probe`。

### 网页界面

```bash
cd web && npm ci && npm run build
uv run quantlab serve            # 打印带令牌的本地网址，默认 127.0.0.1:8765
```

更新代码后要重新执行 `npm run build` 并重启 `quantlab serve`，网页才会用到新功能。

在终端里运行 `quantlab serve` 会自动用浏览器打开网页，不需要复制链接（不想自动打开就加 `--no-open`）。几点注意：

- 运行期间保持这个终端窗口开着，按 Ctrl+C 停止服务。
- 如果提示端口已被占用，说明还有一个旧的 `quantlab serve` 没关。关掉那个窗口，或者换端口：`quantlab serve --port 8766`。
- 网页一直转圈打不开时，多半是旧的服务卡住了。关掉所有运行 `quantlab serve` 的窗口后重新启动。

网页里可以直接做这些事，不需要命令行：

| 想做的事 | 在哪里 |
|---|---|
| 运行回测、参数优化，查看和取消任务 | 左侧 **Run & Jobs**。策略库每行的 **Run**、编辑器里的 **Run backtest** 也会跳到这里，并带上该策略的默认参数 |
| 新建策略（从模板）、登记电脑上已有的策略目录、改代码 | **Strategy Library**、**Algorithm Editor** |
| 新建数据集 | **Market Data** 页面底部 |
| 导入 CSV、从数据源下载 | **Market Data** 里点开某个数据集 |
| 训练模型（包括你自己的模型种类、标签、因子集）、把模型放进策略 | **Machine Learning** |
| 紧急停止 | **Risk Management**（只能触发，解除要在终端里） |

**Run & Jobs** 页面顶部会显示回测引擎是否就绪。如果没就绪，会写明原因和要改 `quantlab.toml` 的哪一行。配置文件只能你自己改，网页不会改它。

网页里不能下单、不能部署策略、不能解除紧急停止、不能改风控限额，这些只在终端里做。

---

## 2. 几个要先知道的概念

- **数据目录（QUANTLAB_HOME）**：你的数据、回测结果、模型、插件、配置都在这里，不在代码仓库里。Windows 上默认是 `%LOCALAPPDATA%\QuantLab`。可以用环境变量 `QUANTLAB_HOME` 或命令的 `--home` 换位置。
- **数据集与版本**：每次导入都会生成一个不可变的版本（内容哈希）。回测和训练都记录用的是哪个版本，所以结果可以复现。
- **数据来源标签（provenance）**：建数据集时必须说明数据是什么：`real_historical`（真实历史）、`live_recorded`（实时录制）、`synthetic`（合成）、`sample`（样例）。报告和模型会一直带着这个标签，合成数据的结果不会被当成真实业绩。
- **策略快照**：每次回测都会复制并哈希策略目录，记录到底运行了哪份代码。
- **模型版本**：训练出的模型是不可变的版本，绑定数据集版本、特征代码和文件校验和。文件被改动后拒绝加载。
- **默认是模拟交易**。实盘默认关闭，只能由你本人在终端里逐步确认后开启（第 9 节）。

---

## 3. 从头到尾走一遍

下面这套流程做的事：导入数据 → 写自己的因子 → 写自己的神经网络 → 训练 → 建策略 → 把模型放进策略 → 回测。

### 3.1 导入数据

```bash
uv run quantlab data create spy-daily --asset-class equity --market usa --resolution daily --provenance real_historical --adjustment raw --source "我的券商导出"
uv run quantlab data import spy-daily ./SPY.csv --symbol SPY
uv run quantlab data show spy-daily
```

CSV 的列名不区分大小写：日期列可以叫 `date`/`datetime`/`timestamp`/`time`，价格列是 `open`、`high`、`low`、`close`，可选 `volume` 和 `symbol`。
导入时会校验（比如最高价低于最低价、日期不是交易日），有问题的批次整批拒绝并放进隔离目录，不会只导入一半。

也可以从数据源下载（Tiingo 的密钥存在系统钥匙串里，不写进文件）：

```bash
uv run quantlab secret set tiingo/api-key
uv run quantlab data fetch spy-daily -s SPY --start 2000-01-01
```

### 3.2 生成两个插件：自己的因子和自己的网络

```bash
uv run quantlab plugin new my-factors
uv run quantlab plugin new my-cnn --kind torch
uv run quantlab plugin list
```

这会在 `QUANTLAB_HOME/plugins/` 下写出两个可以直接运行的示例文件，改它们就行。`plugin list` 列出所有能按名字使用的东西（内置的和你自己的），并报告加载失败的插件。

### 3.3 训练

```bash
uv run quantlab ml train my-model spy-daily --kind my-cnn --features my-factors --lookback 20 -p epochs=30
```

- `--kind` 模型种类，`--features` 因子集，`--label` 标签，三者都可以是内置的或你自己的。
- `--lookback 20` 表示每个样本是连续 20 根 K 线，序列模型（LSTM、Transformer、卷积）需要它。
- `-p 名字=值` 是传给模型的参数，值按 JSON 解析（`-p hidden=[64,32]`、`-p lr=0.001`）。

输出的分数全部来自“清洗并留出隔离带的交叉验证”的样本外预测，并且和一个只看训练集的基准对比。分数的含义见第 6.4 节。

### 3.4 建策略，放入模型，回测

```bash
uv run quantlab strategy new my-ml --template ml_signal
uv run quantlab ml attach my-model "<上一条命令打印的策略目录>"
uv run quantlab backtest run my-ml --dataset spy-daily -p model=my-model -p symbol=SPY
uv run quantlab backtest list
```

`ml_signal` 模板的逻辑：模型输出高于 `enter` 时满仓，低于 `exit` 时空仓。分类模型输出的是“标签为 1 的概率”，回归模型输出的是预测值（比如未来收益）。两个阈值默认 `auto`：分类 0.55 / 0.50，回归 0 / 0。

`ml attach` 会把模型、它的因子代码、它用到的插件代码一起复制进策略目录的 `models/<名字>/`。策略在 LEAN 里计算的因子，和训练时用的是同一份代码。

---

## 4. 用 Python 操作

所有功能都可以在脚本或笔记本里直接调用，和命令行、网页走的是同一套服务：同样的校验、版本、来源标签和审计记录。

```bash
uv run python my_script.py        # 运行脚本
uv run quantlab research          # 打开 JupyterLab
```

```python
import quantlab as ql

lab = ql.open()                   # 打开数据目录，并加载你的插件；也可以写 ql.open("D:/my-home")
print(lab)                        # <QuantLab home=... mode=paper>
lab.extensions()                  # 表格：所有可用的因子集、标签、模型种类、数据源
lab.plugins()                     # 表格：加载了哪些插件，哪些失败及原因
```

用完后 `lab.close()`，或者写成 `with ql.open() as lab:`。

### 4.1 数据：`lab.data`

```python
lab.data.create("spy-daily", provenance="real_historical", source="我的券商导出")
lab.data.import_frame("spy-daily", df, symbol="SPY")      # 直接导入 pandas DataFrame
lab.data.import_file("spy-daily", "SPY.csv", symbol="SPY")
lab.data.fetch("spy-daily", ["SPY", "QQQ"], start="2015-01-01")       # 用配置的数据源
lab.data.fetch("spy-daily", ["SPY"], provider="my-vendor")            # 用你注册的数据源

lab.data.list()                                           # 所有数据集
bars = lab.data.bars("spy-daily", symbols=["SPY"], start="2020-01-01", adjust="split_dividend")
closes = lab.data.closes("spy-daily")                     # 宽表：每个代码一列收盘价
```

- `create` 的 `provenance` 没有默认值，必须自己写明。其它参数有默认值：`asset_class="equity"`、`market="usa"`、`resolution="daily"`、`price_adjustment="raw"`。
- `import_frame` 接受以日期为索引的表，或带日期列的表。列名规则和 CSV 相同。
- 每个返回的表都带 `frame.attrs["quantlab"]`（数据集、版本、来源标签）。加载非真实数据时会发出 `NonRealDataWarning`。

### 4.2 机器学习：`lab.ml`

```python
# 只看数据，不训练
features = lab.ml.features("spy-daily", "my-factors")              # 因子表，索引 (symbol, ts)
table = lab.ml.table("spy-daily", label="forward_return", feature_set="my-factors", horizon=5, lookback=20)
table.frame      # 完整的表：模型输入列 + y + t_end
table.x, table.y # numpy 数组，按时间排序
for train, test in lab.ml.splits(table, n_splits=5):               # 和训练打分用的同一种切分
    ...          # 在这里跑你自己的实验

# 训练并登记
model = lab.ml.train(
    "spy-lstm", "spy-daily",
    model="torch_lstm", label="forward_return", feature_set="my-factors",
    horizon=5, lookback=20,
    params={"hidden": 64, "epochs": 30, "lr": 1e-3},
)
print(model)                      # 名称、版本、样本外分数；合成数据会注明
model.metrics                     # 全部分数（字典）
model.predict("spy-daily").tail() # 分类：probability_up；回归：prediction
model.drift("spy-daily")          # 最近的因子分布相对训练时是否漂移
model.attach(lab.strategies.path("my-ml"))
model.estimator                   # 训练好的模型对象本身（先校验文件再加载）

lab.ml.models()                   # 所有模型版本
lab.ml.get("spy-lstm")            # 取最新版本；"spy-lstm:2" 取指定版本
```

`train` 的全部选项：`model`、`label`、`feature_set`、`horizon`、`lookback`、`params`（给模型）、`label_params`（给标签）、`search`（参数网格，如 `{"hidden": [32, 64]}`）、`symbols`、`version`（数据集版本）、`splits`、`embargo`、`seed`。写错选项名会直接报错。

### 4.3 策略与回测：`lab.strategies`、`lab.backtest`

```python
lab.strategies.templates()                          # 内置模板名
folder = lab.strategies.create("my-ml", "ml_signal")  # 从模板新建
lab.strategies.add("sma", "strategies/examples/sma_crossover")   # 登记已有目录
lab.strategies.list()

run = lab.backtest("my-ml", dataset="spy-daily", parameters={"model": "spy-lstm", "symbol": "SPY"})
print(run)             # 状态、数据来源、收益、夏普、最大回撤
run.ok                 # 是否成功；失败时看 run.error
run.metrics            # 指标字典
run.equity             # pandas Series：净值曲线
run.orders             # pandas DataFrame：订单
run.report("report.html")          # 写出 HTML 报告，不覆盖已有文件

lab.backtests.list("my-ml")        # 历史回测
lab.backtests.get(run.id)
```

### 4.4 研究分析：`lab.research`

收益分布、相关性、滚动波动率、因子回归、主成分等，和回测用的是同一套指标代码：

```python
r = lab.research
r.distribution(closes["SPY"])
r.metrics(closes["SPY"])
r.correlation(closes)
r.report("spy-daily", "research.html")
```

### 4.5 Python 接口里没有什么

没有下单功能。模拟和实盘下单只能通过 `quantlab paper` / `quantlab live` 命令，因为风控检查和人工确认都在那条路径上。

---

## 5. 扩展：加入你自己的东西

QuantLab 里的模型种类、标签、因子集、数据源都是“按名字登记”的。内置的和你写的地位相同：登记之后，命令行、Python 接口、网页都能按名字使用。

### 5.1 插件放在哪

| 方式 | 做法 | 适合 |
|---|---|---|
| 插件目录 | `QUANTLAB_HOME/plugins/` 下的每个 `.py` 文件 | 日常使用。用 `quantlab plugin new` 生成 |
| 笔记本或脚本 | 直接调用装饰器 | 快速试验 |
| 已安装的包 | 包声明入口点组 `quantlab.plugins` | 在多台机器间共享 |

规则：

- 内置的名字不能被替换。其它名字可以重复登记，后登记的生效，所以笔记本里重跑单元格没有问题。
- 以下划线开头的文件不加载。文件名必须是合法的 Python 标识符。
- 插件加载失败不会让 QuantLab 启动失败，`quantlab plugin list` 会报告原因。
- 插件只在研究、训练、数据下载时加载。交易路径（模拟和实盘下单）不加载用户插件。

### 5.2 因子集

```python
import pandas as pd
import quantlab as ql

@ql.feature_set("my-factors")
def my_factors(bars: pd.DataFrame) -> pd.DataFrame:
    close = bars["close"].astype(float)
    ret = close.pct_change(fill_method=None)
    return pd.DataFrame({
        "mom_10": close.pct_change(10, fill_method=None),
        "vol_20": ret.rolling(20).std(),
    }, index=bars.index)
```

- `bars` 是一个代码的 K 线，时间从旧到新，列为 `open`、`high`、`low`、`close`、`volume`。
- 每根 K 线返回一行。历史不够的行留成 NaN。
- **只能用到当前行为止的数据**。训练前会自动检查：把后面 30% 的历史去掉重算，前面的因子值如果变了，就判定为“偷看未来”并拒绝训练。用整段序列的均值做标准化、`shift(-1)` 这类写法都会被拦下。
- **文件要能独立运行**（只用 numpy、pandas）。训练时这份代码会被复制进模型，并验证“复制出来的代码算出的因子和训练时一致”，不一致就不登记模型。
- 在笔记本里定义的因子函数也可以用：QuantLab 取它的源码存进模型。它如果用了笔记本里的其它变量，会被拒绝并提示原因。

### 5.3 标签

```python
@ql.label("big-move", task="classification")
def big_move(bars, horizon, threshold=0.02):
    close = bars["close"].astype(float)
    ahead = close.shift(-horizon) / close - 1
    return (ahead > threshold).astype(float).where(ahead.notna())
```

- 返回每根 K 线的 `y`，未知的位置是 NaN。分类标签的 `y` 只能是 0 或 1；回归标签用 `task="regression"`，返回数值。
- 标签看未来是正常的。QuantLab 需要知道“这个标签什么时候才已知”，用来在交叉验证里剔除重叠样本。返回一列 `y` 时，默认是 `horizon` 根 K 线之后；也可以返回带 `y` 和 `t_end` 两列的表自己指定。
- 额外参数用 `--label-param threshold=0.03` 或 `label_params={"threshold": 0.03}` 传入。

内置标签：`forward_sign`（未来 N 根的涨跌，分类）、`triple_barrier`（三重障碍，分类）、`forward_return`（未来 N 根的收益，回归）。

### 5.4 模型种类

模型工厂接收训练问题的描述，返回一个还没训练的模型对象。任何有 `fit(X, y)` 和 `predict_proba(X)`（分类）或 `predict(X)`（回归）的对象都可以。

```python
@ql.model("my-trees", tasks=("classification", "regression"))
def my_trees(ctx: ql.ModelContext, **params):
    from sklearn.ensemble import ExtraTreesClassifier, ExtraTreesRegressor
    cls = ExtraTreesClassifier if ctx.task == "classification" else ExtraTreesRegressor
    return cls(random_state=ctx.seed, **{"n_estimators": 200, **params})
```

`ctx` 里有：`task`（分类或回归）、`seed`、`n_features`（每根 K 线的因子数）、`lookback`、`feature_names`。
`X` 是二维表，列数为 `lookback × n_features`，最旧的 K 线在前。

模型用到的插件文件会随模型一起保存。之后你修改或删除插件文件，已训练的模型仍然用它训练时的那份代码。

### 5.5 数据源

```python
import quantlab as ql
from quantlab.data.providers.base import LicenseInfo, RawBars

class MyVendor:
    name = "my-vendor"
    license = LicenseInfo("供应商的使用条款", redistribution_allowed=False)

    def __init__(self, key, calendar):
        self.key, self.calendar = key, calendar

    def fetch_bars(self, request):           # request.symbols / resolution / start / end
        frame = ...                          # 列：symbol, ts, open, high, low, close, volume
        return RawBars(frame, source="my-vendor")

@ql.data_provider("my-vendor")
def my_vendor(ctx):
    return MyVendor(ctx.secret("my-vendor/api-key"), ctx.calendar)
```

- `ts` 是每根 K 线的**结束**时间，UTC。
- 密钥用 `quantlab secret set my-vendor/api-key` 存入系统钥匙串，代码里用 `ctx.secret(...)` 读，不要写进插件文件。数据源读不到实盘凭据。
- 用法：`quantlab data fetch <数据集> -s SPY --provider my-vendor`，或在配置里设 `market_data.historical = "my-vendor"` 作为默认。
- 数据源返回的数据和其它导入一样要经过校验、隔离和版本化。
- `quantlab plugin new my-vendor --kind provider` 会生成一个可运行的例子。

---

## 6. 深度学习

需要 `uv sync --extra dl`（记得同时带上 `--extra ml`）。

### 6.1 内置网络

| 种类 | 结构 | 自身参数（默认值） |
|---|---|---|
| `torch_mlp` | 全连接 | `hidden=[64, 32]`、`dropout=0.1` |
| `torch_lstm` | LSTM，取最后一步 | `hidden=32`、`layers=1`、`dropout=0` |
| `torch_gru` | GRU，取最后一步 | `hidden=32`、`layers=1`、`dropout=0` |
| `torch_transformer` | Transformer 编码器，可学习位置编码 | `d_model=32`、`heads=4`、`layers=2`、`dropout=0.1` |

四种都同时支持分类和回归。序列网络配合 `--lookback` 使用。

```bash
uv run quantlab ml train spy-tf spy-daily --kind torch_transformer --label forward_return --lookback 30 -p d_model=64 -p epochs=50
```

### 6.2 训练参数

除了网络自身的参数，下面这些对所有深度模型通用：

| 参数 | 默认 | 含义 |
|---|---|---|
| `epochs` | 40 | 最多训练多少轮 |
| `batch_size` | 256 | 批大小 |
| `lr` | 0.001 | 学习率（Adam） |
| `weight_decay` | 0 | 权重衰减 |
| `patience` | 6 | 验证损失连续多少轮不改善就停；0 表示不早停 |
| `validation_fraction` | 0.15 | 训练数据里**时间上最后**的这部分用于早停，不参与训练 |
| `grad_clip` | 1.0 | 梯度裁剪；0 表示不裁剪 |
| `device` | `auto` | 有 CUDA 用 GPU，否则 CPU |

训练过程做了这些事：输入按训练部分的均值和标准差标准化；回归目标也标准化，预测时还原；早停后保留验证损失最低的那组权重；同一个随机种子得到相同的结果。

### 6.3 自己的网络

`quantlab plugin new my-cnn --kind torch` 生成的例子就是完整写法：

```python
from torch import nn
import quantlab as ql
from quantlab.ml.deep import TorchEstimator

class MyCnn(nn.Module):                      # 写在模块最外层，训练好的模型才能保存和再次加载
    def __init__(self, n_features, channels=16, kernel=3):
        super().__init__()
        self.conv = nn.Sequential(
            nn.Conv1d(n_features, channels, kernel, padding=kernel // 2), nn.ReLU(),
            nn.Conv1d(channels, channels, kernel, padding=kernel // 2), nn.ReLU(),
        )
        self.head = nn.Linear(channels, 1)

    def forward(self, x):                    # x: (批, lookback, 因子数)，最旧的 K 线在前
        hidden = self.conv(x.transpose(1, 2))
        return self.head(hidden.mean(dim=2)) # 每个样本输出一个数

@ql.model("my-cnn", tasks=("classification", "regression"))
def my_cnn(ctx, channels=16, kernel=3, **fit):
    network = MyCnn(ctx.n_features, channels, kernel)
    return TorchEstimator(network, task=ctx.task, lookback=ctx.lookback, sequence=True, seed=ctx.seed, **fit)
```

- 网络每个样本输出**一个数**：分类时是 logit，回归时是标准化后的目标。损失函数分别是二元交叉熵和均方误差。
- `sequence=True` 时网络收到 `(批, lookback, 因子数)`；`False` 时收到展平的 `(批, lookback × 因子数)`。
- `**fit` 把 6.2 的训练参数透传给 `TorchEstimator`，所以 `-p epochs=30 -p lr=0.0005` 直接可用。
- 不想用 `TorchEstimator` 也可以：自己写训练循环，只要对象有 `fit` 和 `predict_proba` / `predict`。

### 6.4 怎么读分数

所有分数都是样本外的：每一折的测试样本，训练时都没见过，并且剔除了标签时间窗与测试段重叠的训练样本，测试段之后还留了一段隔离带。

**分类**

| 指标 | 含义 |
|---|---|
| `accuracy` / `baseline_accuracy` | 准确率，以及“永远猜训练集里多数类”的准确率 |
| `edge_over_baseline` | 两者之差。接近 0 或为负说明模型没学到东西 |
| `roc_auc` | 0.5 是随机 |
| `log_loss` | 越低越好 |

**回归**

| 指标 | 含义 |
|---|---|
| `rmse` / `baseline_rmse` | 均方根误差，以及“永远预测训练集均值”的误差 |
| `ic` / `rank_ic` | 预测值与实际值的相关系数（rank IC 用排序，不受极端值影响） |
| `hit_rate` | 预测方向正确的比例 |

用 `search` 搜参数时，报告的是最好的那组的分数，这个分数因为“挑选”而偏乐观，输出里会注明。

### 6.5 在策略里用模型

```python
from quantlab_lean.ml import load_ml_model

model = load_ml_model(folder)            # folder: 策略目录下的 models/<名字>
value = model.predict_latest(bars)       # bars: open/high/low/close/volume 的 DataFrame，从旧到新
```

- 历史不足 `model.min_bars` 根时返回 `None`。
- 加载前会校验所有文件的校验和，被改动过就拒绝。
- 模型带着自己的因子代码、网络代码和 PyTorch 封装代码，所以在 LEAN 里不需要安装 QuantLab。只要 LEAN 的 Python 里有 PyTorch。本机运行方式（native）用的就是 QuantLab 自己的 Python 环境。
- 在笔记本里定义的模型类只能在那次会话里用，不能放进策略。把类移到插件文件再训练即可。

---

## 7. 策略、回测与参数优化

### 7.1 策略

策略是一个目录：入口文件（`main.py`）加可选的 `strategy.toml`（参数默认值）。

```bash
uv run quantlab strategy new my-rsi --template rsi_mean_reversion   # 不带 --template 会列出模板
uv run quantlab strategy add sma strategies/examples/sma_crossover  # 登记已有目录
uv run quantlab strategy list
```

内置模板：`ml_signal`（按模型预测交易）、`rsi_mean_reversion`、`momentum_rotation`、`pairs_zscore`。它们是研究用的起点，不是投资建议。

### 7.2 回测

```bash
uv run quantlab backtest run my-rsi --dataset spy-daily -p symbol=SPY -p period=3
uv run quantlab backtest run my-rsi --dataset spy-daily -m fee=constant -m fee_per_order=1
uv run quantlab backtest show <运行编号>
uv run quantlab backtest report <运行编号>
uv run quantlab backtest rerun <运行编号>        # 从保存的代码快照重跑，检查是否复现
uv run quantlab backtest robustness <运行编号>   # 自助抽样与蒙特卡洛
```

- `-p` 覆盖策略参数（必须是 `strategy.toml` 里声明过的），`-m` 覆盖执行模型（手续费、滑点、成交、结算）。
- 不带 `--dataset` 时用 LEAN 自带的样例数据，结果标注为 `sample`。
- 每次回测会把自己算的收益、年化、回撤和 LEAN 报告的数字对一遍。

### 7.3 参数优化

```bash
uv run quantlab optimize sweep my-rsi -s period=2,3,5 -s entry=5:20:5 --dataset spy-daily
uv run quantlab optimize sweep my-rsi -s period=2:10:1 --tpe 40 --dataset spy-daily
uv run quantlab optimize walk-forward my-rsi -s period=2,3,5 --start 2015-01-02 --end 2024-12-31 --train-days 730 --test-days 180 --dataset spy-daily
uv run quantlab optimize show <优化编号>
```

每次试验都是一次有记录的回测，结果里带过拟合统计。`--objective` 可以写表达式，如 `'cagr - 0.5*max_drawdown'`。

---

## 8. 模拟交易与风控

所有订单都经过订单管理系统和风控检查，没有绕过的路径。

```bash
uv run quantlab risk init                       # 写出一份保守的风控限额模板，交易前逐项检查
uv run quantlab risk show
uv run quantlab paper order SPY buy 10 --key my-first-order
uv run quantlab paper order SPY buy 10 --key o2 --type limit --limit-price 450
uv run quantlab paper orders
uv run quantlab paper positions
uv run quantlab paper deploy my-ml --deployment d1   # 策略在 LEAN 里运行，订单走风控（模拟）
uv run quantlab risk kill-switch engage              # 紧急停止：拒绝所有新订单
```

- `--key` 是幂等键：同一个键不会产生第二笔订单。
- `paper deploy` 要求策略处于 `paper` 阶段，用 `quantlab strategy status` / `promote` 查看和推进。
- 解除紧急停止（`disengage`）需要在终端里手动输入确认语。

---

## 9. 实盘

**现在不要用真钱。** 实盘代码只在模拟的盈透客户端上测试过，从未连接过真实的 IB Gateway（见第 12 节）。

**先用盈透模拟账户实测。** QuantLab 里关于盈透的行为目前都来自文档和模拟客户端，下面这个命令会在真实的 TWS / IB Gateway 上逐项核对：

1. 启动 TWS，用**模拟账户**（Paper Trading）登录。
2. 在 TWS 里打开 API：File → Global Configuration → API → Settings，勾选 “Enable ActiveX and Socket Clients”，取消 “Read-Only API”，Socket port 用 7497。
3. 运行检查（TWS 模拟端口 7497，IB Gateway 模拟端口 4002）：

```bash
uv run quantlab paper ibkr-check --port 7497
```

```bash
uv run quantlab paper ibkr-check --port 7497 --orders
```

```bash
uv run quantlab paper ibkr-check --port 7497 --orders --fill
```

第一条只读。`--orders` 会下一张 1 股、价格 1.00 的买入限价单（不可能成交），用第二个连接确认能看到它并尝试撤掉。`--fill` 会在开盘时间按市价买 1 股再卖出，用来核对成交和佣金回报。命令拒绝实盘端口和非模拟账户（账户号不是 DU 开头），下的测试单无论结果如何都会被撤掉。

实盘默认关闭。开启需要你本人在交互式终端里完成：设置口令（`live set-passphrase`）、通过全部安全检查（`live check`）、限时激活（`live activate`）。激活有时限，到期自动失效。
任何账实不符都会触发紧急停止。`quantlab live --help` 列出全部命令。

Python 接口、网页界面、AI 助手都不能下实盘单，也不能激活实盘。

---

## 10. 命令速查

| 命令组 | 用途 |
|---|---|
| `quantlab init` / `serve` / `health` / `research` | 初始化、网页与 API、健康检查、JupyterLab |
| `quantlab data` | 数据集：`create` `import` `fetch` `list` `show` `head` `export` `compare` `report` |
| `quantlab plugin` | 扩展：`new` `list` |
| `quantlab ml` | 模型：`train` `list` `show` `predict` `drift` `attach` |
| `quantlab strategy` | 策略：`new` `add` `list` `show` `status` `promote` `demote` `retire` `archive` |
| `quantlab backtest` | 回测：`run` `list` `show` `compare` `report` `rerun` `robustness` `portfolio` `golden` |
| `quantlab optimize` | 参数优化：`sweep` `walk-forward` `list` `show` |
| `quantlab paper` | 模拟交易：`order` `cancel` `modify` `bracket` `oco` `orders` `positions` `deploy` `supervise` 等 |
| `quantlab risk` | 风控：`init` `show` `decisions` `kill-switch` |
| `quantlab md` | 实时行情：`snapshot` `stream` `record` |
| `quantlab secret` | 密钥：`set` `status` `delete` |
| `quantlab engine` | 引擎：`probe` `pull` `native-install` |
| `quantlab ops` | 运维：`backup` `resources` `watch` |
| `quantlab ai` | AI 助手（只读和提议） |
| `quantlab live` | 实盘（见第 9 节） |

每个命令都可以加 `--help` 看全部选项，多数可以加 `--json` 输出机器可读的结果。

---

## 11. 常见报错

| 报错 | 原因与处理 |
|---|---|
| `feature set '...' looks ahead` | 因子用到了未来数据。只用滚动窗口和正向的 `shift` |
| `feature set '...' cannot be stored with the model` | 因子代码不能独立运行。只用 numpy / pandas，不要引用笔记本里的变量或其它插件文件 |
| `model kind '...' does classification, but label '...' is a regression label` | 模型种类和标签的任务类型不一致。换标签或换模型 |
| `torch is not installed ...: uv sync --extra dl` | 缺少可选组件 |
| `only N labelled samples; at least 100 are needed` | 数据太短，或 `lookback` / 因子窗口太长 |
| `unknown model kind '...' (available: ...)`，后面跟着 `plugin ... failed to load` | 插件加载失败，按后面的原因修；`quantlab plugin list` 可重现 |
| `... uses classes defined in a notebook and cannot run in a strategy` | 把模型类移到插件文件后重新训练 |
| `is missing or was changed; refusing to load it` | 模型目录里的文件被改动过。重新训练，或从备份恢复 |
| `unknown parameter '...'; declared: [...]` | 回测参数必须先在 `strategy.toml` 的 `[parameters]` 里声明 |
| `QuantLab home ... does not exist; run quantlab init first` | 先运行 `quantlab init`，或检查 `QUANTLAB_HOME` |

---

## 12. 没有验证过的部分

- **实盘**：从未连接真实的 IB Gateway，最近一轮安全修复也没有复审。不要用真钱。
- **GPU 训练**：本机装的是 CPU 版 PyTorch，`device="auto"` 在 GPU 上的行为没有运行过。
- **Docker 引擎里的深度模型**：模型不依赖 QuantLab 这一点已经验证（在一个导入不了 QuantLab 的 Python 进程里加载并预测）。但没有在 LEAN 的 Docker 镜像里实际跑过，镜像里的 PyTorch 版本是否兼容不确定。本机运行方式（native）已在真实 LEAN 上验证。
- **以安装包形式发布的插件**（入口点方式）：加载逻辑有测试，没有用真正安装的第三方包试过。
- **`ml_signal` 模板**：在真实 LEAN 上用合成数据跑通，验证的是流程正确，不是策略有效。
- **网页端**：建策略、运行回测、训练模型、挂模型、建数据集、导入 CSV 都在真实浏览器里对着真实 LEAN 引擎点通过。导入时的文件是用脚本放进页面的，没有经过系统的文件选择框。“从数据源下载”的表单没有在浏览器里实际跑过，只有接口测试。
- **真实行情数据**：这份手册的流程用合成数据验证。Tiingo、盈透等数据源需要你自己的账号。
- 回测结果不代表未来表现。合成数据和样例数据上的任何数字都不是业绩。
