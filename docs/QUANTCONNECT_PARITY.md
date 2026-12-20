# QuantConnect Cloud / LEAN vs QuantLab v2 (Rust Local Edition) 功能对比矩阵

本文档系统对比 **QuantConnect (Cloud + LEAN Engine)** 的核心能力，以及 **QuantLab v2 本地原生 Rust 版本** 的对标实现方案与状态。

| 模块分类 | QuantConnect 核心功能 | QuantLab v2 本地版实现（Rust 原生） | 状态 |
|---|---|---|---|
| **核心回测引擎** | C#/.NET 事件驱动回测引擎 | **Rust 纳秒时钟事件驱动引擎**（单事件微秒级延迟，支持 Tick / 秒 / 分 / 时 / 日全周期） | 已实现 |
| **动态策略运行时** | Python (`pythonnet`) + C# 动态编译 | **双动态运行时（零硬编码）**：<br>1. **Rhai** 内嵌脚本（5–20 μs/event，毫秒级热编译）<br>2. **Python `QCAlgorithm`** 兼容运行时（持久化管道 IPC，30–100 μs/event） | 已实现 |
| **技术指标库** | 100+ 流式内置指标 | **22+ Rust 原生 $O(1)$ 流式指标**：SMA, EMA, DEMA, TEMA, WMA, RSI, Stochastic, Williams %R, CCI, ROC, Momentum, MACD, Bollinger, Keltner, Donchian, ATR, ADX (+DI/-DI), StdDev, VWAP, OBV, Z-Score | 已实现 |
| **多周期合成器** | `Consolidate()` Tick/1m 聚合高周期 Bar | **Rust `BarConsolidator`**：支持在 Tick 或低周期回测中实时合成任意秒/分钟级高周期 K 线并触发 `on_consolidated_bar` | 已实现 |
| **高级订单类型** | Market, Limit, StopMarket, StopLimit, TrailingStop, Combo/Bracket | **全套高级订单**：Market, Limit, Stop, StopLimit, **TrailingStop（移动止损）**, **Bracket / OCO（止盈+止损联动撤单）**, 单笔撤单与改单 | 已实现 |
| **券商与费用模型** | `SetBrokerageModel` (IBKR, Binance, Alpaca...) | **内置券商预设模型**：`InteractiveBrokers`、`BinanceSpot`、`BinanceFutures`、`ZeroCommission`、`Custom`，支持 `Margin` / `Cash` 账户、预热期 `Warmup`、日终/定频调度事件 | 已实现 |
| **组合构建框架** | Algorithm Framework (`Insight`, `PCM`) | 支持多标的权重再平衡 `rebalance_portfolio`、信号洞察与风险平价/等权多资产组合 | 已实现 |
| **绩效与归因报告** | Sharpe, Alpha, Beta, 月度收益表, HTML Report | **机构级 Tearsheet**：CAGR, Sharpe, Sortino, Calmar, **Alpha, Beta, Information Ratio**, **VaR/CVaR (95%/99%)**, Ulcer Index, Expectancy, **完整开平仓回合表 (Round-Trips)**, **月度收益热力矩阵**, Rolling Sharpe, **Rust 独立 HTML 报告导出** | 已实现 |
| **稳健性与蒙特卡洛** | 参数优化 (Grid/Euler) | **Rayon 多核并行优化器**（Grid / Random + Walk-Forward IS/OOS + **2D 参数热力图**）+ **Rust 1,000 次蒙特卡洛 Bootstrap 置信区间模拟** | 已实现 |
| **QuantBook 研究环境** | 云端 Jupyter + `QuantBook` | **纯 Rust 本地 `QuantBook` 研究台**：无需启动外部 Jupyter，网页端秒级计算多资产相关性矩阵、收益率分布/偏度/峰度、任意指标序列叠加可视化 | 已实现 |
| **多策略组合实验室** | Multi-Algorithm / Portfolio 分析 | **Rust 多策略组合实验室 (`Portfolio Lab`)**：自定义权重或逆波动率配权合成多条回测净值、计算策略相关性矩阵与分散化回撤削减 | 已实现 |
| **数据中心** | QC 付费云端数据库 + 本地导入 | 本地 **CSV / Apache Parquet (Snappy)** 上传校验 + **高频毫秒 Tick/Bar 仿真器**（强制标记 `synthetic`）+ **公开历史 K 线抓取器（Binance REST 免 Key 下载）** | 已实现 |
| **实时模拟盘与风控** | Cloud Paper Trading Node | **本地毫秒级 Paper 引擎**：5 档 L2 深度盘口、实时 Tick-to-Order 微秒监控、独立事前风控闸门（单笔/仓位/乌龙指/回撤熔断）+ **一键紧急 Kill Switch** | 已实现 |
| **Object Store** | 云端持久化键值存储 | **本地 SQLite Object Store**：跨回测、研究与模拟盘共享读写 | 已实现 |
| **Web 工作台 UI** | QuantConnect Cloud Web IDE | **可拖拽分栏 Web IDE + `Ctrl+K` 全局命令面板 + 可折叠导航栏 + 内置 API 代码片段抽屉 + Toast 通知系统 + 底部实时遥测状态栏** | 已实现 |

> **边界说明**：QuantConnect 商业付费专有数据库（如 Morningstar 基本面、付费期权链快照、托管机房实盘节点）受第三方商业授权限制，本地版通过开放 CSV/Parquet 导入、免 Key 公开历史接口抓取与可插拔适配器接口予以本地化替代。
