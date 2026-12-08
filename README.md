# 加密市场全景图与重点公链实时终端（公开版）

一个零模拟数据、纯静态托管于 **GitHub Pages** 的加密市场与后量子密码（PQC）投研监测终端。页面内置经校验的最新实盘快照（支持首屏秒开），访客浏览器端直连 DeFiLlama / Hyperliquid L1 / CoinGecko 公共实时接口增量刷新，并由 **GitHub Actions 每 30 分钟** 自动同步一次美股 PQC / 量子算力基本面估值与全量冷/温快照。

## 核心监测模块

1. **一、重点资产实时价格与 7 日曲线看板**：覆盖 BTC / ETH / SOL / BNB / ZEC / HYPE 实时双源行情与 7 日 4h 走势。
2. **二、核心资产去年至今价格曲线（更新至「今」）**：支持分栏独立美元轴与同图叠加对比，内置重大转折事件 ①–⑧ 标注，每 30 秒自动心跳推进终点「今」。
3. **三、加密全赛道全景图与实时资金流向推演**：覆盖链上 TVL 赛道、公链 L1/L2 格局、CoinGecko 市值赛道、Hyperliquid 衍生品 OI 与稳定币净流、PQC 抗量子赛道权重与基于实时数据的自动推演要点。
4. **四、四大重点公链机构深度监测**：实时追踪 Robinhood Chain、Arc（Circle）、Tempo（Stripe × Paradigm）、Hyperliquid L1 + HIP-3（trade.xyz 等 Deployer 分布与热门合约）。
5. **五、后量子密码（PQC）全赛道深度监测**：
   - **细分代币矩阵**：CoinGecko Quantum-Resistant 实时代币行情、市值结构环形图与分层筛选（原生 PQC L1 / 混合已部署 / 隐私迁移路线）。
   - **上市 PQC 与量子公司**：10 家美股公司（`LAES` / `ARQQ` / `BTQ` / `IONQ` / `RGTI` / `QBTS` / `QUBT` / `IBM` / `NET` / `PANW`）股价、多周期涨跌、市值、EV、TTM 营收、营收 YoY、EV/Sales、现金储备与距 52W 高点回撤（由 GitHub Actions 每 30 分钟同步 Yahoo Finance）。
   - **一级未上市标杆 & BGW / 公链迁移**：8 家一级市场未上市 VC 标杆融资基线 + Bitget Wallet（BGW 14 条 EVM 链 EIP-7702 架构）及 ETH / BTC / ZEC / SOL / OKX & Binance 迁移进展。

## 自动化数据更新架构

- `scripts/pqc_equities.py`：无第三方依赖的美股 Yahoo Finance 抓取器（使用标准 Cookie + Crumb 会话流程获取实时行情与基本面估值）。
- `scripts/update_snapshot.py`：并发拉取 DeFiLlama、Hyperliquid L1 / HIP-3、CoinGecko 与 Yahoo Finance，增量合并历史日线并生成 `data/snapshot.json`。
- `scripts/build_public_site.py`：将 `data/snapshot.json` 注入 `src/template.html` 生成 `dist/index.html` 与 `dist/data/snapshot.json`，运行 `node --check` 语法校验并执行全仓库脱敏检查。
- `.github/workflows/deploy-pages.yml`：每 30 分钟自动更新快照、构建 `dist/` 并部署至 GitHub Pages。

## 本地预览与构建

```bash
# 1. 更新实盘快照
python3 scripts/update_snapshot.py --snapshot data/snapshot.json

# 2. 构建 dist/ 并运行语法与脱敏检查
python3 scripts/build_public_site.py

# 3. 本地预览构建产物
python3 -m http.server 8080 --directory dist
```

## 开启 GitHub Pages 托管

1. 将本仓库推送至你的 GitHub 仓库的 `main` 分支。
2. 进入仓库 **Settings → Pages → Build and deployment**，将 **Source** 选择为 **GitHub Actions**。
3. 进入 **Actions** 标签页，触发一次 `Deploy Public Panorama to GitHub Pages`（或随 `main` 分支推送自动执行），部署完成后即可通过 `https://<用户名>.github.io/<仓库名>/` 公开访问。
