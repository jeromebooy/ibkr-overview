# IBKR 投资总览 (GitHub Pages 自动更新版)

每日美股收盘后由 GitHub Actions 自动运行 `update.py`：
1. 读取 `kay-ledger.csv` 作为交易、出入金、现金与持仓底账（若在仓库 Secrets 中配置了 `IBKR_FLEX_TOKEN` 与 `IBKR_FLEX_QUERY_ID`，则先自动从 IBKR Flex Web Service 拉取最新账单）。
2. 通过 `yfinance`（无需 API Key）拉取持仓股票的最新收盘价，重算当日净值（NAV）、TWR 复利收益率、水下回撤与持仓浮盈。
3. 重新生成 `index.html` 并自动提交发布到 GitHub Pages。

## 可选：配置 IBKR Flex 自动同步
在仓库 **Settings → Secrets and variables → Actions** 中添加以下两个 Secret：
- `IBKR_FLEX_TOKEN`
- `IBKR_FLEX_QUERY_ID`

未配置时，脚本会自动基于仓库内的 `kay-ledger.csv` + `yfinance` 每日收盘价更新。
