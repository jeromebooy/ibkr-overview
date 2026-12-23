# IBKR 投资总览 (GitHub Pages 自动更新版 · v11)

通过工作流触发 `update.py` 完成每日美股收盘与 IBKR Flex 官方对账更新：
1. **隐私优先同步**：从 IBKR Flex Web Service 拉取最新账单后，入库前自动脱敏个人身份字段（姓名、生日、邮箱、住址、完整账号 ID）并裁剪无用段落，无损合并至 `kay-ledger.csv`。
2. **双时段行情更新（含 NYSE 休市日历）**：
   - 早班（北京时间 `07:07`）：美股收盘后用 `yfinance` 并发拉取正式收盘价（严格美东 `16:05` 后），先更新净值、TWR、回撤与期权当日盈亏。
   - 晚班（北京时间 `15:07`）：IBKR Flex 结算完成后自动以官方账单作为权威源覆盖校准。
3. **仅发布 `dist/` 静态站**：通过 `actions/deploy-pages` 仅发布 `dist/index.html`、`dist/ledger.json`（懒加载）、预编译 `dist/styles.css` 与 `dist/favicon.svg`，不在网页根路径暴露底账 CSV。

## 仓库 Secrets 配置
在 **Settings → Secrets and variables → Actions** 中配置：
- `IBKR_FLEX_TOKEN`
- `IBKR_FLEX_QUERY_ID`
