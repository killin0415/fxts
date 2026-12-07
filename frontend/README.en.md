# FX Trading Simulator Frontend

[繁體中文](README.md)

The frontend uses a simulated Gateway by default. You can sign in, switch trading accounts, view balances and orders, and open or close positions at market prices. Quotes are static demo data. Reloading the page resets the simulated state.

## Run locally

Use Node.js 22.12 or a later 22.x release.

```sh
npm ci
npm run dev
```

Open the `Local:` URL printed in the terminal. The demo username and password are both `demo`. After signing in, use the account selector to switch between **主要帳戶** (Main account) and **KRM 情境帳戶** (KRM scenario account). Select **登出** (Sign out) to return to the sign-in page.

The interface is in Traditional Chinese. The steps below include the labels shown on screen.

## Day 5 offline rehearsal

1. Sign in with `demo` / `demo` and select **主要帳戶** (Main account).
2. Select EURUSD and **買入** (Buy), enter `2000`, and click **送出訂單** (Submit order). The screen first shows that the request is awaiting a result. About a second later it confirms the open position. Available quota falls from USD 24,891.48 to USD 24,674.44.
3. Under **未平倉** (Open positions), find the 2,000-unit EURUSD position marked **剛開倉** (Just opened). Click **平倉** (Close position), verify the account, currency pair, and amount, then click **確認平倉** (Confirm close). The app switches to **平倉紀錄** (Closed positions) and highlights the position. Realized P&L is USD 0.00 and available quota is USD 24,891.48.
4. If a submitted order does not appear in time, its result stays unconfirmed. Click **重新查詢** (Refresh orders). If the submit request failed to return a result, check the order list before deciding whether to submit another order.

## Day 4 UI checks

Open each scenario from the browser address bar. If Vite prints `http://localhost:5173/`, the empty-account URL is `http://localhost:5173/?demoCase=empty`. Use `demo` / `demo` unless the test specifies otherwise. These parameters only affect demo mode. Remove them and reload to restore the default scenario.

| Scenario | What to do | What to expect |
| --- | --- | --- |
| Wrong password | Open the default URL and enter `demo` / `wrong`. | The sign-in page displays an invalid-credentials message. |
| Expired access token | Open `?demoSession=expired` and sign in. | The token refreshes automatically and the account and order lists load. |
| Rejected refresh token | Open `?demoSession=revoked` and sign in. | The app returns to the sign-in page and asks you to sign in again. |
| No trading accounts | Open `?demoCase=empty` and sign in. | The app indicates that no trading account is linked and disables order submission. |
| Temporary order query failure | Open `?demoCase=orders-error`, sign in, and click **重新查詢** (Refresh orders). | The first query shows an error. The order list loads after you retry. |
| Invalid amount and insufficient quota | Open the default URL and select the main account. Try `1.5`, then try to buy `1000000` EURUSD. | The form rejects fractions. The larger order shows an insufficient-quota message and creates no position. |
| Duplicate submission | Open the default URL and click **送出訂單** twice quickly for a 2,000-unit EURUSD buy. | Submission is disabled while the result is pending. Only one 2,000-unit position is created. |
| Order response timeout | Open `?demoCase=order-timeout`, buy 2,000 EURUSD, and click **重新查詢**. | The app reports an unknown result and locks order submission. One position appears after the refresh. Click **已核對持倉，解除鎖定** (I checked my positions, unlock trading) to enable submission again. |
| Accepted order with an unknown result | Open `?demoCase=order-unconfirmed` and buy 2,000 EURUSD. | The app shows the request was sent, then reports that the result is unconfirmed. No new position appears. |
| Mobile layout | In Chrome DevTools, use a viewport around 390 px wide. | The summary, quotes, and ticket stack vertically. Positions have their own cards with visible close buttons, and the page does not scroll horizontally. |
| Cancel a close with the keyboard | Focus a **平倉** (Close position) button, press Enter, then press Escape. | The dialog initially focuses **取消** (Cancel). Escape dismisses it, leaves the position open, and restores focus to the original button. |

```sh
npm test
npm run build
```

## Gateway integration

Once a local Gateway is running, execute the following from the frontend directory:

```sh
npm run dev:gateway
```

Vite proxies `/api/*` to `http://127.0.0.1:8080` so the browser can keep using the frontend origin. This command starts the frontend only. To start the backend, follow the [FXTS backend README](../README.md#getting-a-stack-up) and use Go 1.27.3.

To use a team test Gateway, create a Git-ignored `.env.gateway.local` file with its API base URL, then restart `npm run dev:gateway`:

```dotenv
FXTS_DEV_GATEWAY_TARGET=https://gateway.example.com
```

Use the API port, which defaults to 8080. Port 8084 is for operational endpoints such as health checks. The regular `npm run dev` command still uses demo data by default. For deployment, route the API through a same-origin proxy, or configure a browser-accessible Gateway with the appropriate cross-origin permissions. The Vite proxy is for local development.

The API client supports sign-in, token refresh, sign-out, accounts, the first page of orders for the selected account, the quote snapshot, and open and close requests through `POST /orders`. When reads return `401 token_expired`, concurrent requests share one refresh and each read retries once. Order submissions are sent once. After a `202 pending` response, the frontend makes a limited number of REST queries to confirm the outcome. A rejected order without a stored record or a result outside the first page may remain unconfirmed.

Tokens are held in memory. Reloading the page requires signing in again. Trading accounts are provisioned using the Gateway's operator tool. Quotes are polled from `GET /quotes` once a second: a browser cannot send an Authorization header during a WebSocket handshake, so this endpoint is the only way a page can read a price (`docs/adr/fxts_gateway/0018`). Live events over the two WebSocket endpoints still need a browser-compatible setup the team has to settle.

## Backend acceptance checklist

- [ ] Confirm the frontend can reach the team test Gateway and that the proxy or cross-origin configuration works.
- [ ] Get a test user with a provisioned trading account, available quota, and permission to submit orders. Confirm that at least one currency pair has a running quote feed.
- [ ] In Gateway mode, sign in, load the account, submit a market order, verify the new position, close it, verify the close, and sign out. Record the pair and order ID for reconciliation with the backend team.
- [ ] Live quotes use `GET /quotes`, polled once a second; the quote source has to keep publishing `fx.quotes`, or the list empties once the freshness window passes.
- [ ] For live rejection details or a KRM liquidation demo, confirm the browser streaming setup.

Keep test passwords and tokens out of environment files and the repository. See the [Gateway README](../backend/fxts_gateway/README.md) and [Gateway API contract](../docs/fxts_gateway/API.md).
