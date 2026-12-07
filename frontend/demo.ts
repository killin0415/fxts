import { isValidOrderAmount } from './gateway.ts'
import type { Account, Order, OrderCommand, Quote } from './gateway.ts'
import { moneyText, units } from './money.ts'

const createdAt = '2026-11-27T05:00:00Z'
const accounts: Account[] = [
  { account_id: 'demo-main', alias: '主要帳戶', status: 'active', balance: '25000.00',
    quota: '24891.48', open_orders: 1, used_margin: '108.52', provisioned: true, created_at: createdAt },
  { account_id: 'demo-krm', alias: 'KRM 情境帳戶', status: 'active', balance: '15000.00',
    quota: '5000.00', open_orders: 1, used_margin: '10000.00', provisioned: true, created_at: createdAt },
]

const orders: Order[] = [
  { order_id: 'demo-01', account_id: 'demo-main', symbol: 'EURUSD', side: 'buy',
    amount: 1000, status: 'open', open_price: '1.08520', margin: '108.52',
    created_at: createdAt, close: null },
  { order_id: 'demo-02', account_id: 'demo-main', symbol: 'GBPUSD', side: 'sell',
    amount: 1000, status: 'closed', open_price: '1.26640', margin: '126.64',
    created_at: createdAt, close: { close_id: 'demo-c1', source: 'GATEWAY_USER',
      close_price: '1.26410', balance_change: '2.30', created_at: createdAt } },
  { order_id: 'demo-03', account_id: 'demo-krm', symbol: 'KRMUSD', side: 'buy',
    amount: 1000, status: 'open', open_price: '100.000', margin: '10000.00',
    created_at: createdAt, close: null },
]

// The demo market, priced once: an order in demo mode opens at the ask this table shows,
// so a price that moved between the panel and the order would make the rehearsal's
// expected numbers wrong (README.md, "Day 5 離線彩排").
export const demoQuotes: Array<Omit<Quote, 'timestamp'>> = [
  { symbol: 'EURUSD', bid: '1.08518', ask: '1.08522' },
  { symbol: 'GBPUSD', bid: '1.26410', ask: '1.26416' },
  { symbol: 'KRMUSD', bid: '100.000', ask: '100.030' },
]

function fail(status: number, code: string, message: string) {
  return Response.json({ error: { code, message } }, { status })
}

export type DemoScenario = 'empty' | 'orders-error' | 'order-timeout' | 'order-unconfirmed'

export function createDemoFetch(
  { sessionState = 'active', scenario }: {
    sessionState?: 'active' | 'expired' | 'revoked'; scenario?: DemoScenario;
  } = {},
): typeof fetch {
  let sequence = 0
  let currentTokens: { access_token: string; refresh_token: string } | null = null
  let accessExpired = false
  let nextOrderNumber = 0
  let demoOrders = [...orders]
  const balances = new Map(accounts.map(account => [account.account_id, units(account.balance!)]))
  const queued = new Map<string, Order>()
  let orderReadFailed = false
  let timedOut = false

  function issueTokens() {
    sequence++
    currentTokens = { access_token: 'demo-access-' + sequence, refresh_token: 'demo-refresh-' + sequence }
    return Response.json(currentTokens)
  }

  function accountSnapshot(account: Account): Account {
    const open = demoOrders.filter(order => order.account_id === account.account_id && order.status === 'open')
    const margin = open.reduce((sum, order) => sum + units(order.margin), 0n)
    const balance = balances.get(account.account_id)!
    return { ...account, balance: moneyText(balance), quota: moneyText(balance - margin),
      open_orders: open.length, used_margin: moneyText(margin) }
  }

  function applyQueuedOrder(order: Order) {
    if (order.close) balances.set(order.account_id, balances.get(order.account_id)! + units(order.close.balance_change))
    demoOrders = order.status === 'closed'
      ? demoOrders.map(current => current.order_id === order.order_id ? order : current)
      : [order, ...demoOrders]
  }

  function queueOrder(command: OrderCommand) {
    const account = scenario === 'empty' ? undefined : accounts.find(item => item.account_id === command.account_id)
    if (!account) return fail(404, 'account_not_found', '找不到交易帳戶。')
    const now = new Date().toISOString()
    let result: Order
    if (command.action === 'place') {
      if (!isValidOrderAmount(command.amount) || !['buy', 'sell'].includes(command.side)) {
        return fail(422, 'validation_failed', '請輸入有效的方向與整數數量。')
      }
      const quote = demoQuotes.find(item => item.symbol === command.symbol)
      if (!quote) return fail(422, 'validation_failed', '找不到該幣對的示範報價。')
      const openPrice = command.side === 'buy' ? quote.ask : quote.bid
      const margin = (units(openPrice) * BigInt(command.amount) + 5n) / 10n
      let available = units(accountSnapshot(account).quota!)
      for (const pending of queued.values()) {
        if (pending.account_id === account.account_id && pending.status === 'open') available -= units(pending.margin)
      }
      if (margin > available) {
        return fail(422, 'insufficient_quota', '示範帳戶的可用額度不足。')
      }
      result = {
        order_id: 'demo-trade-' + ++nextOrderNumber, account_id: account.account_id,
        symbol: command.symbol, side: command.side, amount: command.amount,
        status: 'open', open_price: openPrice, margin: moneyText(margin), created_at: now, close: null,
      }
    } else if (command.action === 'close') {
      const order = demoOrders.find(item => item.order_id === command.order_id && item.account_id === account.account_id)
      if (!order || order.status !== 'open' || queued.has(order.order_id)) {
        return fail(404, 'order_not_found', '找不到可平倉的持倉。')
      }
      const quote = demoQuotes.find(item => item.symbol === order.symbol)
      if (!quote) return fail(422, 'validation_failed', '找不到該幣對的示範報價。')
      // This simulator's contract (MESSAGES.md) marks longs at ask and shorts at bid.
      const closePrice = order.side === 'buy' ? quote.ask : quote.bid
      const sign = order.side === 'buy' ? 1n : -1n
      const pnl = sign * (units(closePrice) - units(order.open_price)) * BigInt(order.amount)
      result = { ...order, status: 'closed', close: {
        close_id: 'demo-close-' + ++nextOrderNumber, source: 'GATEWAY_USER', close_price: closePrice,
        balance_change: moneyText(pnl), created_at: now,
      } }
    } else {
      return fail(422, 'validation_failed', '不支援此下單操作。')
    }
    if (scenario === 'order-timeout' && !timedOut) {
      timedOut = true
      applyQueuedOrder(result)
      throw new DOMException('模擬送單回應逾時。', 'TimeoutError')
    }
    if (scenario !== 'order-unconfirmed') queued.set(result.order_id, result)
    return Response.json({ order_id: result.order_id, status: 'pending' }, { status: 202 })
  }

  return async (input, init) => {
    const url = new URL(String(input), 'https://demo.invalid')
    const path = url.pathname.replace(/^\/api(?=\/)/, '')
    if (path === '/auth/login' && init?.method === 'POST') {
      const { username, password } = JSON.parse(String(init.body))
      if (username === 'demo' && password === 'demo') {
        accessExpired = sessionState !== 'active'
        return issueTokens()
      }
      return fail(401, 'invalid_credentials', '試用帳號或密碼不正確。')
    }
    if (path === '/auth/refresh' && init?.method === 'POST') {
      const { refresh_token } = JSON.parse(String(init.body))
      if (!currentTokens || refresh_token !== currentTokens.refresh_token || sessionState === 'revoked') {
        return fail(401, 'refresh_token_invalid', '登入已失效。')
      }
      accessExpired = false
      return issueTokens()
    }
    if (path === '/auth/logout' && init?.method === 'POST') {
      const { refresh_token } = JSON.parse(String(init.body))
      if (currentTokens?.refresh_token === refresh_token) currentTokens = null
      return new Response(null, { status: 204 })
    }
    const authorization = new Headers(init?.headers).get('Authorization')
    if (!authorization) return fail(401, 'missing_authorization', '請先登入。')
    if (!currentTokens || authorization !== 'Bearer ' + currentTokens.access_token) {
      return fail(401, 'token_invalid', '登入已失效。')
    }
    if (accessExpired) return fail(401, 'token_expired', '登入憑證已過期。')
    // The Gateway answers this with the instant of the batch a price arrived in; a demo
    // market has no batches, so it stamps the moment it was asked. The panel's age then
    // reads "now" rather than the date the rest of these fixtures carry.
    if (path === '/quotes') {
      return Response.json({ items: demoQuotes.map(quote => ({ ...quote, timestamp: new Date().toISOString() })) })
    }
    if (path === '/accounts') return Response.json({ items: scenario === 'empty' ? [] : accounts.map(accountSnapshot) })
    if (path === '/orders' && init?.method === 'POST') return queueOrder(JSON.parse(String(init.body)))
    if (path === '/orders') {
      if (scenario === 'orders-error' && !orderReadFailed) {
        orderReadFailed = true
        return fail(503, 'trading_unavailable', '模擬訂單查詢暫時失敗。')
      }
      const accountId = url.searchParams.get('account_id')
      const items = demoOrders.filter(order => order.account_id === accountId)
      for (const [id, order] of queued) {
        if (order.account_id !== accountId) continue
        applyQueuedOrder(order)
        queued.delete(id)
      }
      return Response.json({ items, next_cursor: null })
    }
    return fail(404, 'not_found', '找不到此 API。')
  }
}
