import assert from 'node:assert/strict'
import test from 'node:test'
import { createAuthenticatedGateway, createGateway } from './gateway.ts'
import { createDemoFetch } from './demo.ts'
import { currency } from './money.ts'

test('USD display preserves cents beyond the binary float precision limit', () => {
  assert.equal(currency('9007199254740993.0100000000'), '$9,007,199,254,740,993.01')
  assert.equal(currency('-0.0050000000'), '-$0.01')
  assert.equal(currency(null), '—')
})

test('demo login returns accounts and isolates orders by selected account', async () => {
  const api = createGateway('/api', createDemoFetch())
  const session = await api.login('demo', 'demo')
  const accounts = await api.accounts(session.access_token)
  assert.equal(accounts.items.length, 2)
  const first = await api.orders(session.access_token, accounts.items[0].account_id)
  const second = await api.orders(session.access_token, accounts.items[1].account_id)
  assert.deepEqual(first.items.map(order => order.symbol), ['EURUSD', 'GBPUSD'])
  assert.deepEqual(second.items.map(order => order.symbol), ['KRMUSD'])
})

test('bad credentials expose the Gateway error code', async () => {
  const api = createGateway('/api', createDemoFetch())
  await assert.rejects(api.login('demo', 'wrong'), { code: 'invalid_credentials', status: 401 })
})

test('order requests use the selected id and send a bearer token', async () => {
  const api = createGateway('https://gateway.example/', async (input, init) => {
    assert.equal(String(input), 'https://gateway.example/orders?account_id=selected')
    assert.equal(new Headers(init?.headers).get('Authorization'), 'Bearer test-token')
    return Response.json({ items: [], next_cursor: null })
  })
  assert.deepEqual(await api.orders('test-token', 'selected'), { items: [], next_cursor: null })
})

test('concurrent expired reads share one refresh and retry with the rotated token', async () => {
  const transport = createDemoFetch({ sessionState: 'expired' })
  let refreshes = 0
  const api = createGateway('/api', (input, init) => {
    if (String(input).endsWith('/auth/refresh')) refreshes++
    return transport(input, init)
  })
  const session = await api.login('demo', 'demo')
  const client = createAuthenticatedGateway(api, session, () => assert.fail('session was cleared'))
  const [accounts, orders] = await Promise.all([client.accounts(), client.orders('demo-main')])
  assert.equal(accounts.items.length, 2)
  assert.equal(orders.items.length, 2)
  assert.equal(refreshes, 1)
  await client.accounts()
  assert.equal(refreshes, 1)
  await client.logout()
  await assert.rejects(client.accounts(), { code: 'session_ended' })
})

test('an expired session with a revoked refresh returns to login only once', async () => {
  const api = createGateway('/api', createDemoFetch({ sessionState: 'revoked' }))
  const session = await api.login('demo', 'demo')
  let ended = 0
  const client = createAuthenticatedGateway(api, session, () => { ended++ })
  const results = await Promise.allSettled([client.accounts(), client.orders('demo-main')])
  assert.deepEqual(results.map(result => result.status), ['rejected', 'rejected'])
  assert.equal(ended, 1)
})

test('a denied permission is reported without attempting a refresh', async () => {
  const api = createGateway('/api', async input => {
    assert.equal(String(input), '/api/accounts')
    return Response.json({ error: { code: 'scope_missing', message: 'missing scope' } }, { status: 403 })
  })
  const client = createAuthenticatedGateway(api, { access_token: 'x', refresh_token: 'y' },
    () => assert.fail('session was cleared'))
  await assert.rejects(client.accounts(), { status: 403, code: 'scope_missing' })
})

test('an accepted demo order can be found after processing and then closed', async () => {
  const api = createGateway('/api', createDemoFetch())
  const session = await api.login('demo', 'demo')
  const client = createAuthenticatedGateway(api, session, () => assert.fail('session was cleared'))
  const placed = await client.submitOrder({ action: 'place', account_id: 'demo-main',
    symbol: 'EURUSD', side: 'buy', amount: 2000 })
  assert.equal(placed.status, 'pending')
  const read = async () => (await client.orders('demo-main')).items.find(order => order.order_id === placed.order_id)
  assert.equal(await read(), undefined)
  assert.equal((await read())?.status, 'open')
  assert.equal((await read())?.open_price, '1.08522')
  assert.equal((await client.orders('demo-krm')).items.some(order => order.order_id === placed.order_id), false)
  assert.deepEqual(await client.submitOrder({ action: 'close', account_id: 'demo-main',
    order_id: placed.order_id }), placed)
  assert.equal((await read())?.status, 'open')
  assert.equal((await read())?.status, 'closed')
  assert.equal((await read())?.close?.close_price, '1.08522',
    'trading closes a long at ask; the fixed demo market has not moved')
  assert.equal(Number((await read())?.close?.balance_change), 0)
})

test('accepted demo orders reserve collateral even before the list is polled', async () => {
  const api = createGateway('/api', createDemoFetch())
  const { access_token: token } = await api.login('demo', 'demo')
  const command = { action: 'place', account_id: 'demo-main', symbol: 'EURUSD',
    side: 'buy', amount: 200000 } as const
  await api.submitOrder(token, command)
  await assert.rejects(api.submitOrder(token, command), { code: 'insufficient_quota' })
})

test('demo uses the ledger scale for sub-cent collateral and closes a short at bid', async () => {
  const api = createGateway('/api', createDemoFetch())
  const { access_token: token } = await api.login('demo', 'demo')
  const account = async () => (await api.accounts(token)).items[0]
  const before = await account()
  const receipt = await api.submitOrder(token, { action: 'place', account_id: before.account_id,
    symbol: 'GBPUSD', side: 'sell', amount: 1 })
  await api.orders(token, before.account_id)
  const placed = (await api.orders(token, before.account_id)).items.find(o => o.order_id === receipt.order_id)!
  assert.equal(placed.margin, '0.1264100000')
  await api.submitOrder(token, { action: 'close', account_id: before.account_id, order_id: receipt.order_id })
  await api.orders(token, before.account_id)
  const closed = (await api.orders(token, before.account_id)).items.find(o => o.order_id === receipt.order_id)!
  assert.equal(closed.close?.close_price, '1.26410')
  assert.deepEqual(await account(), before)
})

test('placing an order rejects fractional quantities', async () => {
  const api = createGateway('/api', createDemoFetch())
  const session = await api.login('demo', 'demo')
  const client = createAuthenticatedGateway(api, session, () => assert.fail('session was cleared'))
  await assert.rejects(client.submitOrder({ action: 'place', account_id: 'demo-main',
    symbol: 'EURUSD', side: 'buy', amount: 1.5 }), { code: 'validation_failed' })
})

test('a failed transport does not replay the order mutation', async () => {
  let calls = 0
  const api = createGateway('/api', async (input, init) => {
    calls++
    assert.equal(String(input), '/api/orders')
    assert.equal(init?.method, 'POST')
    assert.deepEqual(JSON.parse(String(init?.body)),
      { action: 'close', account_id: 'selected', order_id: 'position' })
    throw new TypeError('network down')
  })
  const client = createAuthenticatedGateway(api, { access_token: 'x', refresh_token: 'y' },
    () => assert.fail('session was cleared'))
  await assert.rejects(client.submitOrder({ action: 'close', account_id: 'selected', order_id: 'position' }),
    { message: 'network down' })
  assert.equal(calls, 1)
})

test('an empty demo account listing returns no trading accounts', async () => {
  const api = createGateway('/api', createDemoFetch({ scenario: 'empty' }))
  const session = await api.login('demo', 'demo')
  assert.deepEqual(await api.accounts(session.access_token), { items: [] })
})

test('a temporary orders outage can recover on the next read', async () => {
  const api = createGateway('/api', createDemoFetch({ scenario: 'orders-error' }))
  const session = await api.login('demo', 'demo')
  await assert.rejects(api.orders(session.access_token, 'demo-main'),
    { status: 503, code: 'trading_unavailable' })
  assert.equal((await api.orders(session.access_token, 'demo-main')).items.length, 2)
})

test('when the order response times out, the submitted order may still exist exactly once', async () => {
  const api = createGateway('/api', createDemoFetch({ scenario: 'order-timeout' }))
  const session = await api.login('demo', 'demo')
  const client = createAuthenticatedGateway(api, session, () => assert.fail('session was cleared'))
  await assert.rejects(client.submitOrder({
    action: 'place', account_id: 'demo-main', symbol: 'EURUSD', side: 'buy', amount: 3000,
  }), { name: 'TimeoutError' })
  const orders = (await client.orders('demo-main')).items.filter(order => order.amount === 3000)
  assert.equal(orders.length, 1)
  assert.equal(orders[0]?.status, 'open')
})

test('an acknowledged order can remain unconfirmed by the REST list', async () => {
  const api = createGateway('/api', createDemoFetch({ scenario: 'order-unconfirmed' }))
  const { access_token } = await api.login('demo', 'demo')
  const receipt = await api.submitOrder(access_token, { action: 'place', account_id: 'demo-main',
    symbol: 'EURUSD', side: 'buy', amount: 3000 })
  assert.equal(receipt.status, 'pending')
  for (let read = 0; read < 5; read++) {
    const { items } = await api.orders(access_token, 'demo-main')
    assert.equal(items.some(order => order.order_id === receipt.order_id), false)
  }
})

test('the quotes a page shows are the prices an order is opened at', async () => {
  const api = createGateway('/api', createDemoFetch())
  const session = await api.login('demo', 'demo')
  const market = await api.quotes(session.access_token)
  assert.deepEqual(market.items.map(quote => quote.symbol), ['EURUSD', 'GBPUSD', 'KRMUSD'])
  assert.ok(market.items.every(quote => Number.isFinite(Date.parse(quote.timestamp))),
    'every quote carries the instant it was priced, which is how a caller tells a stale one')

  const client = createAuthenticatedGateway(api, session, () => assert.fail('session was cleared'))
  const placed = await client.submitOrder({ action: 'place', account_id: 'demo-main',
    symbol: 'EURUSD', side: 'buy', amount: 1000 })
  const read = async () => (await client.orders('demo-main')).items.find(order => order.order_id === placed.order_id)
  await read()
  assert.equal((await read())?.open_price, market.items[0]?.ask)
})

test('quotes are read from the configured base with a bearer token', async () => {
  const api = createGateway('https://gateway.example/', async (input, init) => {
    assert.equal(String(input), 'https://gateway.example/quotes')
    assert.equal(new Headers(init?.headers).get('Authorization'), 'Bearer test-token')
    assert.equal(init?.method, 'GET')
    return Response.json({ items: [{ symbol: 'EURUSD', bid: '1.0840000000', ask: '1.0850000000',
      timestamp: '2026-11-29T14:14:08.775611157Z' }] })
  })
  const market = await api.quotes('test-token')
  assert.deepEqual(market.items, [{ symbol: 'EURUSD', bid: '1.0840000000', ask: '1.0850000000',
    timestamp: '2026-11-29T14:14:08.775611157Z' }])
})

test('an empty quote list is an answer, not a failure', async () => {
  const api = createGateway('/api', async () => Response.json({ items: [] }))
  assert.deepEqual(await api.quotes('test-token'), { items: [] })
})

test('a quote read without a token is refused the way the Gateway refuses it', async () => {
  const api = createGateway('/api', createDemoFetch())
  await assert.rejects(api.quotes(''), { status: 401, code: 'missing_authorization' })
})

test('a quote poll shares the refresh an expired token needs', async () => {
  const transport = createDemoFetch({ sessionState: 'expired' })
  let refreshes = 0
  const api = createGateway('/api', (input, init) => {
    if (String(input).endsWith('/auth/refresh')) refreshes++
    return transport(input, init)
  })
  const session = await api.login('demo', 'demo')
  const client = createAuthenticatedGateway(api, session, () => assert.fail('session was cleared'))
  const [accounts, market] = await Promise.all([client.accounts(), client.quotes()])
  assert.equal(accounts.items.length, 2)
  assert.equal(market.items.length, 3)
  assert.equal(refreshes, 1)
})
