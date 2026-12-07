import { useEffect, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { createRoot } from 'react-dom/client'
import { createAuthenticatedGateway, createGateway, GatewayError, isValidOrderAmount, MAX_ORDER_AMOUNT } from './gateway.ts'
import type { Account, Order, OrderCommand, Quote, Session } from './gateway.ts'
import { createDemoFetch } from './demo.ts'
import { currency } from './money.ts'
import './style.css'

const demo = import.meta.env.VITE_DEMO_MODE !== 'false'
const gatewayUrl = import.meta.env.VITE_GATEWAY_URL?.trim() || ''
const params = new URLSearchParams(location.search)
const demoSession = params.get('demoSession')
const demoSessionState = demoSession === 'expired' || demoSession === 'revoked' ? demoSession : 'active'
const demoCase = params.get('demoCase')
const demoScenario = demoCase === 'empty' || demoCase === 'orders-error' ||
  demoCase === 'order-timeout' || demoCase === 'order-unconfirmed' ? demoCase : undefined
const api = demo
  ? createGateway('/api', createDemoFetch({ sessionState: demoSessionState, scenario: demoScenario }))
  : createGateway(gatewayUrl)
const quantity = new Intl.NumberFormat('en-US')

function message(error: unknown) {
  if (error instanceof GatewayError) {
    if (error.code === 'invalid_credentials') return '帳號或密碼不正確。'
    if (error.code === 'scope_missing') return '目前帳號沒有執行這項操作的權限。'
    if (error.code === 'trading_unavailable') return '交易服務目前無法查詢，請稍後重試。'
    if (error.code === 'token_expired') return '登入憑證已過期。請重新查詢持倉，再確認是否送單。'
    return error.message
  }
  if (error instanceof DOMException && error.name === 'TimeoutError') return '連線逾時，請稍後重試。'
  return '無法連線到 Gateway，請確認服務網址和網路連線。'
}

// The Gateway stamps a price with the batch that carried it and drops anything older than
// its own freshness window, so this age says how recent that batch was — never that the
// price is still the market's.
function quoteAge(timestamp: string) {
  const at = Date.parse(timestamp)
  if (Number.isNaN(at)) return '—'
  const seconds = Math.max(0, Math.round((Date.now() - at) / 1000))
  return seconds <= 1 ? '剛剛' : seconds + ' 秒前'
}

function Login({ onLogin, notice }: { onLogin: (session: Session) => void; notice: string }) {
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const configured = demo || Boolean(gatewayUrl)

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (busy || !configured) return
    const data = new FormData(event.currentTarget)
    setBusy(true)
    setError('')
    try {
      onLogin(await api.login(String(data.get('username') ?? '').trim(), String(data.get('password') ?? '')))
    } catch (cause) {
      setError(message(cause))
    } finally {
      setBusy(false)
    }
  }

  return <main className="login-page">
    <section className="login-intro">
      <span className="brand">FX<span>SIM</span></span>
      <h1>外匯交易<br />模擬工作台</h1>
      <p>查看帳戶餘額、可用額度與模擬持倉。</p>
    </section>
    <form className="panel login-form" onSubmit={submit}>
      <h2>登入</h2>
      {demo && <p className="note">示範帳號 <code>demo</code>，密碼 <code>demo</code></p>}
      {notice && <p className="note" role="status">{notice}</p>}
      {!configured && <p role="alert" className="error">請先設定 VITE_GATEWAY_URL。</p>}
      <label>使用者名稱<input name="username" autoComplete="username" required /></label>
      <label>密碼<input name="password" type="password" autoComplete="current-password" required /></label>
      {error && <p className="error" role="alert">{error}</p>}
      <button className="primary" disabled={busy || !configured}>{busy ? '登入中…' : '登入工作台'}</button>
    </form>
  </main>
}

type OrderView = Order['status']

function OrderTable({ orders, view, loading, error, canTrade, highlightedId, onClose }: {
  orders: Order[]; view: OrderView; loading: boolean; error: string; canTrade: boolean;
  highlightedId?: string; onClose: (order: Order) => void;
}) {
  if (loading && !orders.length) return <p role="status" className="note">載入訂單中…</p>
  if (error) return <p className="error" role="alert">{error}</p>
  if (!orders.length) return <p className="note">{view === 'open' ? '這個帳戶目前沒有未平倉部位。' : '這個帳戶目前沒有平倉紀錄。'}</p>

  function closeButton(order: Order) {
    return <button type="button" className="quiet close-position" disabled={!canTrade}
      aria-label={'平倉 ' + order.symbol + ' ' + order.amount}
      onClick={() => onClose(order)}>平倉</button>
  }

  function symbol(order: Order) {
    return <>{order.symbol}{order.order_id === highlightedId &&
      <span className="recent">{view === 'open' ? '剛開倉' : '剛平倉'}</span>}</>
  }

  return <>
    <div className="table-wrap positions-table"><table aria-label={view === 'open' ? '未平倉部位' : '平倉紀錄'}>
      <thead><tr><th>幣對</th><th>方向</th><th>數量</th><th>開倉價</th>
        {view === 'open' ? <th>操作</th> : <><th>平倉價</th><th>已實現損益</th></>}
      </tr></thead>
      <tbody>{orders.map(order => <tr key={order.order_id} className={order.order_id === highlightedId ? 'recent-row' : ''}>
        <th scope="row">{symbol(order)}</th>
        <td>{order.side === 'buy' ? '買入' : '賣出'}</td>
        <td>{quantity.format(order.amount)}</td>
        <td>{order.open_price}</td>
        {view === 'open' ? <td>{closeButton(order)}</td>
          : <><td>{order.close?.close_price ?? '—'}</td><td>{currency(order.close?.balance_change)}</td></>}
      </tr>)}</tbody>
    </table></div>
    <div className="position-cards">{orders.map(order => <article key={order.order_id}
      className={order.order_id === highlightedId ? 'recent-row' : ''}>
      <h3>{symbol(order)}</h3>
      <dl>
        <div><dt>方向</dt><dd>{order.side === 'buy' ? '買入' : '賣出'}</dd></div>
        <div><dt>數量</dt><dd>{quantity.format(order.amount)}</dd></div>
        <div><dt>開倉價</dt><dd>{order.open_price}</dd></div>
        {view === 'closed' && <>
          <div><dt>平倉價</dt><dd>{order.close?.close_price ?? '—'}</dd></div>
          <div><dt>已實現損益</dt><dd>{currency(order.close?.balance_change)}</dd></div>
        </>}
      </dl>
      {view === 'open' && closeButton(order)}
    </article>)}</div>
  </>
}

function CloseDialog({ order, accountName, onClose, onConfirm }: {
  order: Order; accountName: string; onClose: () => void; onConfirm: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => { dialog.current?.showModal() }, [])

  return <dialog ref={dialog} aria-labelledby="close-title" onClose={onClose}>
    <h2 id="close-title">確認平倉</h2>
    <dl className="dialog-summary">
      <div><dt>交易帳戶</dt><dd>{accountName}</dd></div>
      <div><dt>幣對</dt><dd>{order.symbol}</dd></div>
      <div><dt>數量</dt><dd>{quantity.format(order.amount)} 單位</dd></div>
    </dl>
    <div className="dialog-actions">
      <button type="button" className="quiet" autoFocus onClick={() => dialog.current?.close()}>取消</button>
      <button type="button" className="primary" onClick={() => {
        dialog.current?.close()
        onConfirm()
      }}>確認平倉</button>
    </div>
  </dialog>
}

type AuthenticatedGateway = ReturnType<typeof createAuthenticatedGateway>
type TradeNotice =
  | { kind: 'pending'; action: OrderCommand['action']; orderId: string; checks: number }
  | { kind: 'uncertain'; afterAttempt: number; text: string }
  | { kind: 'success'; text: string; orderId: string }
  | { kind: 'error'; text: string }

const maxOrderChecks = 4
// One second is the Gateway's own quote freshness window (`WS_QUOTE_MAX_AGE`): asking more
// often cannot find a newer price, and asking less often shows one the Gateway has already
// stopped holding (docs/adr/fxts_gateway/0018).
const quotePollMs = 1000

function Workbench({ client, onEnd }: { client: AuthenticatedGateway; onEnd: () => void }) {
  const [accounts, setAccounts] = useState<Account[]>([])
  const [accountId, setAccountId] = useState('')
  const [accountError, setAccountError] = useState('')
  const [accountsLoading, setAccountsLoading] = useState(true)
  const [orderState, setOrderState] = useState<{ id: string; items: Order[]; error: string; attempt: number } | null>(null)
  const [loggingOut, setLoggingOut] = useState(false)
  const [accountsAttempt, setAccountsAttempt] = useState(0)
  const [ordersAttempt, setOrdersAttempt] = useState(0)
  const submitting = useRef(false)
  const [busy, setBusy] = useState(false)
  const [trades, setTrades] = useState<Partial<Record<string, TradeNotice>>>({})
  const [orderView, setOrderView] = useState<OrderView>('open')
  const [closeOrder, setCloseOrder] = useState<Order | null>(null)
  // `answered` is what separates "nothing has been asked yet" from a market with no
  // prices: the second is a real answer the Gateway gives when no batch has arrived
  // inside its freshness window, and the page should say so rather than look stuck.
  const [quotes, setQuotes] = useState<{ items: Quote[]; error: string; answered: boolean }>(
    { items: [], error: '', answered: false })
  const account = accounts.find(item => item.account_id === accountId)
  const currentOrders = orderState?.id === accountId ? orderState : null
  const ordersLoading = !currentOrders || currentOrders.attempt !== ordersAttempt
  const trade = trades[accountId]
  const symbols = quotes.items.map(item => item.symbol)
  const canTrade = Boolean(account?.provisioned && account.status === 'active' &&
    !busy && !loggingOut && trade?.kind !== 'pending' && trade?.kind !== 'uncertain')

  useEffect(() => {
    let active = true
    client.accounts().then(result => {
      if (!active) return
      setAccounts(result.items)
      setAccountId(selected => result.items.some(item => item.account_id === selected)
        ? selected : result.items[0]?.account_id ?? '')
    }).catch(error => {
      if (active) setAccountError(message(error))
    }).finally(() => {
      if (active) setAccountsLoading(false)
    })
    return () => { active = false }
  }, [client, accountsAttempt])

  useEffect(() => {
    if (!accountId || !account?.provisioned) return
    let active = true
    client.orders(accountId).then(result => {
      if (active) setOrderState({ id: accountId, items: result.items, error: '', attempt: ordersAttempt })
    }).catch(error => {
      if (active) setOrderState({ id: accountId, items: [], error: message(error), attempt: ordersAttempt })
    })
    return () => { active = false }
  }, [accountId, account?.provisioned, client, ordersAttempt])

  useEffect(() => {
    let active = true
    let pending = false

    async function poll() {
      if (pending) return                 // a slow answer is not worth a second one
      pending = true
      try {
        const result = await client.quotes()
        if (active) setQuotes({ items: result.items, error: '', answered: true })
      } catch (cause) {
        // A poll that ended because the session did is not a market failure, and the page
        // is already going back to the login form.
        if (!active || (cause instanceof GatewayError && cause.code === 'session_ended')) return
        // Prices already on screen stay there beside the failure: each carries the batch
        // it came from, so its age says what is being shown rather than implying it is live.
        if (active) setQuotes(previous => ({ ...previous, error: message(cause), answered: true }))
      } finally {
        pending = false
      }
    }

    void poll()
    const timer = window.setInterval(() => void poll(), quotePollMs)
    return () => { active = false; window.clearInterval(timer) }
  }, [client])

  useEffect(() => {
    if (trade?.kind !== 'pending' || !currentOrders || ordersLoading) return
    const order = currentOrders.items.find(item => item.order_id === trade.orderId)
    if (order && (trade.action === 'place' || order.status === 'closed')) {
      const text = trade.action === 'place' ? '開倉已確認。' : '平倉已確認。'
      setTrades(previous => ({ ...previous, [accountId]: { kind: 'success', text, orderId: order.order_id } }))
      setOrderView(order.status)
      setAccountsAttempt(attempt => attempt + 1)
      return
    }
    if (trade.checks >= maxOrderChecks) return

    const timer = window.setTimeout(() => {
      setTrades(previous => previous[accountId] === trade
        ? { ...previous, [accountId]: { ...trade, checks: trade.checks + 1 } } : previous)
      setOrdersAttempt(attempt => attempt + 1)
    }, 800)
    return () => window.clearTimeout(timer)
  }, [trade, currentOrders, ordersLoading, accountId])

  function reloadOrders() {
    setOrdersAttempt(attempt => attempt + 1)
  }

  async function sendOrder(command: OrderCommand) {
    if (!canTrade || submitting.current) return
    submitting.current = true
    setBusy(true)
    const id = command.account_id
    setTrades(previous => ({ ...previous, [id]: undefined }))
    try {
      const result = await client.submitOrder(command)
      setTrades(previous => ({ ...previous, [id]: {
        kind: 'pending', action: command.action, orderId: result.order_id, checks: 0,
      } }))
      reloadOrders()
    } catch (error) {
      const uncertain = !(error instanceof GatewayError) || error.status >= 500
      const timeout = error instanceof DOMException && error.name === 'TimeoutError'
      const text = (timeout ? '送單回應逾時，結果不明。' : '送單結果不明。') +
        '請重新查詢並核對持倉，再決定是否送新單。'
      setTrades(previous => ({ ...previous, [id]: uncertain
        ? { kind: 'uncertain', afterAttempt: ordersAttempt, text }
        : { kind: 'error', text: message(error) },
      }))
    } finally {
      submitting.current = false
      setBusy(false)
    }
  }

  function place(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const fields = new FormData(event.currentTarget)
    const amount = Number(fields.get('amount'))
    const symbol = String(fields.get('symbol') ?? '').trim().toUpperCase()
    const side = fields.get('side')
    if (!isValidOrderAmount(amount) || !/^[A-Z]{6,9}$/.test(symbol) || (side !== 'buy' && side !== 'sell')) {
      setTrades(previous => ({ ...previous, [accountId]: { kind: 'error', text: '請輸入有效的幣對、方向與整數數量。' } }))
      return
    }
    void sendOrder({ action: 'place', account_id: accountId, symbol, side, amount })
  }

  async function logout() {
    setLoggingOut(true)
    try {
      await client.logout()
    } catch {
      // Clear the in-memory session even if the server is unreachable.
    } finally {
      onEnd()
    }
  }

  return <>
    <header className="topbar">
      <div className="topbar-inner">
        <div className="identity"><span className="brand">FX<span>SIM</span></span><h1>交易工作台</h1></div>
        <div className="topbar-actions">
          {demo && <span className="mode">模擬模式</span>}
          {accounts.length > 0 && <label className="account-picker"><span className="visually-hidden">交易帳戶</span>
          <select value={accountId} disabled={busy} onChange={event => {
            setOrderState(null)
            setOrderView('open')
            setAccountId(event.target.value)
          }}>
            {accounts.map(item => <option key={item.account_id} value={item.account_id}>{item.alias}</option>)}
          </select>
          </label>}
          <button className="quiet" onClick={() => void logout()} disabled={loggingOut || busy}>登出</button>
        </div>
      </div>
    </header>
    <main className="workbench">
      {accountsLoading && <p role="status" className="note">載入帳戶中…</p>}
      {accountError && <div>
        <p className="error" role="alert">{accountError}</p>
        <button className="quiet" onClick={() => {
          setAccountError('')
          setAccountsLoading(true)
          setAccountsAttempt(attempt => attempt + 1)
        }}>重試查詢帳戶</button>
      </div>}
      {!accountsLoading && !accountError && !accounts.length && <p className="note">沒有已綁定的交易帳戶。</p>}
      {account && !account.provisioned && <p className="note">這個帳戶正在等待 Trading 配置。</p>}
      <section className="panel summary" aria-label="帳戶摘要">
        <div className="stat"><span>帳戶餘額</span><strong>{currency(account?.balance)}</strong></div>
        <div className="stat"><span>可用額度</span><strong>{currency(account?.quota)}</strong></div>
        <div className="stat"><span>已用保證金</span><strong>{currency(account?.used_margin)}</strong></div>
      </section>
      <div className="workspace-grid">
        <section className="panel section">
          <h2>{demo ? '示範報價' : '行情'}</h2>
          {quotes.error && <p className="error" role="alert">{quotes.error}</p>}
          {quotes.items.length > 0 ? <table aria-label={demo ? '示範報價' : '報價'}>
            <thead><tr><th>幣對</th><th>Bid</th><th>Ask</th><th>更新</th></tr></thead>
            <tbody>{quotes.items.map(quote => <tr key={quote.symbol}>
              <th scope="row">{quote.symbol}</th><td>{quote.bid}</td><td>{quote.ask}</td>
              <td>{quoteAge(quote.timestamp)}</td>
            </tr>)}</tbody>
          </table> : <p className="note" role="status">{!quotes.answered ? '查詢報價中…'
            : quotes.error ? '目前畫面沒有可顯示的報價。'
            : '目前沒有可用的報價：最近一個報價新鮮度窗口內沒有收到任何價格。'}</p>}
        </section>
        <section className="panel section">
          <h2>市價下單</h2>
          <form onSubmit={place}>
            <fieldset disabled={!canTrade}>
              {/* The symbols to choose from are the ones the market is currently pricing;
                  with nothing quoted there is nothing to pick, so the field stays a text
                  input rather than an empty select. */}
              <label>幣對{symbols.length ? <select name="symbol" defaultValue={symbols[0]} required>
                {symbols.map(symbol => <option key={symbol}>{symbol}</option>)}
              </select> : <input name="symbol" placeholder="EURUSD" maxLength={9} autoCapitalize="characters" required />}</label>
              <fieldset className="direction">
                <legend>方向</legend>
                <div className="side-options">
                  <label><input type="radio" name="side" value="buy" defaultChecked /><span>買入</span></label>
                  <label><input type="radio" name="side" value="sell" /><span>賣出</span></label>
                </div>
              </fieldset>
              <label>數量<input name="amount" type="number" min={1} max={MAX_ORDER_AMOUNT} step={1} placeholder="1000" required /></label>
              <button className="primary">{busy ? '送出中…' : '送出訂單'}</button>
            </fieldset>
          </form>
          {trade?.kind === 'error' && <p className="trade-notice error" role="alert">{trade.text}</p>}
          {trade?.kind === 'uncertain' && <div className="trade-notice">
            <p className="error" role="alert">{trade.text}</p>
            <button type="button" className="quiet"
              disabled={!currentOrders || Boolean(currentOrders.error) || currentOrders.attempt <= trade.afterAttempt}
              onClick={() => setTrades(previous => ({ ...previous, [accountId]: undefined }))}>
              已核對持倉，解除鎖定
            </button>
          </div>}
          {trade?.kind === 'success' && <p className="trade-notice success" role="status">{trade.text}</p>}
          {trade?.kind === 'pending' && <div className="trade-notice">
            <p className="note" role="status">{trade.checks < maxOrderChecks
              ? '已送出，等待交易結果。'
              : '交易結果尚未確認，可稍後重新查詢。'}</p>
            {trade.checks >= maxOrderChecks && <button type="button" className="quiet" onClick={() => {
              setTrades(previous => ({ ...previous, [accountId]: undefined }))
            }}>關閉等待提示</button>}
          </div>}
        </section>
      </div>
      <section className="panel section">
        <div className="section-header">
          <h2>持倉與紀錄</h2>
          {account?.provisioned && <button className="quiet" disabled={ordersLoading}
            onClick={() => {
              reloadOrders()
              if (trade?.kind === 'uncertain') setAccountsAttempt(attempt => attempt + 1)
            }}>重新查詢</button>}
        </div>
        {account?.provisioned ? <>
          <div className="view-switch" role="group" aria-label="訂單檢視">
            <button type="button" aria-pressed={orderView === 'open'} onClick={() => setOrderView('open')}>未平倉</button>
            <button type="button" aria-pressed={orderView === 'closed'} onClick={() => setOrderView('closed')}>平倉紀錄</button>
          </div>
          <OrderTable orders={(currentOrders?.items ?? []).filter(order => order.status === orderView)}
            view={orderView} loading={ordersLoading} error={ordersLoading ? '' : currentOrders?.error ?? ''}
            canTrade={canTrade} highlightedId={trade?.kind === 'success' ? trade.orderId : undefined}
            onClose={setCloseOrder} />
        </>
          : <p className="note">已配置的交易帳戶才會顯示訂單。</p>}
      </section>
    </main>
    {closeOrder && <CloseDialog order={closeOrder} accountName={account?.alias ?? closeOrder.account_id}
      onClose={() => setCloseOrder(null)}
      onConfirm={() => {
        setCloseOrder(null)
        void sendOrder({ action: 'close', account_id: closeOrder.account_id, order_id: closeOrder.order_id })
      }} />}
  </>
}

function App() {
  const [client, setClient] = useState<AuthenticatedGateway | null>(null)
  const [notice, setNotice] = useState('')

  function startSession(session: Session) {
    setNotice('')
    setClient(createAuthenticatedGateway(api, session, () => {
      setNotice('登入已失效，請重新登入。')
      setClient(null)
    }))
  }

  useEffect(() => {
    const path = client ? '/trade' : '/login'
    if (location.pathname !== path) history.replaceState(null, '', path + location.search)
  }, [client])

  return client ? <Workbench client={client} onEnd={() => setClient(null)} />
    : <Login onLogin={startSession} notice={notice} />
}

createRoot(document.getElementById('root')!).render(<App />)
