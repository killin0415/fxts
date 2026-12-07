const usd = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' })

export function currency(value: string | null | undefined) {
  if (value == null || !/^-?\d+(?:\.\d+)?$/.test(value)) return '—'
  // Intl can format a decimal string directly, including numeric(38,10).
  return usd.format(value as `${number}`)
}

// The offline ledger uses the same ten decimal places as trading. Its inputs
// are fixture prices and amounts rendered by moneyText, never display strings.
const scale = 10n ** 10n
export function units(text: string) {
  const [whole, fraction = ''] = text.split('.')
  return BigInt(whole + fraction.padEnd(10, '0'))
}
export function moneyText(value: bigint) {
  const abs = value < 0n ? -value : value
  return (value < 0n ? '-' : '') + (abs / scale) + '.' + (abs % scale).toString().padStart(10, '0')
}
