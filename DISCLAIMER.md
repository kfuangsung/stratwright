# ⚠️ Disclaimer

**Read this in full before you use stratwright. By using it, you accept all
of it.**

## Not financial advice

stratwright is software for research and education. Nothing in this
repository is financial, investment, legal or tax advice, or a
recommendation to buy, sell or hold any security, option, cryptocurrency or
other instrument. The reference strategies are textbook examples, chosen
because they are simple, not because they make money.

## No warranty

stratwright is provided **"as is", without warranty of any kind**, express
or implied, as stated in both of its licenses ([MIT](LICENSE-MIT),
[Apache-2.0](LICENSE-APACHE)). In no event shall the authors or copyright
holders be liable for any claim, damages, trading losses or other
liability arising from the software or its use.

## Trading risk

- Trading, and especially trading options, leveraged products and
  cryptocurrency, carries a **high risk of loss**. You can lose more than
  you invest.
- **Backtest and paper results do not predict live results.** Simulated
  fills, fees, latency and liquidity are models, and models are wrong.
- Markets, venues and their APIs change without notice. Orders can be
  rejected, delayed, partially filled, or filled at prices you did not
  expect.

## Software risk

- stratwright is **experimental**. Its `live` command has **never traded
  real money**. Its Kraken adapter has **never placed a real order**.
- Bugs, outages, network failures, clock errors or misconfiguration can
  cause orders to be **sent, duplicated, left open, or not cancelled**, and
  positions to be opened or left unhedged.
- The paper caps, kill switch, reconciler and other safety rails reduce
  risk; they do not remove it. They are not a substitute for watching your
  account.

## Your responsibility

- You alone decide whether to run stratwright, with what configuration,
  and against which account. **You are solely responsible for every order
  it sends and every loss that follows.**
- Test on a paper account first, for longer than you think you need.
- You are responsible for complying with the laws and regulations that
  apply to you, and with your broker's or exchange's terms of service,
  API terms and rate limits.
- Keep your API keys secret. Never commit them. Never give the software a
  live key you are not prepared to lose the account behind.

## No affiliation

stratwright is an independent project. It is not affiliated with,
endorsed by or sponsored by Alpaca, Kraken, or any other broker, exchange
or data provider. All product and company names are trademarks of their
respective owners and are used only to identify the services the adapters
connect to.
