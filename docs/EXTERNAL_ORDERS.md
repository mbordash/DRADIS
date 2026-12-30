# External Orders

> **Planned. Not in any released version yet.** This page records the rules External Orders will follow. Names and defaults can still change before release.

External Orders lets your own software send orders through DRADIS. Your software decides what to trade. DRADIS checks the order, records it, sends it to the venue and shows it in the Control Tower. It works on Kalshi, Polymarket US and Polymarket International.

It is off by default. Turning it on does not turn your vipers off:

| How you run it | External Orders | Vipers |
|---|---|---|
| Vipers only (default) | Off | On |
| Execution only | On | Off |
| Dual use | On | On |

## Dual use: the rules

When vipers and your software trade the same account, each market belongs to one of them at a time.

| Situation | What happens |
|---|---|
| A viper holds a position or is working an order in the market, on either side | Your order is refused until the viper is out |
| Your software holds a position or has an order in flight in the market | No viper enters that market |
| Your software holds a position | No viper sells, resizes or takes over that position |
| The daily loss limit is reached | Vipers stop entering. Your software can still trade within its own limits |
| Your software loses money | The loss counts toward the vipers' daily loss limit |
| Your software makes money | The profit does not raise the vipers' daily loss limit |

**You own your exits.** DRADIS never sells a position your software opened, even if your software goes offline. There is no automatic stop. DRADIS records the result when the market settles, and you can sell at any time with Close Now in the Control Tower.

**Why one owner per market.** On Kalshi and Polymarket US, YES and NO in the same market cancel out. If a viper held YES and your software bought NO, the viper's position would close and you would not hold the NO you paid for. The same rule applies on Polymarket International, so all three venues behave alike.

**If your order is refused because of a viper,** nothing was sent. Try again later, or free the market with Close Now.

## Limits

These apply to your software only:

| Setting | Planned default |
|---|---|
| Largest single order | $10 |
| Most open at once, positions and orders together | $50 |
| Orders per minute | 30 |

The daily loss limit does not stop your software, so these are its only brakes, along with the account's balance. Set them to amounts you can afford to lose.

Ghost mode covers External Orders too: orders are simulated against the live book and nothing reaches the venue.

Turning the switch off refuses new buys at once. Sells still work, so your software can always get out of a position. To cut it off completely, replace its key.

## API

All paths are under `/api/external/`. They need their own key, which you create in the Control Tower. That key opens these paths and nothing else.

| Endpoint | Method | Description |
|---|---|---|
| `orders` | POST | Send an order |
| `orders/{client_order_id}` | GET | One order's current state |
| `orders?state=open` | GET | Orders without a final state, for catching up after a restart |
| `positions` | GET | Positions your software opened |
| `status` | GET | The switch, ghost or live, and limits used |

An order carries:

| Field | Meaning |
|---|---|
| `client_order_id` | Your own id for the order. Required, and never reused |
| `market` | The side of the market to trade, as `/api/positions` reports it |
| `side` | `buy` or `sell` |
| `shares` | Number of shares or contracts |
| `limit_price` | The worst price you accept. Required: there are no market orders |
| `tif` | `ioc` fills what it can now and cancels the rest. `fok` fills completely now or not at all |

Orders that rest on the book will follow in a later release.

**Retrying is safe.** Sending the same `client_order_id` with the same order returns the first order instead of placing a second. The same id with a different order is an error.

### Order states

| State | Meaning |
|---|---|
| `accepted` | Recorded, not sent yet |
| `sent` | Sent, waiting for the result |
| `filled`, `partial`, `unfilled` | Final result |
| `refused` | Not placed. The reason is included |
| `unknown` | The venue's answer was lost. DRADIS is finding out what happened and does not send the order again |

Treat `unknown` as possibly filled. Do not replace the order under a new id until its state changes.

### Refusal reasons

| Reason | Meaning |
|---|---|
| `viper_position_open` | A viper holds a position in this market |
| `market_in_use` | A viper has an order in progress in this market |
| `own_opposite_position` | Kalshi and Polymarket US: your software holds the other side. Sell that instead |
| `unresolved_order` | An earlier order of yours in this market is still `unknown` |
| `not_held` | The sell is larger than what your software holds |
| `over_order_limit`, `over_open_limit`, `rate_limited` | One of the limits above |
| `insufficient_balance` | The account cannot pay for the order |
| `invalid_tick_or_size` | The venue does not accept this price or size |
| `not_recorded` | DRADIS could not save the order first, so it did not send it |
| `disabled` | The switch is off |
