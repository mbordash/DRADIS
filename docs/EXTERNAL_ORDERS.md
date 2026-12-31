# External Orders

> Available from version 2.3.0.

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

## Turning it on

In the Control Tower, open Setup, then Risk & Engine, then External Orders:

1. **Create a key** and copy it. It is shown once. DRADIS keeps only a hash of it.
2. **Set the limits** (below).
3. **Turn it on.**

Start in ghost mode. Orders are then filled against the live order book and nothing reaches the venue.

## Using it from OpenClaw

The [DRADIS skill for OpenClaw](API.md#openclaw-natural-language-control) can send orders here from version 2.3.0 of the skill. Give it your External Orders key as `DRADIS_EXTERNAL_KEY`. It is told to show you each order and wait for your yes, but DRADIS cannot check that it did. Your limits are what DRADIS enforces.

## Limits

These apply to your software only:

| Setting | Default |
|---|---|
| Largest order, before fees | $10 |
| Most open at once: positions at cost plus unfinished buys | $50 |
| Buys per minute. Sells have the same allowance of their own | 30 |

The daily loss limit does not stop your software, so these are its only brakes, along with the account's balance. Set them to amounts you can afford to lose.

Turning the switch off refuses new buys at once. Sells still work, so your software can always get out of a position. To cut it off completely, replace its key, or delete it, which also turns the switch off. Close Now in the Control Tower keeps working either way.

## API

All paths are under `/api/external/`. Send the key as `Authorization: Bearer <key>`. It opens these paths and nothing else.

- **On the AWS Marketplace image:** `https://<your instance>/api/external/`
- **On your own install:** the engine's own port, by default `http://<host>:9000/api/external/`. Not the Control Tower's port. Put TLS in front of it before you use it over a network.

| Endpoint | Method | Description |
|---|---|---|
| `orders` | POST | Send an order |
| `orders/{client_order_id}` | GET | One order's current state |
| `orders?state=open` | GET | Orders without a final state, for catching up after a restart |
| `orders` | GET | The last 50 orders |
| `positions` | GET | Positions your software opened |
| `status` | GET | The switch, ghost or live, and limits used |

```bash
curl -X POST https://<your instance>/api/external/orders \
  -H "Authorization: Bearer $DRADIS_EXTERNAL_KEY" \
  -d '{"client_order_id": "my-order-1", "market": "KXBTCD-26DEC3017-T90000#yes",
       "side": "buy", "shares": "5", "limit_price": "0.42"}'
```

| Field | Meaning |
|---|---|
| `client_order_id` | Your own id for the order: 1 to 64 letters, digits, or `-` `_` `.` `:`. Required, and never reused |
| `market` | The side of the market to trade, as `/api/positions` reports it (see below) |
| `side` | `buy` or `sell` |
| `shares` | Number of shares or contracts, as a string. Buys are whole numbers. Sells are whole numbers, or everything you hold |
| `limit_price` | The worst price you accept, as a string. Required: there are no market orders. Whole cents on Polymarket International |
| `tif` | Optional. Only `ioc`: it fills what it can now and cancels the rest |

| Venue | `market` |
|---|---|
| Kalshi | The market ticker with `#yes` or `#no` |
| Polymarket US | The market slug with `#long` or `#short` |
| Polymarket International | The outcome's token id |

Orders that rest on the book will follow in a later release. Your software holds one side of a market at a time, from one buy: to add to a position, sell it first.

### Answers

The request waits up to 20 seconds for the result. The order goes on even if your software hangs up.

| HTTP status | Meaning |
|---|---|
| 200 | Final: `filled`, `partial` or `unfilled` |
| 202 | No final result yet. Ask again with `GET orders/{client_order_id}` |
| 422 | `refused`. The order is on record with its reason, and its id is used |
| 400, 403, 409, 429, 503 | No order was made and the id is still free, except 409: the id belongs to a different order |
| 401 | The key is missing or wrong |

**Retrying is safe.** Sending the same `client_order_id` with the same order returns the first order instead of placing a second. If you get no answer at all, send the same request again. To try again after a refusal, use a new id.

### Order states

| State | Meaning |
|---|---|
| `accepted` | Recorded, not sent yet |
| `sent` | Sent, waiting for the result |
| `filled`, `partial`, `unfilled` | Final result |
| `refused` | Not placed. `reason` and `detail` say why |
| `unknown` | The venue's answer was lost, or the fill is not in the account yet. DRADIS is finding out what happened and does not send the order again |

Treat `unknown` as possibly filled. Do not replace the order under a new id until its state changes. That usually takes about a minute, and up to ten on Polymarket International.

### Refusal reasons

| Reason | Meaning |
|---|---|
| `viper_position_open` | A viper holds a position in this market |
| `market_in_use` | A viper has an order in progress in this market or traded it in the last two minutes, or another order is resting on it |
| `account_holds_market` | The account holds a position here that your software did not open, even a small leftover |
| `already_held` | Your software already holds this side |
| `own_opposite_position` | Your software holds the other side. Sell that instead |
| `unresolved_order` | An earlier order of yours in this market has no result yet |
| `not_held` | The sell is larger than what your software holds |
| `over_order_limit`, `over_open_limit` | One of the limits above |
| `insufficient_balance` | The account cannot pay for the order |
| `invalid_tick_or_size` | A sell for part of a share that is not everything you hold |
| `market_closed` | The market is not taking orders |
| `venue_refused` | The venue refused the order. `detail` has its answer |
| `venue_unavailable` | The venue could not be asked something DRADIS checks first, so the order was not sent |
| `not_approved` | Polymarket International: your wallet has not permitted the newer markets' contracts. Grant it under Setup, Venue, **Wallet Permissions** |
| `not_recorded` | DRADIS could not save the order first, so it did not send it |
| `not_sent` | The engine stopped before the order was sent |
| `engine_retired` | This instance handed its account to another one |

## What DRADIS records

- Orders and positions are kept apart from the vipers'. Trades appear in the Trade Log under **External**, and count in the account's value.
- The AI advisor and the capital auto-scaler do not see your software's trades.
- When a market settles, DRADIS books the result at what the venue says it paid. That is usually $1 or $0 a share. A tie or a canceled game can pay something in between, such as $0.50. On Kalshi and Polymarket US it is booked once the venue has paid it out.
- If a market is over and the position stays listed, the venue has not given DRADIS a final figure. Once you see at the venue what it paid, enter it under **Settled at…** in the External Orders panel. DRADIS refuses while the market is still open, while the venue cannot be reached, while your Kalshi or Polymarket US account still holds the position, and when the venue's own figure is different.
- On Polymarket International, winning shares are turned back into cash while a squadron is deployed. With none deployed, redeem them on Polymarket.
- If a market settles while an order in it is still `unknown`, DRADIS cannot tell whether that order filled. It closes the order as `unfilled`, and `detail` says to check your account.
