# ADR 0008: How should the live cart-to-purchase signal be computed, and when should it say LOW?

Status: accepted, 2026-12-16. The improvement beyond the brief (stage 8).

## Context

In a flash sale Nana wants to know, while it is happening, whether shoppers in one category are
putting things in the cart and then not buying. The pipeline already keeps an exact scoreboard of
events per minute, category and type (`minute_activity`), recalculated whenever a minute gets a new
event, so it already handles repeats and late events. Two facts from the stored data shaped the design:

- `event.category` is the catalogue's category: 0 events differ from the `product` table.
- Categories convert differently. Over the rehearsal's 3 hours, Fashion turned 19.9% of cart adds
  into purchases and Appliances 29.0% (`.\ops.ps1 carts` in evidence/checks/cart_signal.txt). One
  threshold for every category would be wrong for most of them.

## Decision

A database function, `cart_signal()` in jobs/sql/schema.sql, shown with `.\ops.ps1 carts`:

- Per category: cart adds and purchases in the **last 15 whole minutes**, the purchase rate, and the
  same rate over the **3 hours before** as that category's normal. Read from the scoreboard: a few
  dozen rows, no new table, no change to the streaming job or its checkpoint.
- **LOW** when the rate is under half of the category's normal.
- **too few carts** when the last 15 minutes hold fewer than **100** cart adds; **no normal yet**
  when the 3 hours before hold fewer than 100. Then it shows no judgement, only the counts.
- The current minute is left out because it is still filling.
- All four settings are parameters, for example `SELECT * FROM cart_signal(now(), '45 minutes');`.

## Why 100 carts

The rate in a short window moves by chance. With a normal rate p and n carts, LOW (under p/2) happens
by chance alone with probability about P(Z > (p/2) / sqrt(p(1-p)/n)):

| Carts in the window | Fashion (normal 19.9%) | Appliances (normal 29.0%) |
| --- | --- | --- |
| 30 | 8.6% | 4.0% |
| 46 | 4.6% | 1.5% |
| 100 | 0.6% | 0.1% |

With 30 carts, roughly 1 look in 4 would show a false LOW somewhere in the four categories, and
people learn to ignore a signal like that. With 100, a false LOW is rare.

Volume: in the rehearsal 1,200 of 9,394 events were cart adds (12.8%). At Nana's average of
1.6 events/s (ADR 0007), that is about 46 cart adds per category per 15 minutes. So in an ordinary
hour the signal says **too few carts**, which is honest, and a 45-minute window gives a judgement.
In a flash sale (about 21 events/s at the peak, ADR 0007) there are about 600 per category per
15 minutes, and the signal works fully. Flash sales are what it is for.

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| Follow each shopper session from cart to purchase | Needs a rule for how long a cart may wait, and the answer is late by that long. A rate over the same window answers "is this category converting less than usual" now. |
| A new table kept up to date by the streaming job | A second counter to keep exact, and a change to the job that Drill 2's checkpoint rules would then have to cover. The scoreboard already has the counts. |
| One fixed threshold for every category (e.g. under 15%) | Categories differ by 1.5x in their normal rate; a fixed line is too strict for one and too lax for another. |
| Send LOW by mail, like the freshness alert | No one has said who would act on it, or how. Showing it on request comes first; mailing it is a small step once Nana names the person. |

## Cost if wrong

- **The 100 minimum is too high:** a real drop in a quiet hour is not judged. It still shows in the
  counts, and a wider window (`cart_signal(now(), '45 minutes')`) judges it.
- **Half of normal is too strict:** a smaller real drop, say from 20% to 13%, stays **ok**. The rate
  and the normal are both on screen, so a person can still see it.
- **At the very start of a surge,** carts rise a few minutes before purchases do, so the rate can dip
  briefly. Read a LOW in the first minutes of a sale as "watch", not as a verdict.
- **It is a rate, not a journey:** purchases in the window can come from carts added before it.
  Over 15 minutes this evens out; it is not a per-shopper abandonment figure.
- **If the scoreboard changes** (Drill 2), this reads `minute_activity`, the scoreboard the job keeps
  in every version; `checks/cart_signal.sql` shows at once if the two stop agreeing with the events.

## Evidence

evidence/checks/cart_signal.txt, from checks/cart_signal.sql on test data (Spark 2 CPU / 4 GB,
PostgreSQL 16), with 3-minute windows because the lab feed is fast:
- The signal's counts match a direct count from the raw events in all 4 categories.
- LOW fires for Appliances when its recent purchases are removed, inside a transaction that is rolled back.
- **too few carts** shows in all 4 categories when the minimum cannot be met.
