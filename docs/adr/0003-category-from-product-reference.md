# ADR 0003: The category of a catalogue product comes from the product reference

- Status: accepted, 2026-12-15
- Author: Abigail Arthur

## Context

Every catalogue product has one main category, but 23 of the 26 also appear
under other categories: 165 lines in the normal recording, at most 0.8% of a
product's lines (profile table N17; flash 40 lines). Either the category label
or the product id of those lines is wrong.

## Decision

The 26 catalogue products are loaded into `product` (`jobs/sql/products.sql`)
with their category and price. When an event names a catalogue product, its
category comes from `product`; a disagreeing feed label is kept in
`category_text` and the event is flagged `category_conflicts_catalogue`. An
event for an unknown product keeps the feed's label.

The catalogue is rebuilt from the generator's own construction for cohort_1
(`_build_catalogue`, seeded by the cohort name), the stand-in for Kloud Kart's
product master.

## Evidence

- 161 of the 161 conflicting lines with a usable price carry their own
  product's price (flash 40 of 40, N17): the product id is right, the label is
  wrong.
- The 8 prices visible on rows cut before their currency (N13, F13) equal the
  catalogue's.
- Streaming the normal recording: 0 of 30,846 priced events differ from the
  catalogue price; 109 kept events are flagged
  (`evidence/stream/backfill_normal.csv`).

## Alternatives

| Option | Why not |
| --- | --- |
| Trust the feed's label | 109 events in the wrong category; category totals drift, overall totals unchanged. |
| Quarantine conflicting events | Loses real views, carts and purchases; totals no longer match Finance. |
| Majority category per product from the feed | Circular (the feed corrects itself), needs history before it works, and can move as data arrives. |

## Cost if wrong

If the label were right and the product id wrong, at most 109 of 31,292 events
(0.35%) would sit in the wrong category; no total changes. If the catalogue
changes (new product, new price, another cohort), `products.sql` must be
regenerated; until then a new product keeps the feed's label, so nothing is
lost.
