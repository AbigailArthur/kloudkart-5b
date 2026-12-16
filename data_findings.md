# Data findings: the shopper-event feed

What is wrong with the feed, how each problem was found, what it would do to
Nana's numbers if nobody caught it, and what the pipeline does about it.

Every number below comes from a profile of two recordings of the feed (cohort_1,
same content wherever it is replayed), read and classified by the same code the
streaming job uses (`jobs/kloudkart/feed.py`):

| Recording | Files | Data lines | Evidence | Run |
| --- | --- | --- | --- | --- |
| normal | 400 + 200 re-uploaded | 47,675 | `evidence/feed/profile_normal/` | 64.7 s, 2 CPU / 4 GB |
| flash sale | 60 | 11,527 | `evidence/feed/profile_flash/` | 41.9 s, 2 CPU / 4 GB |

A reference such as **N17** means table 17 of the normal profile
(`profile_normal/17_*.csv`); **F17** the same table for the flash sale. Run
details are in table 00 of each folder.

Parsing and cleaning rules are in `jobs/kloudkart/feed.py`; storing, dedupe,
the ledger and the scoreboard in `jobs/kloudkart/sink.py` and `jobs/sql/`; the
freshness monitor and the reconcile command in `ops.ps1`. The decisions behind
them are in `docs/adr/`.

## 1. Problems ranked by danger to the numbers

| # | Category | Problem | Size (normal) | If uncaught | Handling |
| --- | --- | --- | --- | --- | --- |
| 1 | Duplication | Whole files re-uploaded under new names | 200 files, 16,018 rows | Every count about 51% too high | Exact dedupe on `event_id` against all history |
| 2 | Units | Prices in pesewas (`GHp`) | 544 rows | Those prices 100 times too high | Divide by 100, flag `price_in_pesewas` |
| 3 | Inconsistent codes | Event type spelled 10 ways | 629 of 1,339 purchase lines not spelled `purchase` | Purchases about 47% too low | Map all 10 spellings to 3 types |
| 4 | Timeliness | Events arriving up to 30 hours late | 124 events 3-30 h late | A windowed job drops them; daily purchases short of Finance | Recalculate from raw events; day final after 48 h |
| 5 | Duplication | Repeated `event_id`s, some on different content | 333 repeats in the originals; 107 ids reused | Double counting; or a row replaced by its copy | Keep the first copy in landing order |
| 6 | Invalid values | Unusable prices | 339 events | Parse error stops the job, or price read wrongly | Price set aside, event kept, flag `unusable_price` |
| 7 | Invalid values | Quantity 0 or negative | 268 rows (14 purchases) | Units and value reduced by negative rows | Quantity set aside, flag `invalid_quantity` |
| 8 | Reference integrity | Category label wrong for the product | 165 rows on 23 of 26 products | Category totals shifted by up to 0.8% per product | Category from the product reference table |
| 9 | Structure | Rows cut short | 118 rows | Shifted or missing fields; job error | Under 7 fields quarantined (48); others kept (70) |
| 10 | Format | Four time formats, 130 unreadable times | 9,561 non-standard, 130 unreadable | Events in the wrong minute or day, or lost | Four explicit formats; unreadable time estimated from landing |
| 11 | Inconsistent codes | Category spelled several ways | 242 rows | Extra categories in the scoreboard | Normalised to 4 categories |
| 12 | Reference integrity | Unknown or missing product ids | 143 rows on 95 ids; 211 rows with none | Lost if joined to the catalogue with an inner join | Kept, counted by category, flagged |
| 13 | Inconsistent codes | City with a wrong region suffix | 110 rows | Extra cities in any city breakdown | Suffix stripped, flag `city_with_region` |
| 14 | Structure | Files without a header; files with an extra column | 11 without header; 10 with `ab_variant` (806 rows) | First row eaten as a header; 13-field rows rejected | Header detected per line; columns read by position, extra column kept |
| 15 | Completeness | Missing session id | 184 rows | Session counts slightly low | Kept, flag `missing_session` |
| 16 | Delivery | File copied in place (not renamed) | 2% of files, by the generator's design | A half-written file read once, rows missed | Ledger per file; `ops.ps1 reconcile` re-reads every file and stores what is missing |

Categories: duplication (1, 5), timeliness (4), units (2), invalid values
(6, 7), inconsistent codes (3, 11, 13), format (10), structure (9, 14),
reference integrity (8, 12), completeness (15), delivery (16). Section 3 lists
what looks wrong but is not.

## 2. Each problem in detail

### 1. Re-uploaded files

- **Detected by:** a fingerprint of each file's sorted lines; 200 of 600 files
  are identical to an earlier file under a new name (N01). The replay log
  `evidence/feed/replay_normal.txt` confirms they are the 200 files replayed.
- **Effect if uncaught:** 16,018 extra rows on top of 31,657, so views, carts
  and purchases all about 51% too high.
- **Handling:** raw events are inserted with `ON CONFLICT (event_id) DO
  NOTHING`. Of the 16,018 rows, 16 are quarantined (cut short) and 16,002 are
  removed as repeats; 0 new events are kept (N24).

### 2. Prices in pesewas

- **Detected by:** currency `GHp` on 544 rows (N12). For 535 of the 540 rows
  with a numeric price, price / 100 equals the product's usual GHS price (N14).
  Flash: 115 of 118 (F14).
- **Effect if uncaught:** each of those rows valued 100 times too high.
- **Handling:** price / 100, currency treated as GHS, flag `price_in_pesewas`.

### 3. Event type spellings

- **Detected by:** grouping the written value (N07): views as `view`, `View`,
  `PAGE_VIEW`, `product_view`; carts as `add_to_cart`, `cart_add`, `AddToCart`;
  purchases as `purchase` 710, `PURCHASE` 220, `Purchase` 210, `checkout` 199.
- **Effect if uncaught:** a filter on `event_type = 'purchase'` sees 710 of
  1,339 purchase lines; purchases about 47% too low.
- **Handling:** lower-case, keep letters and underscores, map through one
  table (`EVENT_TYPES` in `feed.py`). Unknown spellings would be quarantined
  as `unknown_event_type`; none occur.

### 4. Late events

- **Detected by:** event age when its file landed, first copies only (N26):

  | Age | Events (normal) | Events (flash) |
  | --- | --- | --- |
  | 0-30 s | 29,636 | 10,939 |
  | 30 s-2 min | 533 | 141 |
  | 2-30 min | 907 | 313 |
  | 30 min-2 h | 4 | 0 |
  | 2-32 h | 124 | 43 |

  The oldest is 108,000 s (30 h). Ages of 53-120 s come from times written to
  the minute only (`dd/MM/yyyy HH:mm`), not from slow delivery.
- **Effect if uncaught:** a Spark windowed count with a watermark under 30 h
  drops these events; daily purchases would not match Finance. A count with no
  watermark keeps state forever.
- **Handling:** no counting state in Spark. Each batch recalculates the
  scoreboard rows it touches from raw events, so a late event lands in its own
  minute. A day's purchase count is published as final 48 h after the day ends
  (30 h maximum seen, plus margin).

### 5. Repeated event ids

- **Detected by:** grouping by `event_id` (N05): 31,292 distinct ids over
  47,627 event rows. 324 repeats are identical lines inside one file (N06).
  107 ids appear on different content: an old id stamped on a copy of a newer
  row. Flash: 50 repeats, 19 ids on different content (F05).
- **Effect if uncaught:** double counting; with "last copy wins", an event
  replaced by unrelated content.
- **Handling:** the first copy in landing order is kept; later copies are
  counted as repeats in the ledger. 333 repeats removed from the originals (N24).

### 6. Unusable prices

- **Detected by:** prices that are not a GHS amount with two decimals or a GHp
  whole number (N13), 387 data lines: with currency GHS, `GHS 240.00` 71,
  `1,240.00` 56, `null` 50, `N/A` 47, empty 64 (each placeholder spread over
  18-23 products); 4 malformed GHp values; and 95 cut rows with no currency
  (83 of them with no price either). 339 are event rows; the other 48 are quarantined.
- **Effect if uncaught:** a cast error stops the batch; `1,240.00` read as 1 or
  1,240 depending on the parser.
- **Handling:** price set aside (null), event kept, flag `unusable_price`
  (N23). Each catalogue product has one GHS price (N16:
  `ghs_prices` 1), so a value can be restored from the reference table later
  if Nana wants revenue.

### 7. Quantity 0 or negative

- **Detected by:** N15: 0, -1 and -2 on carts (33), purchases (14) and views
  (221), plus 16 cut rows with no quantity.
- **Effect if uncaught:** negative quantities subtract units from totals.
- **Handling:** quantity set aside, event kept (a purchase still happened),
  flag `invalid_quantity` (284 rows, N23).

### 8. Category label wrong for the product

- **Detected by:** N17. Every catalogue product has one main category, but 23
  of 26 also appear under others: 165 rows, at most 0.8% of a product's rows
  (flash: 40 rows, 22 products, at most 1.4%). Of these rows, 161 of 161 with a
  usable price carry their own product's usual price (flash 40 of 40). The
  product id is right; the category label is the corrupted field.
- **Effect if uncaught:** category totals shifted between categories; overall
  totals unchanged.
- **Handling:** category from a reference table of the 26 products; a
  disagreeing label is flagged `category_conflicts_catalogue`. Unknown products
  keep the feed's label (ADR to be written in stage 2).

### 9. Rows cut short

- **Detected by:** fields per line (N04): 118 rows with 4-11 fields instead of
  12. The 48 with fewer than 7 fields have no `event_type` (N25).
- **Effect if uncaught:** a positional parser shifts fields or fails.
- **Handling:** under 7 fields: quarantined as `truncated_before_event_type`.
  7-11 fields: the event type is known, so the event is kept with the missing
  fields null and flag `truncated_row` (70).
- **Consequence for other counts:** cut rows explain all missing currencies
  (95), devices (110) and cities (118), and 36 missing categories: each equals
  the number of rows cut before that field (N04, N08, N12, N21, N22).

### 10. Time formats

- **Detected by:** N09: `yyyy-MM-dd HH:mm:ss` 37,984; ISO with `+00:00` 6,169;
  epoch milliseconds 2,609; `dd/MM/yyyy HH:mm` 783. All 783 day-first dates
  start with a number above 12, so day-first is certain (N11). 130 are
  unreadable (N10): `0000-00-00 00:00:00` 46, empty 29,
  `2026-13-45 99:99:99` 28, `not_a_date` 27.
- **Effect if uncaught:** non-standard times null or misread, events moved to
  the wrong minute or day, or dropped.
- **Handling:** four explicit formats, all UTC. An unreadable time is replaced
  by its file's landing time and flagged `event_time_estimated`: the event
  happened, and 95% of events land within 30 s of happening (N26).

### 11. Category spellings

- **Detected by:** N08: `phones & accessories` 57, `Phones and accessories`
  53, `Groceries ` 49, `fashion` 44, `PHONES AND ACCESSORIES` 39.
- **Effect if uncaught:** 5 extra categories with small counts.
- **Handling:** lower-case, `&` to `and`, spaces collapsed, mapped to 4
  categories; flag `category_spelling`.

### 12. Unknown or missing product ids

- **Detected by:** N16: 26 catalogue ids 9001-9026 carry 47,321 rows; 95 other
  ids (50016-59891) are seen once or twice (143 rows); 211 rows have no
  product id (190 of them events, N23).
- **Effect if uncaught:** an inner join to the catalogue silently drops them.
- **Handling:** kept and counted by their category; flag `missing_product`;
  unknown ids identifiable by their absence from the reference table.

### 13. City suffix

- **Detected by:** N21: `, Greater Accra` appended to all 9 cities, including
  Lagos and Takoradi (110 rows).
- **Effect if uncaught:** 9 extra cities in a city breakdown.
- **Handling:** text after the first comma removed; flag `city_with_region`.

### 14. Headers and the extra column

- **Detected by:** N01: 11 of 600 files have no header line; 10 have an
  `ab_variant` header and 13-field rows (806 rows, N04).
- **Effect if uncaught:** a header-based reader treats the first data row of
  11 files as column names (11 events lost); a strict 12-column schema rejects
  806 rows.
- **Handling:** files are read as lines; a header is recognised by its text on
  any line; fields are read by position with `ab_variant` as an optional 13th.

### 15. Missing session id

- **Detected by:** N19: 184 rows.
- **Effect if uncaught:** session counts low by at most 184.
- **Handling:** event kept, flag `missing_session`.

### 16. Files copied in place

- **Detected by:** reading `event_generator.py`: 2% of files are written with a
  plain copy instead of write-then-rename, so for a moment a file exists only
  partly written. Not visible in a recording (the files are complete when read
  afterwards: 0 mismatches against the generator's record, N27, F27).
- **Effect if uncaught:** the streaming source lists a file once; rows not yet
  written when it was read are never counted.
- **Handling:** the ledger records the lines read from every file.
  `.\ops.ps1 reconcile` re-reads every landed file (live and archived) with a
  separate checkpoint and stores whatever is missing. Because of problem 1's
  dedupe it adds nothing already stored, so it is safe at any time, and the new
  events it reports measure what was missed. In every live run so far the
  ledger matched the generator's row count exactly: no half-read file has been
  observed.

## 3. Not problems

| Observation | Why it is not a defect |
| --- | --- |
| `customer_id` missing on 42.0% of rows (20,042), on every event type (N19, N20) | Guest shoppers; purchases 40.9%, views 42.0%, carts 42.8% |
| Lagos about 10% of rows (N21) | Real shoppers; kept |
| File numbers start at 000002 (N02) | The generator increments before writing the first file; no file missing |
| 200 files absent from the generator's record (N27) | They are the re-uploads, not written by the recording run |

## 4. Every line accounted for

### Normal recording

```
48,264 lines in 600 files                                       N01
   589 header lines
47,675 data lines                                               N03
    48 quarantined (cut before event_type)
47,627 event rows
16,335 repeats removed (16,002 from re-uploads, 333 originals)  N05, N24
31,292 events kept, 882 of them purchases                       N24
```

| Source | Data lines | Quarantined | Repeats removed | Events kept | Purchases kept |
| --- | --- | --- | --- | --- | --- |
| Original files | 31,657 | 32 | 333 | 31,292 | 882 |
| Re-uploaded files | 16,018 | 16 | 16,002 | 0 | 0 |
| Total | 47,675 | 48 | 16,335 | 31,292 | 882 |

Against the generator's own record (N27): 400 files and 31,657 rows written;
400 files and 31,657 rows read; 0 files with a different count, 0 header or
extra-column mismatches.

### Flash-sale recording

```
11,585 lines in 60 files                                        F01
    58 header lines
11,527 data lines                                               F03
     9 quarantined (cut before event_type)
11,518 event rows
    50 repeats removed
11,468 events kept, 350 of them purchases                       F24
```

Against the generator's record (F27): 60 files and 11,527 rows written and
read; 0 mismatches.
