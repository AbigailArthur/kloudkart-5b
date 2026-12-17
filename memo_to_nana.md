# Memo to Nana: the live shopper scoreboard, and what you can rely on

From: Abigail Arthur, data engineering. 16 December 2026.

**Can a file that is sent twice, or arrives late, make your numbers wrong? No: not the stored
actions, and not the scoreboard's counts.** Every shopper action carries its own reference and is
stored once; the scoreboard is rebuilt from those stored actions, never added to, so a repeat cannot
count twice there either. Proven: a recorded day loaded to exactly its 31,292 actions and 882
purchases; every file of a test run sent again added 0 actions; a system stopped mid-work lost nothing.

**How fresh the numbers are.** An action is on the scoreboard typically 1.6 seconds after its file
arrives, and 19 times in 20 within 2.6 seconds, during flash sales too. Late actions count in the
minute they happened (in the flash-sale test, 455 arrived over 10 minutes late, 12 of them purchases),
so recent minutes can still change. A day's totals are final 48 hours after the day ends.

**If it stops.** When files wait over 30 seconds, the data engineer on call gets an email. In our
rehearsal it came 35 seconds after the failure; the numbers were current a minute later, nothing lost.

**The right size.** Your shop sends about 1.6 actions a second on average and about 21 at the peak of
a flash sale. On a machine the size of a small laptop (2 processors, 4 GB of memory), the system kept
up with 780 a second and began to fall behind at about 1,300: more than 30 times your busiest moment.
The engine we used is heavier than this volume needs; a simpler one would do. It works and is proven,
so keep it for the trial and review the choice if traffic nears 500 actions a second. A message
queue, which was suggested, is not needed now; we tested one and the system works with it, so the
change would be small. Decide again by 30 June 2027.

**New for flash sales.** For each category, the scoreboard shows how many carts became purchases in
the last 15 minutes against its usual rate, and flags a category under half its usual. It needs about
100 carts in 15 minutes to judge fairly, so it is built for flash sales.

**What we could not verify.**
- Everything was tested on realistic generated data, not your shoppers; real traffic, late arrivals
  and flash-sale behaviour may differ.
- How late your real data can arrive: the 48-hour cut-off rests on the test feed.
- 165 actions carried a category that is not their product's. We count them under the product's
  own category; your team should confirm that.
- How fast a real person responds: the rehearsal response was scripted, and only their author has
  followed the recovery steps.

**Decisions we need from you.**
1. Who receives the alert, and should it also reach a phone before we go live?
2. Who acts when a category is flagged during a flash sale?

Sources for every figure: data_findings.md, latency_report.md, postmortem.md, decision records 0001, 0002, 0005, 0007, 0008, 0009.
