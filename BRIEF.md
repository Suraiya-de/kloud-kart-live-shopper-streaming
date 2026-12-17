Live Shopper Activity at Kloud Kart (Spark Structured Streaming Lab)

Kloud Kart wants to watch its shoppers as things happen, not read about them in tomorrow's report. Nana Adjei, Head of Operations, has funding for one attempt at this before the money moves elsewhere. The work isn't "stream events into a database." It's deciding what "fast enough," "trustworthy," and "copes without me calling anyone" mean here, on ordinary hardware with no cloud budget, and proving, not promising, that the system works. It's also deciding, from your own measurements, whether this job needs Spark at all. This lab follows Module 5A, where you ran Spark on data at rest; here the same engine meets a live feed and has to keep running when things go wrong.

Background

Kloud Kart is a Ghana-based e-commerce retailer selling phones and accessories, appliances, fashion, and groceries. It's growing fast enough that promotions now visibly strain the site.

•Order volume: roughly 4,000 orders a day

•Flash sale impact: doubles a normal day's traffic in a two-hour window

•Promotion frequency: several flash sales a month

•Growth: expected to roughly triple within a year. No requirement to build for a possible future swap of the folder feed for a message queue, but Nana has been burned by work redone from scratch and doesn't want a repeat.

Problem Statement

Right now Nana learns what shoppers did from a report landing the next morning. Last month's flash sale on phone accessories is the example she keeps raising: shoppers were adding to cart without checking out, a clear signal the discount wasn't enough, and nobody saw it in time to act.

Marketing funded this as a trial only: miss the fashion sale five weeks out and the budget moves to a third-party dashboard, taking shopper analytics out of her team's hands. Nana chose this over the off-the-shelf tool and answers for it if the trial fails.

She wants:

•Live queries on shopper events (views, cart adds, purchases) under 30 seconds old.

•Numbers she can trust: a day's purchases must match Finance exactly, nothing counted twice. Double-counting scares her more than slowness.

•A system that survives a hiccuping feed (files out of order or re-sent) without her calling anyone.

•Proof from a real run, not an assurance it should work.

•A live scoreboard, per category, of view/cart/purchase counts updating roughly every minute during a promotion, queryable from her analyst's database, built in from the start.

•To hear about it from the system, not from a shopper, when the numbers stop being fresh.

A developer favors polling the folder every minute; someone floated Kafka. Nana has also heard that Spark is for "big data" and asks, fairly, whether Kloud Kart has any. She just wants a real answer, without paying for what she doesn't need.

Resources Given

event\_[generator.py](http://generator.py), the web team's feed simulator: you'll be told which cohort to run it under, and it drops CSV micro-batches of shopper events into a folder every few seconds, the way production does. Two options exist for the work below: --rate N paces the feed to about N events per second for load tests, and --sink kafka publishes the same feed to a topic instead of the folder. The script's header explains both.

docker-compose.yml gives you a PostgreSQL instance and a Spark 4.1.3 container with the PostgreSQL JDBC driver and the Kafka connector already installed, so nothing needs installing on your machine beyond Docker and Python. The Spark container is pinned to 2 CPUs and 4 GB so your numbers mean something; it sees your landing/, checkpoints/ and jobs/ folders (the compose file's comments cover what to do if your machine's shared folders turn out to be slow). Two optional profiles add a single-node Redpanda broker that speaks the Kafka API (kafka) and a local mail catcher, Mailpit (alerts). .env.example shows the variables to configure. Copy it to .env with your own values, and never commit it.

docker compose up -d --build

docker compose exec spark spark-submit \\

    /opt/kloudkart/jobs/&lt;your\_job&gt;.py

docker compose --profile kafka --profile alerts up -d

The feed is messy on purpose and contains undocumented problems. Finding, documenting, and proving your pipeline copes with them is graded; not everything that looks wrong actually is.

Constraints

•PostgreSQL is the analytics database and isn't changing. Everything runs on ordinary hardware: no cloud budget, and Nana wants to keep it that way.

•No password may be written down anywhere, in code, a report, or a committed config. A past security review flagged a departed contractor's plaintext passwords; repeating that fails the same audit. Non-negotiable.

•The pipeline must be provably duplicate-safe: against a whole-afternoon re-upload like last month's outage, and files arriving later than their events suggest. Nana wants a plain yes-or-no, with a reason, covering raw events and the scoreboard's counts alike.

•The freshness bar is 30 seconds from a file landing to its rows being queryable, demonstrated on a real run, not asserted.

•Every throughput or latency number you report states the CPU and memory it was measured on. Numbers from an unstated machine don't count.

Deliverables

1.A written diagnosis, in data\_[findings.md](http://findings.md): every problem found, how you detected it, and its effect on Nana's numbers if uncaught. Reconcile every row top to bottom, ranked by danger to revenue.

2.A working pipeline: a Spark Structured Streaming job and the SQL for every table it writes, including the scoreboard, that reproduces end to end in the provided containers from just the feed and your .env.

3.An account of your key decisions: ADRs on how you write to PostgreSQL, how both raw events and scoreboard counts stay duplicate-safe, and how late data is handled. Plus latency\_[report.md](http://report.md): measured landed-to-queryable time, and whether 30 seconds held.

4.A load test and an ADR titled "Is Spark justified at this volume?" Measure what the normal feed actually delivers, in events per second, then drive the generator with --rate in steps well past today's volume, past tripling and past a flash sale on top of it, until freshness breaks or the generator can't keep up. Record, for each step, the rate asked for, the rate achieved, and landed-to-queryable time. The ADR argues from those numbers, not from reputation: what a simpler design would need at today's volume and at tripling, what Spark buys and costs here, the volume at which your answer flips, and your verdict. Either verdict can score full marks; one the numbers don't support can't.

5.A freshness alert: when landed-to-queryable exceeds 30 seconds, an alert reaches a channel someone would see. An email to the Mailpit container, a call to a local webhook container, or a log-based alert you demonstrate are all acceptable. Show it firing (slow or pause your job to force it) and clearing, and say who acts on it and what they do first. An alert that fires every minute of a flash sale is as useless as none.

6.A runbook and a post-mortem, in [runbook.md](http://runbook.md) and [postmortem.md](http://postmortem.md), from the Incident Drills below.

7.A one-page memo to Nana, business language, no tool names: answer what she's hoping for, give a yes-or-no on re-upload risk, answer whether the system she's paying for is the right size, and say what you couldn't verify.

[8.One](http://8.One) improvement beyond the brief, built and justified by what it's worth to Nana or whoever watches the scoreboard.

Incident Drills

A system Nana can leave running has to survive the day it breaks. Two drills happen during the lab, while your pipeline is running on a live feed. Your instructor picks the moment; you won't get warning.

•Drill 1, the job dies mid-batch. Your instructor kills the streaming job while it's writing. Bring it back using only your runbook, then prove, with a reconciliation against the feed, that raw events and scoreboard counts are exactly right: nothing lost, nothing counted twice. Explain what was in flight when it died and what happened to it.

•Drill 2, a change the checkpoint can't absorb. Nana asks for a change to how the scoreboard is aggregated; your instructor gives you the exact change on the day. It changes the query's state, so the job can't simply restart from its existing checkpoint. Decide how to ship it: what happens to the old checkpoint, how the new scoreboard gets correct history for the day so far, and how you prove the switch-over counted nothing twice and skipped nothing.

[runbook.md](http://runbook.md) is written for a teammate on call who has never seen your code: how to start, stop and check the job, how to tell healthy from stuck, what to do when the freshness alert fires, and step-by-step recovery for both drills, including when it's safe to delete a checkpoint and when it isn't. Test it: someone else should be able to follow it cold.

[postmortem.md](http://postmortem.md) covers one drill, blameless: a timeline with timestamps from your logs, how it was detected and how long that took, the effect on Nana's numbers and for how long, contributing factors, what went well, and follow-up actions with an owner each. It describes what the system allowed to happen, not who did what wrong.

Stretch: Swapping the Folder for a Queue

Not required to pass. Nana doesn't need a queue today, but she has been burned by rework, so show her what the swap would really cost.

•Start the kafka profile, create a topic, and run the generator with --sink kafka. The same feed arrives as one message per row; the script's header describes the message layout.

•Point the same job at the topic instead of the folder, changing as little as possible, and land the same tables with the same guarantees. Replay the re-upload onto the topic (--replay works with --sink kafka too) and prove it is still duplicate-safe.

•Write an ADR on the swap: what changed in your code and what didn't; where your job's position in the stream is recorded (Spark's checkpoint or the broker's consumer-group offsets) and why that matters when the job restarts or the checkpoint is lost; what the number of partitions means for ordering and for scaling; how long the broker keeps messages and what that means for recovery; and whether Kloud Kart should make the swap, and when.

Grading Rubric

Objective	What's Assessed	What "Good" Looks Like

Analyze	Quality of your data diagnosis	Every problem found, categorised, and quantified with reconciling counts; impact on Nana's trust stated; ranked by risk.

Apply	Quality of your ingestion pipeline	A streaming query, not a timed script, that picks up files as they land and keeps running; the 30-second target met and shown with real measurements.

Apply / Create	Quality of your processing	Malformed rows quarantined, not dropped or crash-causing; late data handled per a defended threshold; writes idempotent, proven not claimed, for raw events and scoreboard counts alike.

Evaluate	Quality of your reasoning	Every judgement call named, decided, and defended, with the cost if wrong; real alternatives considered; a plain answer on what survives tripling and a swap to a queue.

Evaluate	Load test and "Is Spark justified?" ADR	A repeatable load test at stated CPU and memory, with asked-for and achieved rates and latency per step; the breaking point found, or the generator's ceiling named as the limit; a verdict that follows from the numbers, the simpler design given a fair hearing, and the volume at which the answer flips.

Apply / Evaluate	Operations: freshness alert	Alert shown firing and clearing on a real run when landed-to-queryable passes 30 seconds; delivered somewhere a person would see it; threshold, check interval and repeat behaviour defended; first response stated.

Evaluate / Create	Incident recovery, runbook and post-mortem	Both drills recovered, with reconciliation proving nothing lost or double-counted; the checkpoint-breaking change shipped deliberately, history rebuilt and the switch-over proven; a runbook a teammate can follow cold; a blameless post-mortem with timeline, detection time, impact and owned actions.

Evaluate / Create	Quality of what reaches the client	A memo Nana could act on without a follow-up meeting, answering her criteria including scoreboard duplicate-safety and whether the system is the right size, plus one improvement reasoned in her terms.

Create (stretch)	Queue swap	The same job reading the topic with minimal change and the same guarantees, re-upload onto the topic proven duplicate-safe; an ADR that gets offsets, consumer groups, partitions and retention right and ends with a dated recommendation.