# Learning with AI: From Answers to Experiments

An English technical sharing talk, using RabbitMQ and Kafka as a learning case study.

**Format:** two parts. Part 1, how my learning changed before AI and now: five slides, about 7.5 minutes. Part 2, applying it to RabbitMQ vs Kafka: about 10.75 minutes, with a live run of demo 02. About 18 minutes against a 20-minute target, then 10 minutes of Q&A: 30 minutes in total. Durations are estimates until a timed rehearsal. Audience: developers; no detailed broker knowledge required.

**Main idea:** AI took over most of the searching and fixing. The hard part now is making sure I understand: ask, then run.

**Status:** part 1 script drafted on 6 December 2026. Part 2 drafted on 7 December 2026: slides 6–14 have a draft script, and slide 15 (GitHub) is final. The talk runs about 18 minutes of a 20-minute target, plus 10 minutes of Q&A, 30 in total. The timings are rehearsal targets, not measured delivery times. Verify the first-person details before presenting; the script does not imply that every demo in this repository was personally run.

**Slide deck:** 15 slides, part 1 (1–5) and part 2 (6–15). The previous seven-slide deck is in git at `c327940`. [Open the offline HTML deck](slides/index.html) in a browser; its styles and scripts live in `slides/style.css` and `slides/app.js`. Use arrow keys or Space to navigate; the browser's print command saves it as PDF. Speaker notes live in this file, not the deck.

**Live demo:** demo 02 runs live on slides 9–10; the commands are under [Live demo commands](#live-demo-commands-demo-02).

## Run of show

| Part | Slide | Title | Time | Cumulative | What the audience should remember |
|---|---|---|---:|---:|---|
| 1 | 1 | How I learn a new technology | 1 min | 0:00–1:00 | Two parts: how learning changed, then RabbitMQ vs Kafka. |
| 1 | 2 | Before AI: docs, tutorial, forum | 1.5 min | 1:00–2:30 | Most of the time went to searching, fixing, and getting it to run. |
| 1 | 3 | Now: the same three steps | 3.5 min | 2:30–6:00 | AI changed each step: curated docs, a tutorial for my stack, debugging in context. The time saved goes to practice. Then “what could go wrong?”, about 1 min of answers. |
| 1 | 4 | Two traps: ask, then run | 1 min | 6:00–7:00 | It runs ≠ I understand → ask. Clear ≠ correct → run. |
| 1 | 5 | The hard part | 0.5 min | 7:00–7:30 | The hard part moved: from making it work to making sure I understand. |
| 2 | 6 | Where it started | 1 min | 7:30–8:30 | Articles, and AI trained on them, can be outdated or one-sided, so I tested it myself. |
| 2 | 7 | Queue vs log | 0.5 min | 8:30–9:00 | The rule we all learned: RabbitMQ is a queue, Kafka is a log. |
| 2 | 8 | Then each borrowed from the other | 1 min | 9:00–10:00 | On paper, each broker now does both. Does that hold in practice, from PHP? |
| 2 | 9 | 20 workers. 4 partitions. | 1.25 min | 10:00–11:15 | Predict first, then run demo 02 live on 4 partitions. |
| 2 | 10 | 4 busy. 16 idle. | 1.75 min | 11:15–13:00 | RabbitMQ hands out jobs; Kafka hands out partitions (live: 20 partitions → 20 busy). |
| 2 | 11 | Need more workers? | 1 min | 13:00–14:00 | RabbitMQ: add workers. Kafka: plan partitions up front (a topic change, only goes up). |
| 2 | 12 | One slow job | 1.25 min | 14:00–15:15 | RabbitMQ routes around it but loses order; Kafka keeps order but everything behind it waits. |
| 2 | 13 | A job fails | 1.25 min | 15:15–16:30 | RabbitMQ remembers the failure; Kafka only remembers a position. |
| 2 | 14 | Replay since 10:00 | 1.25 min | 16:30–17:45 | A queue forgets; a log lets you go back. Kafka wins this one. |
| 2 | 15 | The details are on GitHub | 0.5 min | 17:45–18:15 | AI helped me ask better questions; the experiments helped me decide what to believe. |
| — | — | Buffer | ~1.75 min | 18:15–20:00 | Room for the live demo's waits. |
| — | — | Q&A | 10 min | 20:00–30:00 | Discuss the learning method or the demo's scope. |

On slide 9, ask for a prediction, then run the 4-partition demo live and move to slide 10 to explain the result. On slide 10, ask what to change, run it again with 20 partitions, then click to reveal twenty partitions.

## Part 1 — How I learn: before AI and now

Five slides, about 7.5 minutes: the same three learning steps (docs, tutorial, errors) before AI and now, a question to the audience, two new traps and the two habits for them (ask, then run), and one closing point, the hard part, that leads into part 2. The paragraphs below are proposed spoken English. Vietnamese stage cues are instructions for the presenter and are not spoken.

### Slide 1 — How I learn a new technology

**On screen:** eyebrow “Not what I learn, but how”; “How I learn a new technology / before AI and now”; agenda “01 How my learning changed · 02 RabbitMQ vs Kafka”.

**Stage cue:** Vào thẳng chuyện học, không liệt kê đã học gì. Không giới thiệu tính năng broker ở đây.

<!-- script-start -->
I've had to learn a lot of new things for work: languages, frameworks, packages. The list doesn't matter. What matters is how I learn them, and that has changed a lot. So this talk has two parts.

First, I'll compare how I learned before AI with how I learn now: what got better, and two new traps I walked into.

Then I'll apply that to the most recent thing I learned: message brokers. I work with PHP. I wanted to understand RabbitMQ and Kafka well enough to choose between them, not just repeat a comparison table. I'll share a few things I learned about how these two brokers really differ.
<!-- script-end -->

### Slide 2 — Before AI: docs, tutorial, forum

**On screen:** three boxes in a row, Docs → Tutorial → Errors, each with a small drawing (scattered pages, a long step list with a missing step, an unanswered question) and its cost: “Pieces, not how they fit” · “Long, maybe outdated, more than I need” · “Post a question and wait”. One click per box, a fourth for “Most of my time went to searching, fixing, and getting it to run.”

**Stage cue:** Kể như chuyện của chính mình, không đọc ba box. Nếu khán giả đông, hỏi nhanh: “Ai từng mất cả buổi vì một bước thiếu trong tutorial?”

<!-- script-start -->
Before AI, I always started with the official documentation. Docs are good at two things: an overview, and a page for each feature. But each page explains one piece. What I needed was how the pieces fit together in an application like mine.

So next came a tutorial. It connects the pieces, but it's long. It may be written for an older version. It may skip a step the author thought was obvious, and then I'm stuck. And it covers things I don't need yet.

Then something breaks, and this was the expensive part. When I'm new to a technology, I can't read the error yet. So I searched Stack Overflow and forums. If nobody had hit the same problem, I posted a question and waited.

Each of these steps works. But most of my time went to searching, fixing, and just getting it to run.
<!-- script-end -->

### Slide 3 — Now: the same three steps

**On screen:** the same three boxes, new text: “Official site, or an AI summary I keep locally” (chips llms.txt · Context7 · docs/01-source-summary.md) · “Built for my stack, one question per demo” (chips PHP · Docker · 10 demos × 2 brokers) · “Debug with AI, in my own context” (the `array_filter(['0','1','2'])` snippet). Each box strikes through its old cost from slide 2. Click 4: “Learning this way, what could go wrong?”

**Stage cue:** Mỗi box một ví dụ thật. Ví dụ partition “0” chỉ để minh hoạ ý “có bug, debug cùng AI”; không cần đi vào chi tiết. Câu “practicing more” chỉ nói, không có trên slide. Click 4 rồi hỏi, dừng chờ; mời 1–2 người trả lời, tối đa khoảng 1 phút, không thảo luận; slide 4 sẽ trả lời. Không ai nói thì đi tiếp.

<!-- script-start -->
Today I still go through the same three steps. Each one has changed.

Docs first. I still read the official site. But I also ask AI to pull the important parts into a short local document, and I learn from that. Stripe, Cloudflare, and Next.js publish a file called llms.txt: an index of their docs, written for AI tools. RabbitMQ and Kafka don't have one yet, so I used Context7, a tool that gives the AI current docs. My first document here was a summary of RabbitMQ's page comparing itself with Kafka.

Second, the tutorial. Instead of a long, generic one, I asked AI to build a tutorial for me, in PHP and Docker, the stack I know best. It became ten small demos. Each one asks a single question and runs it on both brokers.

Third, errors. Now I debug together with AI, in my own context. In one Kafka demo, a worker silently disappeared from the results. The cause was pure PHP: that worker owned partition “0”, and PHP treats the string “0” as false, so a filter dropped it. As a beginner, that could have cost me an afternoon. With AI, it was a short conversation.

So the time I used to spend searching and fixing now goes to practicing more.

With this new way of learning, what do you think could go wrong?
<!-- script-end -->

### Slide 4 — Two traps: ask, then run

**On screen:** eyebrow “Two new traps”, title “Ask, then run”. Click 1: “It runs ≠ I understand” → **Ask**, “What is it doing? Why do I need it?”. Click 2: “Clear ≠ correct” → **Run**, “Test it myself. Trust the result.”

**Stage cue:** Nói nhanh; slide 3 đã nói thực hành giờ rẻ. Chỉ hai việc, Ask và Run, không đi vào chi tiết vòng lặp. Phần 2 làm mẫu ở case 1 (cho khán giả đoán trước khi chạy).

<!-- script-start -->
For me, more practice came with two new traps.

The first: it runs, so I think I understand. The demos worked, but I couldn't always explain what they did. So before running anything, I ask: what is this doing, and why do I need it? Knowing the purpose first turns a list of commands into a story I can follow.

The second: AI explains things clearly and confidently, and a clear answer is easy to believe. But clear is not the same as correct. So I run it myself, and trust the result over the explanation.
<!-- script-end -->

### Slide 5 — The hard part

**On screen:** “The hard part”. “Before AI: Making it work” is visible; click 1 strikes it through and shows “Now: Making sure I understand”, then a small “Part 2 · RabbitMQ vs Kafka →”.

**Stage cue:** Nói ngắn, như trải nghiệm của mình, không khuyên khán giả. Không tóm tắt lại các slide trước; đồng nghiệp đã nắm phần docs/tutorial/lỗi.

<!-- script-start -->
Looking back, one thing changed for me.

Before AI, the hard part was making something work. Now, the hard part is making sure I understand it.

That's what I tried to keep in mind while learning RabbitMQ and Kafka. Here's what I found.
<!-- script-end -->

## Part 2 — RabbitMQ vs Kafka

About 10.75 minutes; with part 1 the talk runs about 18 minutes of a 20-minute target. Slides 6–14 have a draft script below. Old slide 7, the loop recap, kept further down for its prompt, is replaced by slide 15. Dropped on 7 December 2026: the demo 03 delivery-limit example (too small a detail) and “The answer” recap slide (the four cases answer slide 8's question themselves).

### Outline

- **6 · Where it started** (1 min). RabbitMQ's own comparison page says most comparisons were written “by someone who sells one of them”. AI learns from those articles, so I tested it myself: ten PHP demos on both brokers.
- **7 · Queue vs log** (0.5 min). The rule most of us learned: RabbitMQ is a queue (ack a message, and it's gone), Kafka is a log (read it, and it stays; only the consumer's position moves).
- **8 · Then each borrowed from the other** (1 min). RabbitMQ added streams, a log (3.9, 2021). Kafka added share groups, a queue on top of the log (GA in 4.2, 2026). On paper, each does both. The question for the rest of part 2: does that hold in practice, from PHP?
- **9–10 · Case 1: scale the workers** (3 min, demo 02 live). Ask and run, with the audience predicting first: 20 PHP workers, 4 partitions, how many busy? I guessed 20; 4 were busy, and RabbitMQ used all 20. With 20 partitions, Kafka used all 20 too. RabbitMQ hands out jobs; Kafka hands out partitions.
- **11 · Case 1: need more workers?** (1 min, demo 02). RabbitMQ: the dev starts more processes, no broker change, and can scale back down; the price is no order across workers. Kafka: a topic change first, often an ops task; partitions only go up (20 → 2 is refused); adding partitions moves keys, so per-key order can break during the switch. RabbitMQ: add workers. Kafka: plan partitions up front.
- **12 · Case 2: one message takes long** (demo 06). Job 3 takes 8 s, the others 200 ms. RabbitMQ: the other worker takes everything else; the slow job only holds its own worker, and order across workers is lost. Kafka: jobs 5, 7, 9 sit behind job 3 in the same partition and finish at ~9 s; order per partition is kept. Line: keeping order and waiting are the same coin. Notes only: RabbitMQ's prefetch buffer can hold jobs behind a slow one too, and single active consumer brings back both order and the waiting.
- **13 · Case 3: a job fails** (demos 03, 06). Job 3 throws every time. Worker crashes: RabbitMQ counts each failed delivery, a crash included, and after the limit (20 by default) dead-letters the job; Kafka restarts from the committed offset, which is job 3 again, forever, and everything behind it waits. Skip it: RabbitMQ parks it in the DLQ with the reason in `x-death`; Kafka commits past it, and nothing records that it failed. Line: RabbitMQ remembers the failure; Kafka only remembers a position. Getting the same on Kafka means building retry topics and a DLQ (demo 03). Caveat on screen: RabbitMQ needs `x-dead-letter-exchange`; without it the job is dropped after the limit. Notes only: share groups count deliveries and have an opt-in DLQ since 4.4 (October 2026), but no PHP client.
- **14 · Case 4: replay since yesterday** (demo 07). A bug shipped at 10:00; fix it, then reprocess everything since then. RabbitMQ queue: acked means deleted, so there is nothing to replay; a stream replays by offset or time, but from PHP the app stores its own offset. Kafka: the broker keeps each group's offset; reset the group to a timestamp, or look it up in code with `offsetsForTimes()`. Both only within retention. Line: a queue forgets; a log lets you go back. Kafka wins this one. Ties back to slides 7–8: the log is what makes replay possible.
- **15 · The details are on GitHub**. `github.com/mbvb1223/rabbitmq_kafka`: ten demos, the full comparison, notes in English and Vietnamese. Then Q&A.
- **Q&A pocket, not a slide: from PHP, not yet.** The borrowed features would fix the weak spots in the cases, but not from PHP: Kafka share groups (cases 1–3) have no PHP client; a RabbitMQ stream (case 4) replays, but the app stores its offset. Pattern if asked: RabbitMQ knows each message, Kafka knows a position.
- **Q&A pocket, not a slide: durability** (demo 10). Kafka `acks=1` with lagging followers lost 61,104 acknowledged messages and reported 0 errors; `acks=all` + `min.insync.replicas=2` lost 0; a RabbitMQ quorum queue lost 0. Use it for “Is RabbitMQ safer?”.

### Slide 6 — Where it started

**On screen:** dark slide, part label “Part 2 · RabbitMQ vs Kafka”. The quote “Most existing comparisons of these two systems were written years ago by someone who sells one of them.” with the last words highlighted, and the source `rabbitmq.com/docs/compare/kafka`. Click 1: “AI learned from those same articles: just as outdated, just as one-sided.” Click 2: “So I tested it myself.” with chips “10 demos · PHP · RabbitMQ 4.3 + Kafka 4.3”.

**Stage cue:** Đọc chậm câu quote, nhấn vào “someone who sells one of them”. Bấm 1 khi nói “That made me think about AI”: đây cũng là chỗ ý “Clear ≠ correct” của slide 4 quay lại (câu trả lời rõ ràng của AI dựa trên bài viết một chiều). Bấm 2 ở “So I…”.

<!-- script-start -->
This part started with that RabbitMQ page, the one comparing itself with Kafka.

One sentence on that page stuck with me: "Most existing comparisons of these two systems were written years ago by someone who sells one of them."

That made me think about AI. It learned from those same articles. So its comparison can be just as outdated, and just as one-sided. Clear, but not always correct.

So I didn't take the comparison from an article, or from AI. I tested it myself, on my own stack, with those ten demos.
<!-- script-end -->

### Slide 7 — Queue vs log

**On screen:** “Queue vs log”, two cards. RabbitMQ, “Queue”: jobs flowing into a worker, the front one fading out; “A message is a job. Ack it, and it's gone.” Kafka, “Log”: numbered cells that stay put while one consumer marker steps forward; “Read it, and it stays. Only the consumer's position moves.” No clicks.

**Stage cue:** Nói nhanh: khán giả đã biết queue và log, mỗi bên một câu là đủ.

<!-- script-start -->
The rule most of us learned is simple. RabbitMQ is a queue: a message is a job, and once it's acknowledged, it's gone. Kafka is a log: you read a message, it stays, and only your position moves.
<!-- script-end -->

### Slide 8 — Then each borrowed from the other

**On screen:** the same two cards as slide 7. Click 1: RabbitMQ becomes “Queue + log”, with “Streams · 3.9 · 2021” and the log animation from slide 7 (cells stay, one consumer marker steps forward); “A log inside RabbitMQ. Read it, and it stays.” Click 2: Kafka becomes “Log + queue”, with “Share groups · GA 4.2 · 2026”: three workers (w1–w3) take records from one partition, each record turns orange when taken and dark when acked; “Workers share one partition. Each record is acked on its own.” Click 3: “On paper, each does both.” Click 4: “In practice, from PHP?”

**Stage cue:** Để animation chạy xong rồi mới nói câu kế. Câu hỏi ở click 4 dẫn vào bốn case; các case tự trả lời. Giới hạn của client PHP (share groups chưa có client PHP, offset của stream do app tự lưu) để dành cho Q&A.

<!-- script-start -->
RabbitMQ's own page says this rule is out of date on both sides.

RabbitMQ added streams in 2021: a log inside RabbitMQ. You read a message, and it stays.

Kafka went the other way. It added share groups, production-ready since version 4.2 this year. Several workers share one partition, and each record is acknowledged on its own, like a queue.

So on paper, each broker now does both. I wanted to know if that holds in practice, from my PHP code. So I tried four everyday cases.
<!-- script-end -->

### Slide 9 — 20 workers. 4 partitions.

**On screen:** three cards, “200 · jobs”, “20 · PHP workers, one consumer group”, “4 · Kafka partitions”. Click 1: “Which one finishes first?” Do not show worker assignment, times, or the answer.

**Stage cue:** Đặt câu hỏi, dừng khoảng 5 giây; cho giơ tay hoặc nói nhanh, không thành thảo luận. Vẫn ở slide 9, chạy demo 02 trực tiếp: RabbitMQ 20 worker, rồi Kafka 4 partition. Xong mới chuyển sang slide 10.

<!-- script-start -->
First case: scaling workers.

I had two hundred jobs. I started twenty PHP workers on each broker. On Kafka, they're one consumer group, and the topic has four partitions.

Same jobs, same workers. Which one finishes first?
<!-- script-end -->

### Slide 10 — 4 busy. 16 idle.

**On screen:** two rows of 20 worker cells. Kafka, 4 partitions: four orange cells P0–P3, sixteen dashed “idle”, 2.5 s; “A partition goes to one worker.” RabbitMQ, 1 queue: all twenty filled, 0.5 s; “A job goes to the next free worker.” The cells pop in on arrival. Click 1: Kafka becomes 20 partitions, the idle cells fill with P4–P19, and 2.5 s becomes 0.5 s. Click 2: “RabbitMQ hands out jobs. Kafka hands out partitions.” Footnote: “Recorded in demo 02 · 200 jobs × 50 ms · RabbitMQ prefetch 10”.

**Stage cue:** Demo 4 partition đã chạy ở slide 9. Sau câu “What would you change…?”, dừng cho khán giả đoán, rồi chạy lại Kafka với 20 partition, xong mới bấm click 1. Chuyện chi phí khi scale (partition chỉ tăng, key bị dời): để dành cho slide 11.

<!-- script-start -->
RabbitMQ: half a second. Kafka: two and a half seconds.

Kafka isn't slow. Only four of the twenty workers got work. Sixteen sat idle. I expected twenty.

In a consumer group, one partition goes to one worker. Four partitions, four busy workers. Starting more processes didn't change that.

So what would you change to let all twenty work?

Twenty partitions. Now all twenty are busy, and it takes half a second, the same as RabbitMQ.

That's the difference: RabbitMQ hands out jobs. Kafka hands out partitions.
<!-- script-end -->

### Slide 11 — Need more workers?

**On screen:** two dark cards, each with one scaling knob (− / number / +). RabbitMQ, “Workers”, click 1: + is pressed and the count goes 4 → 8 (four worker boxes pop in), then − is pressed and it settles at 6; “Up or down, any time, by the dev”. Kafka, “Partitions”, click 2: + goes 4 → 8 (P4–P7 pop in), then − shakes, turns red, and an “only goes up” tag pops in; “A topic change, often by ops / Keys move: order can break”. Click 3: “RabbitMQ: add workers. Kafka: plan partitions up front.”

**Stage cue:** Một ý thôi: scale bằng cách vặn cái gì. Để animation chạy xong rồi mới nói câu kế. Chuyện key bị dời nói một câu ở click 2; chi tiết hash chỉ nói nếu có người hỏi.

<!-- script-start -->
For a PHP team, this matters more than the half second.

On RabbitMQ, the knob is workers. The developer turns it up or down, any time.

On Kafka, the knob is partitions. Turning it is a topic change, often for ops. It only goes up. And keys move to new partitions, so order per key can break.

So on RabbitMQ, we add workers. On Kafka, we plan partitions up front.
<!-- script-end -->

### Slide 12 — One slow job

**On screen:** “10 jobs, 2 workers · job 3 takes 8 s, the rest 200 ms”, then two cards with worker lanes (not to scale). Click 1, RabbitMQ (1 queue, prefetch 1): A shows job 1, then job 3 as a dark bar that fills for ~2.4 s; meanwhile B pops in 2, 4, 5 … 10; “Only job 3 is late. Order is lost: …, 10, 3.” Click 2, Kafka (2 partitions, odd / even): A · P0 shows 1, the job 3 bar, then 5, 7, 9 in orange once the bar is full; B · P1 pops 2, 4, 6, 8, 10, then a dashed “idle”; “5, 7, 9 wait ~8 s behind it. Order is kept.” Click 3: “Keep the order, and you wait. Skip the wait, and you lose the order.”

**Stage cue:** Để animation của mỗi thẻ chạy hết (khoảng 3 giây) rồi mới nói câu kết của thẻ đó. Prefetch và single active consumer chỉ nói nếu có người hỏi.

<!-- script-start -->
Second case: one job is slow. Ten jobs, two workers. Job three takes eight seconds; the rest take two hundred milliseconds.

On RabbitMQ, worker A is stuck on job three, and worker B just takes everything else. Only job three is late. But it finishes last, so the order is gone.

On Kafka, odd jobs go to partition zero and even jobs to partition one. Jobs five, seven and nine share job three's partition, so they wait eight seconds behind it. Worker B finishes its partition and sits idle; it can't help. But the order is kept.

So: keep the order, and you wait. Skip the wait, and you lose the order.
<!-- script-end -->

### Slide 13 — A job fails

**On screen:** “Job 3 throws every time”, then a 2×2 grid. Columns: “RabbitMQ · with x-dead-letter-exchange” and “Kafka · consumer group”. Each cell shows jobs 1–5. Click 1, row “Worker crashes · no ack, no commit”: RabbitMQ's job 3 counts ×1…×20 and stops, then moves into a DLQ box while 4 and 5 turn done; “Counts the failures, then stops.” Kafka's job 3 flashes, a ↻ spins and “restart #n” keeps climbing, 4 and 5 stay dashed; “Back to the same offset. Forever.” Click 2, row “Skip it · move on to job 4”: RabbitMQ's job 3 drops into the DLQ; “Parked in the DLQ, with the reason.” On Kafka, a “▲ commit” marker slides past job 3 and every cell turns done, job 3 included; “Still in the log. Nothing says it failed.” Click 3: “RabbitMQ remembers the failure. Kafka only remembers a position.” Footnote: “Quorum queue: delivery limit 20 by default; without a dead-letter exchange the job is dropped · demos 03, 06”.

**Stage cue:** Ở click 2, chỉ vào ô job 3 bên Kafka lúc nó đổi sang màu “done” giống các ô khác: đó là điểm chính. Câu “you build retry topics and a DLQ yourself” nói miệng, không có trên slide. `reject` vs `nack` và DLQ của share groups chỉ nói nếu có người hỏi.

<!-- script-start -->
Third case: a job fails. Say job three throws every time.

First, the worker just crashes on it. RabbitMQ counts every failure, and after the limit it moves the job to a dead-letter queue. Kafka restarts from the last committed offset, which is job three again. It crashes again, forever, and everything behind it in that partition waits.

So you skip it instead. On RabbitMQ, the job lands in the dead-letter queue, with the reason. On Kafka, you commit past it. It's still in the log, but nothing says it failed. A week later, nobody knows which messages broke.

RabbitMQ remembers the failure. Kafka only remembers a position. To get the same on Kafka, you build retry topics and a dead-letter queue yourself.
<!-- script-end -->

### Slide 14 — Replay since 10:00

**On screen:** “A bug shipped yesterday at 10:00. Fix it, then reprocess everything since then.” Each timeline has 10 messages with a 10:00 flag before the 4th. Click 1, RabbitMQ: the “Queue” row's cells vanish one by one into dashed slots, “Acked = deleted. Nothing to replay.” Click 2: the “Stream” row's “▲ consumer” jumps back from now to 10:00, the cells after it turn orange (reprocessed), and an “offset: yours” chip pops in, “Replays from 10:00, but from PHP you store the offset.” Click 3, Kafka: the “Topic” row rewinds the same way, “The broker keeps the offset. Rewind it to 10:00.”, with `// stop the group, then` · `--reset-offsets --to-datetime …T10:00:00.000Z` · `// or a one-off read from PHP` · `offsetsForTimes() + assign()`. Click 4: “A queue forgets. A log lets you go back.” Footnote: “Both only within retention · demo 07”.

**Stage cue:** Nối lại slide 7: queue thì ack xong là mất, log thì còn. Nói “Kafka wins this one” để giữ cân bằng sau ba case RabbitMQ thắng hoặc hoà. Chunk của RabbitMQ stream và việc php-rdkafka không có Admin API chỉ nói nếu có người hỏi.

<!-- script-start -->
Last case: a bug shipped yesterday at ten. We fix it, and now we need to reprocess everything since ten.

On RabbitMQ, if those jobs went through a queue, they're gone: acknowledged means deleted. There's nothing to replay. With a stream, we could replay from ten. But from PHP, the app stores its own offset.

On Kafka, nothing was deleted, and the broker keeps each group's offset. We stop the consumers, move the group back to ten, and start them again. Or, from PHP, we read everything since ten with offsetsForTimes, without touching the group.

A queue forgets. A log lets you go back. Kafka wins this one.
<!-- script-end -->

### Slide 15 — The details are on GitHub

**On screen:** eyebrow “Thank you”, “The details are on GitHub”, `github.com/mbvb1223/rabbitmq_kafka`, chips “10 demos × 2 brokers · full comparison table · notes in EN + VN · this deck”, “Questions?”. No clicks.

**Stage cue:** Câu cuối nối lại Ask và Run của slide 4. Để slide này suốt Q&A.

<!-- script-start -->
Everything I skipped is in the repo. Each demo runs in Docker, with its own notes.

AI helped me ask better questions. The experiments helped me decide what to believe.

Thank you.
<!-- script-end -->

### Old slide 7 — A learning loop I can reuse

**On screen:** Ask → Predict → Run → Explain. Keep the reusable prompt available in speaker notes or the shared Markdown. Leave this slide visible during Q&A.

**Stage cue:** Đọc bốn bước chậm, mỗi bước nối với ví dụ vừa xem. Dừng sau câu kết rồi mời câu hỏi. Nếu đang quá giờ, bỏ đoạn “There is also…” và đi thẳng tới prompt.

The routine I want to take into my next learning project has four steps.

First, ask one concrete question. In our example: what happens when I add more workers? A narrow question makes it easier to design a useful experiment and recognize its limits.

Second, predict. Before running the code, say what you expect to see and why. Even a wrong prediction is useful, because it tells you exactly which part of your understanding needs attention.

Third, run. Look for the evidence that answers the question: the worker counts, the configuration, or the delivery log. Keep enough context to understand how the result was produced.

Fourth, explain. Describe the result in your own words. Change one condition and predict again. In our case, moving from four partitions to twenty was a simple way to test the explanation.

There is also a practical benefit to writing this down. A short note with the question, prediction, result, and explanation gives you somewhere useful to restart when you return to the topic later.

Here is a prompt you can adapt:

Help me understand one idea. Build a small experiment. Ask me to predict the result before I run it. Then help me explain what happened.

For me, this is the part of learning with AI worth repeating. I can ask for a lesson that fits how I learn, and use small experiments to check my progress.

AI helped me ask better questions. The experiments helped me decide what to believe.

Thank you. I would be happy to take questions.

## Live demo commands (demo 02)

From [demo 02](../demo/02-scale-consumers/README.md) and the [shared setup](../demo/README.md#one-time-setup). The benchmark clock starts after the workers are ready, so Kafka's group settle (~7–18 s per run) is dead air, not part of the result. New timings will differ a little from the measured 0.52 s and 2.59 s (shown rounded: 0.5 s, 2.5 s); the busy/idle counts are the point.

```bash
# host (repo root), once: start the brokers and the php container
docker compose up -d --build
docker compose exec php composer install

# host (repo root), before the talk: clean queue, topic scale.jobs back to 4 partitions
demo/02-scale-consumers/reset.sh

# host (repo root): open the php container shell (starts in /demo)
docker compose exec php sh
```

```bash
# php container (/demo), slide 9: 20 RabbitMQ workers (prefetch 10), then 20 Kafka workers on 4 partitions
php 02-scale-consumers/rabbitmq/bench.php 20
02-scale-consumers/kafka/run bench.php 20
```

```bash
# host (repo root), slide 10: grow the topic to 20 partitions
demo/bin/kafka kafka-topics --alter --topic scale.jobs --partitions 20

# php container (/demo): same 20 workers, now 20 partitions
02-scale-consumers/kafka/run bench.php 20
```

If a run is interrupted, check for leftover consumer-group members first ([demo 02 gotchas](../demo/02-scale-consumers/README.md#gotchas-hit-while-building-this)).

## Scope and evidence for rehearsal

Keep the main delivery simple. Use this table to prepare accurate answers and check the slide footnotes.

| Statement used in the talk | Evidence | Scope to preserve |
|---|---|---|
| “Most existing comparisons… by someone who sells one of them”; the page says the old rule no longer holds on either side (paraphrased on slide 8). | Quoted from [rabbitmq.com/docs/compare/kafka](https://www.rabbitmq.com/docs/compare/kafka), checked 6 December 2026; summary in [01-source-summary.md](01-source-summary.md). Re-checked 7 December 2026 through Context7's index of the page; the live page sits behind a Cloudflare browser check, so open it in a browser before presenting. | Quote verbatim; the page may be edited later, so re-check before presenting. |
| Slide 8: RabbitMQ streams since 3.9 (2021); Kafka share groups production-ready since 4.2 (February 2026). | [Convergence research](news/05-convergence-share-groups-vs-streams.md) (status row and timeline); [Kafka news](news/02-kafka-news.md). | Share groups: early access in 4.0, preview in 4.1, GA in 4.2.0 (2026-02-17); members take records from the same partition and ack each one, while the records stay until retention. RabbitMQ streams have no competing consumers; RabbitMQ says they complement queues rather than replace them. |
| From PHP: share groups have no client; the app stores a RabbitMQ stream's offset. | [Demo 99 §5](../demo/99-final/README.md#5-it-depends-on-the-client-not-only-the-broker); demos 07 and 08. | php-rdkafka has no share-consumer binding (librdkafka's is Preview); php-amqplib speaks AMQP 0-9-1 only. Confluent targets non-Java clients for H2 2026, so re-check before presenting. Re-checked 7 December 2026: php-rdkafka issue #616 “Add share consumers” is still open with no comments; the librdkafka 2.16.0 notes don't mention share consumers. |
| Before AI: docs → tutorial → Stack Overflow, with the costs on slide 2. | The presenter's own account, 6 December 2026. | Personal experience; keep it first-person. |
| Stripe, Cloudflare, and Next.js publish `llms.txt`; RabbitMQ and Kafka don't. | Checked 6 and re-checked 7 December 2026, same result: `docs.stripe.com/llms.txt`, `developers.cloudflare.com/llms.txt`, `nextjs.org/docs/llms.txt` returned 200; `rabbitmq.com/llms.txt` and `kafka.apache.org/llms.txt` returned 404. Standard: [llmstxt.org](https://llmstxt.org). | Sites change; re-check before presenting. |
| Context7 gives the AI current RabbitMQ and Kafka docs. | Context7 indexes `/websites/rabbitmq` and `/apache/kafka`, checked 6 December 2026. | Describe it as one tool used in this project, not the only option. |
| The first document summarized RabbitMQ's comparison page. | [01-source-summary.md](01-source-summary.md), [02-related-research.md](02-related-research.md). | The bias audit covers that one vendor page. |
| A worker owning partition “0” vanished because PHP treats `"0"` as false. | [Demo 02 gotchas](../demo/02-scale-consumers/README.md#gotchas-hit-while-building-this). | Hit while building the demos; used only to show debugging with AI, without details. |
| The learning material includes ten demos; commands sometimes needed more explanation. | The earlier talk draft recorded the demo-03 learning difficulty on 20 October and purpose-first requests on 16 November; [demo index](../demo/README.md). | First-person narration is proposed wording. Confirm which experiences the presenter wants to describe; do not imply all ten demos were personally executed. |
| RabbitMQ: 20 busy, approximately 0.52 s. Kafka with four partitions: 4 busy, 16 idle, approximately 2.59 s. | [Demo 02, RabbitMQ Act 1 and Kafka Act 1](../demo/02-scale-consumers/README.md); [bilingual notes](../demo/02-scale-consumers/NOTES.md). | 200 independent jobs with 50 ms simulated I/O wait; one sequential consumer per PHP worker; one Kafka consumer group; RabbitMQ prefetch 10. Recorded demo environment: RabbitMQ 4.3.6 and Kafka 4.3.1. |
| Kafka with twenty partitions: 20 busy, approximately 0.52 s. | [Demo 02, Kafka Act 2](../demo/02-scale-consumers/README.md#act-2-add-partitions). | Same workload and worker count. A measured result under this setup, not a universal performance comparison. |
| Slide 11: RabbitMQ scales by starting processes; Kafka partitions only go up, and growing them moves keys. | [Demo 02, Kafka Act 2](../demo/02-scale-consumers/README.md#act-2-add-partitions) (the refused `--partitions 2` error, key remapping) and its Compare table. | “Often an ops task” depends on the team: it is true where topics are managed by ops or infrastructure code. Growing works online; per-key order breaks only for keyed messages during the switch. RabbitMQ competing consumers keep no order across workers. |
| Slide 12: RabbitMQ, prefetch 1: only job 3 is late (8.2 s), B finishes the rest by 1.6 s, order lost. Kafka: 5, 7, 9 finish at 8.9–9.3 s behind job 3; B is idle after 1.5 s; order per partition kept. | [Demo 06](../demo/06-head-of-line/README.md), RabbitMQ Act 1 and Kafka Act 1; [notes](../demo/06-head-of-line/NOTES.md). | Two workers, 10 jobs, odd/even keys on 2 partitions. With RabbitMQ prefetch 10, 5, 7, 9 wait behind job 3 too (RabbitMQ Act 2). The lane animation is not to scale. |
| Slide 13: a worker crash counts toward the RabbitMQ delivery limit (20 by default), then the job is dead-lettered; a Kafka worker that crashes without committing restarts on the same offset forever; committing past a failed record leaves no trace of the failure. | [RabbitMQ quorum queues](https://www.rabbitmq.com/docs/quorum-queues): since 4.3 the delivery count rises on `reject` and on channel/session termination with unacked messages, not on `nack`; default limit 20 since 4.0; checked 7 December 2026 via Context7. [Demo 06](../demo/06-head-of-line/README.md) Kafka Act 2 (poison loop) and Compare; [demo 03](../demo/03-retry-dlq/README.md) (“commits past it and loses it”). Share-group DLQ: [Kafka 4.4.0 release](https://kafka.apache.org/blog/2026/10/22/apache-kafka-4.4.0-release-announcement/) (KIP-1191, off by default), checked 7 December 2026. | Without `x-dead-letter-exchange`, RabbitMQ drops the job after the limit. The skipped Kafka record stays in the log until retention; only the failure isn't recorded. Kafka share groups count deliveries (default limit 5) and have an opt-in DLQ since 4.4 (released 22 October 2026), without a PHP client. |
| Slide 14: a RabbitMQ queue has nothing to replay once acked; a RabbitMQ stream replays by time, but from PHP the app stores its offset; Kafka keeps the group offset on the broker and resets it to a time. | [Demo 07](../demo/07-replay/README.md), RabbitMQ Acts 1–2 and Kafka Acts 1–3, and its Compare table; [notes](../demo/07-replay/NOTES.md). | Replay only within retention on both. A RabbitMQ stream starts at the chunk containing the time (a few older messages); Kafka is exact per message. An external group reset needs every consumer stopped; php-rdkafka has no Admin API, so it goes through the CLI or kafka-ui, while `offsetsForTimes()` + `assign()` works from PHP. |
| Kafka group settling is excluded from the displayed wall time. | [Demo 02 setup](../demo/02-scale-consumers/README.md#setup). | The clock starts when jobs are published after workers are ready. Do not describe 0.52 s as end-to-end process startup time. |

The partition limit here concerns active consumers in one consumer group under the sequential worker model used by the demo. It is not a blanket limit on every Kafka application: other group types and application-level processing models require separate analysis. The demo also does not establish that RabbitMQ scales without limit or preserves processing order across competing workers.

## Optional material — outside the main deck

### A 15-second aside, only if it fits naturally

The repository contains commit `5c0b94c` with this message:

> No diff provided. Please provide the code differences (diff) so I can generate an appropriate commit message for you.

Possible spoken line: “There is even a commit in this project whose message asks me to provide the diff. That was a useful reminder to read what I was accepting.”

This aside is optional and has no dedicated slide. Verify the context before presenting it as a personal anecdote. If time is tight, skip it.

### Demo 10 — a follow-up about experiment design

Keep [the durability demo](../demo/10-durability/README.md) as reading material or for a later session. Its [learning notes](../demo/10-durability/NOTES.md) explicitly state that the learning session summarized recorded README runs rather than running or walking through every act. A stage-ready personal account and recording still need preparation.

The recorded sequence is interesting: ordinary leader kills lost no messages in five runs; deliberately pausing followers for three seconds before killing the leader exposed loss with `acks=1`, while the producer reported zero failures. A run using `acks=all` with `min.insync.replicas=2` recorded zero loss under that scenario. In this brief stall, the ISR did not shrink; `acks=all` is the change responsible for waiting for the followers, while the separate reduced-replica act demonstrates the role of `min.insync.replicas`.

Its learning question is: “What failure did our successful test actually cover?” It is a Q&A pocket for “Is RabbitMQ safer?”; tell it first-person only after running it yourself. Do not describe `acks=1` as the demo client's default or use a process kill as evidence of correlated machine power loss.

### Q&A prompts

- **“So which broker should we use?”** The main experiment answers a work-assignment question under a specific setup. Broader choices also involve ordering, replay, retry behavior, and client support. Refer to the [comparison matrix](../demo/99-final/README.md) for the larger project.
- **“Why not always add partitions?”** The demo shows that it helps this independent-job workload. Partition changes need planning when key routing and ordering matter; see [demo 02 Act 2](../demo/02-scale-consumers/README.md#act-2-add-partitions).
- **“Does AI automatically remember my learning preferences?”** Describe the concrete practice used in this project: explicit instructions and written notes. Avoid making a product-wide memory promise; behavior depends on the tool and session context.
- **“What should I try tomorrow?”** Choose one small behavior from a technology you are learning. Ask for an experiment, write your prediction, run it, and explain one change to the setup.

## Preparation checklist

- [ ] Time a full rehearsal with the live demo; if it runs past 20 minutes, shorten slides 11–14 first.
- [ ] Before the talk, run `demo/02-scale-consumers/reset.sh` and check port 5672 is free (see [demo 99 §6](../demo/99-final/README.md#6-before-going-on-stage)).
