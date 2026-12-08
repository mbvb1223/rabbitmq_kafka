# My talk script

My own wording for the talk, rewritten from [04-talk-ai-learning.md](04-talk-ai-learning.md). Slide numbers follow the deck in [slides/index.html](slides/index.html).

## Part 1 — Learning with AI

### Slide 1 — Intro

Hi everyone. Today I'll share how I learn new things with AI, using RabbitMQ and Kafka as the example.

### Slide 2 — Before AI

Before AI, I started on the official website and read the docs. But docs are a bit dry, and hard to remember.

So to practice, I found a tutorial and followed it. It was often out of date, written for a different stack, or full of parts I didn't need.

So things kept breaking while I practiced.

I spent a lot of time fixing errors, instead of focusing on what I actually wanted to learn.

### Slide 3 — Now, with AI

With AI, it's the same three steps.

Many projects now publish docs for AI, like llms.txt or Context7, so I get a short summary instead of the full docs.

AI builds the exercises for my stack.

When something breaks, it already has the context to fix it fast.

So what could go wrong?

### Slide 4 — Ask, then run

First: it runs, but running isn't understanding. So I question AI, one small piece at a time, until I really get it.

Second: clear isn't correct. AI was wrong with me quite a few times, and it admitted it when I pushed back. So I always run it and check the result myself.

### Slide 5 — The hard part

So with AI, the hard part isn't making it run.

It's making sure I understand. Let's see how that went with RabbitMQ and Kafka.

## Part 2 — RabbitMQ vs Kafka

### Slide 6 — Where it started

RabbitMQ has a page comparing itself with Kafka. One line stuck with me: "Most existing comparisons of these two systems were written years ago by someone who sells one of them."

I was going to ask AI to compare them. But AI learned from those same articles: out of date, and maybe one-sided.

So I learned and compared them myself, at the same time, with ten small PHP demos.

### Slide 7 — Queue vs log

The most obvious difference: RabbitMQ is a queue. A message is a job. Once it's done, it's deleted.

Kafka is a log. You only read it, and the message stays. Only your position moves.

### Slide 8 — Then each borrowed from the other

But today, each has borrowed from the other.

RabbitMQ has streams: messages are kept, like a log.

Kafka has share groups: several workers share one partition, like a queue.

So on paper, each does both.

Let's see how it works in practice, with four real cases.

### Slide 9 — 20 workers, 4 partitions

First case: I need more workers.

I have 200 jobs. I start 20 PHP workers on each broker. On Kafka, they're one consumer group, and the topic has 4 partitions.

Same jobs, same workers. Which one finishes first?

### Slide 10 — 4 busy, 16 idle

RabbitMQ: half a second. Kafka: two and a half.

Kafka isn't slow. Only 4 workers got work. One partition goes to one worker.

What would you change?

20 partitions. Now Kafka takes half a second too.

RabbitMQ hands out jobs. Kafka hands out partitions.

### Slide 11 — Need more workers?

On RabbitMQ, I add workers, or remove them. Any time, by myself.

On Kafka, I add partitions. That's a topic change, often for ops.

It only goes up: I tried going back down, Kafka refused.

And keys move to new partitions, so order per key can break.

So RabbitMQ: add workers. Kafka: plan partitions up front.

### Slide 12 — One slow job

Second case: one job is slow. 10 jobs, 2 workers. Job 3 takes 8 seconds, the rest are fast.

On RabbitMQ, worker A is stuck on job 3. Worker B takes all the rest. Only job 3 is late, but the order is lost.

On Kafka, jobs 5, 7 and 9 are in job 3's partition, so they wait behind it. Worker B finishes its partition and sits idle. But the order is kept.

Keep the order, and you wait. Skip the wait, and you lose the order.

### Slide 13 — A job fails

Third case: job 3 fails every time.

First, the worker crashes.

RabbitMQ counts the failures, then moves the job to a dead-letter queue.

Kafka goes back to the same offset, job 3 again. It crashes forever, and the jobs behind it wait.

So I skip it.

On RabbitMQ, it's parked in the dead-letter queue, with the reason.

On Kafka, I commit past it. It's still in the log, but nothing says it failed.

RabbitMQ remembers the failure. Kafka only remembers a position. On Kafka, I build retry topics and a dead-letter queue myself.

### Slide 14 — Replay since 10:00

Last case: a bug shipped yesterday at 10:00. I fix it, and need to reprocess everything since then.

On a RabbitMQ queue, those jobs are gone. Acked means deleted.

A RabbitMQ stream can replay from 10:00. But from PHP, I store the offset myself.

On Kafka, nothing was deleted, and the broker keeps the offset. I move it back to 10:00 and run again.

A queue forgets. A log lets you go back. Kafka wins this one.

### Slide 15 — The details are on GitHub

Everything I skipped is in the repo: ten demos, each on both brokers, with notes in English and Vietnamese.

AI helped me ask better questions. Running it myself told me what to believe.

Thank you. Do you have any questions or feedback?
