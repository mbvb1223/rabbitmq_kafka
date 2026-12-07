# RabbitMQ vs Kafka — technical sharing session prep

| File | What's in it |
|---|---|
| [01-source-summary.md](01-source-summary.md) | Full structured breakdown of <https://www.rabbitmq.com/docs/compare/kafka> — every section, table, and technical claim |
| [02-related-research.md](02-related-research.md) | Bias audit of that page, independently verified facts, the benchmark caveats, and the **PHP ecosystem angle** (php-amqplib vs php-rdkafka, no official PHP stream client, the parallelism ceiling) |
| [03-topic-proposal.md](03-topic-proposal.md) | Original RabbitMQ vs Kafka proposal: title, 5 main points, 2 PHP demos, 16-slide skeleton, takeaway slide, Q&A risks, open questions |
| [04-talk-ai-learning.md](04-talk-ai-learning.md) | English talk: **Learning with AI — From Answers to Experiments**. Two parts: how learning changed before AI vs now, then RabbitMQ vs Kafka, both scripted; HTML deck in `slides/` (live: <https://mbvb1223.github.io/rabbitmq_kafka/>), live-demo commands, evidence, and rehearsal checklist. |
| [news/](news/README.md) | Research pack (Oct 2026): 9 files — comparison posts, news, benchmarks, share groups vs streams, case studies, PHP clients, Q&A/myths. **Start with its README** — demo fixes + corrections to 02/03 |
| [../demo/](../demo/README.md) | **Hands-on demos 01-10**, each one claim on both brokers, verified on 4.3.6 / 4.3.1; [99-final](../demo/99-final/README.md) = comparison matrix + stage picks |

**Status:** talk scripted in 04, 15-slide deck live on GitHub Pages; timings unconfirmed until a timed rehearsal. Versions pinned to Kafka 4.3 / RabbitMQ 4.3.

**Headline:** the "Kafka = streaming, RabbitMQ = queueing" rule has been eroding since RabbitMQ shipped streams in 3.9 (2021), and died in Feb 2026 when Kafka 4.2 took share groups (KIP-932) GA. The remaining difference is *how much the broker knows about each message*, plus, for a PHP shop, client maturity and the process model.
