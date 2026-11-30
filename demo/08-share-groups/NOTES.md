# Demo 08: conclusions / kết luận

[English](#english) · [Tiếng Việt](#tiếng-việt)

## English

**One sentence:** a Kafka share group is a real queue on top of the log: many consumers on one partition, a per-record ack and a delivery limit. But the poison job is archived silently with no DLQ, the lock is a 30 s timer, ack deletes nothing, and PHP can't use it.

Results are from the runs recorded in the README; this session walked through them without re-running.

| | RabbitMQ quorum queue | Kafka share group (4.2+) |
|---|---|---|
| 3 workers, 1 partition/queue | all 3 busy | all 3 busy, each assigned `share.jobs:0` (a consumer group leaves 2 idle) |
| Poison job | 6 deliveries (`x-delivery-limit` 5 = 5 returns), then `share.dead` with `x-death` reason + source queue | 5 deliveries (`--release`), then archived: no DLQ, `LAG 0` |
| Give up at once | `reject(requeue: false)` → DLX | `--reject` → archived after `Delivery:1` |
| Frozen worker | job held until the connection dies or `consumer_timeout` (30 min); php-amqplib heartbeat is off | job back after the 30 s lock as `Delivery:2`, the rest keep flowing |
| Crashed worker | job back at once (`kill -9` → `(delivery 2)`) | still waits for the lock |
| Redelivery is driven by | the connection | time |
| After ack | message gone | record stays until retention (`share.jobs:0:0` … `:23`) |
| Ordering | none with competing consumers | none, even within the partition |
| PHP | php-amqplib | none |

### Remember

- **Share groups remove the partition ceiling from demo 02**, up to `group.share.max.size` (200). The price is ordering.
- **The share group keeps its own state.** It started from offset 0 and re-read the consumer group's jobs: commits and acks delete nothing.
- **Use `reject`, not `nack`, in RabbitMQ 4.3:** `nack` doesn't count toward `x-delivery-limit`, so a poison job loops forever.
- **Limits count differently:** RabbitMQ 5 = 6 deliveries; Kafka 5 = 5. Kafka counts every acquisition, including lock expiries, so a job that always outlives the lock gets archived.
- **Kafka's archived poison job is invisible:** lag says 0, nothing records which offset or why. On prod, build the DLQ yourself: read `deliveryCount()`, produce to `jobs.dlq` with a reason header, then reject; alert on the app's reject metric, not lag. KIP-1191 (Kafka 4.4, unreleased) adds a DLQ.
- **Head-of-line blocking is reduced, not gone:** a stuck record pins the 2000-record in-flight window (`share.partition.max.record.locks`) until its lock expires (up to 5 × 30 s).
- **The 30 s lock is dangerous for long PHP jobs:** a job longer than the lock runs twice. Set `share.record.lock.duration.ms` above p99 job time (broker cap 60 s by default, up to 1 h), keep jobs idempotent. RENEW ("still working") exists in Java, not in librdkafka.
- **RabbitMQ's frozen-worker problem is a client default:** php-amqplib's `heartbeat: 0`. Turning heartbeats on has its own trap: a single-threaded PHP worker in a long job misses heartbeats, loses its connection, and the job is redelivered while still running. Prod: timeouts inside the job, a `consumer-timeout` policy, an alert on stuck Unacked.
- **Ack ≠ delete in Kafka:** plan storage by `retention.ms`, and keep PII out of job payloads (send IDs).
- **Why a PHP shop can't adopt share groups today:** php-rdkafka has no binding (#616); librdkafka's share consumer is Preview since 2.15.0 (our image: 2.14.1); even then no RENEW and no DLQ. For PHP job queues, RabbitMQ stays the answer. Both client limits are in [99-final §5](../99-final/README.md#5-it-depends-on-the-client-not-only-the-broker).

## Tiếng Việt

**Một câu:** share group của Kafka là một queue thật chạy trên nền log: nhiều consumer đọc cùng một partition, ack từng record và có giới hạn số lần giao. Nhưng job độc bị archive âm thầm, không có DLQ, lock chỉ là bộ đếm 30 s, ack không xoá gì, và PHP chưa dùng được.

Kết quả lấy từ các lần chạy ghi trong README; buổi học này đi qua kết quả, không chạy lại.

| | RabbitMQ quorum queue | Kafka share group (4.2+) |
|---|---|---|
| 3 worker, 1 partition/queue | cả 3 đều có việc | cả 3 đều có việc, đều được giao `share.jobs:0` (consumer group thì 2 worker ngồi chơi) |
| Job độc | 6 lần giao (`x-delivery-limit` 5 = 5 lần trả lại), rồi vào `share.dead` kèm `x-death` ghi lý do + queue gốc | 5 lần giao (`--release`), rồi bị archive: không DLQ, `LAG 0` |
| Bỏ ngay | `reject(requeue: false)` → DLX | `--reject` → archive sau `Delivery:1` |
| Worker treo | job bị giữ tới khi mất connection hoặc hết `consumer_timeout` (30 phút); php-amqplib tắt heartbeat | job quay lại sau lock 30 s với `Delivery:2`, job khác vẫn chạy |
| Worker chết | job quay lại ngay (`kill -9` → `(delivery 2)`) | vẫn đợi hết lock |
| Giao lại dựa vào | connection | thời gian |
| Sau khi ack | message bị xoá | record còn tới khi hết retention (`share.jobs:0:0` … `:23`) |
| Thứ tự | không có khi nhiều consumer tranh nhau | không có, kể cả trong một partition |
| PHP | php-amqplib | không có |

### Ghi nhớ

- **Share group xoá giới hạn số partition của demo 02**, tối đa `group.share.max.size` (200). Cái giá là mất thứ tự.
- **Share group giữ trạng thái riêng.** Nó bắt đầu từ offset 0 và đọc lại các job của consumer group: commit và ack không xoá gì.
- **RabbitMQ 4.3 phải dùng `reject`, không dùng `nack`:** `nack` không tính vào `x-delivery-limit`, job độc sẽ lặp mãi.
- **Hai bên đếm giới hạn khác nhau:** RabbitMQ 5 = 6 lần giao; Kafka 5 = 5 lần. Kafka đếm mọi lần cấp record, kể cả khi lock hết hạn, nên job luôn chạy lâu hơn lock sẽ bị archive.
- **Job độc bị archive trong Kafka là vô hình:** lag báo 0, không có gì ghi lại offset nào hay vì sao. Trên prod phải tự làm DLQ: đọc `deliveryCount()`, produce sang `jobs.dlq` kèm header lý do, rồi mới reject; alert theo metric reject của app, không theo lag. KIP-1191 (Kafka 4.4, chưa phát hành) mới thêm DLQ.
- **Head-of-line blocking giảm chứ chưa hết:** một record kẹt ghim cửa sổ 2000 record đang xử lý (`share.partition.max.record.locks`) cho tới khi lock của nó hết hạn (tối đa 5 × 30 s).
- **Lock 30 s nguy hiểm với job PHP chạy lâu:** job dài hơn lock sẽ chạy 2 lần. Đặt `share.record.lock.duration.ms` lớn hơn p99 thời gian job (broker mặc định chặn ở 60 s, nâng được tới 1 giờ), job phải idempotent. RENEW ("đang làm") có trong Java, librdkafka không có.
- **Chuyện worker treo bên RabbitMQ là do mặc định của client:** php-amqplib để `heartbeat: 0`. Bật heartbeat cũng có bẫy: worker PHP đơn luồng đang chạy job dài sẽ lỡ heartbeat, mất connection, và job bị giao lại trong khi vẫn đang chạy. Prod: timeout ngay trong job, policy `consumer-timeout`, alert khi Unacked đứng yên.
- **Trong Kafka ack ≠ xoá:** tính dung lượng theo `retention.ms`, không đưa PII vào payload (chỉ gửi ID).
- **Vì sao team PHP chưa dùng được share group:** php-rdkafka không có binding (#616); share consumer của librdkafka mới là Preview từ 2.15.0 (image của mình: 2.14.1); kể cả có thì cũng không có RENEW và DLQ. Với job queue trong hệ PHP, RabbitMQ vẫn là lựa chọn. Cả hai giới hạn client nằm ở [99-final §5](../99-final/README.md#5-it-depends-on-the-client-not-only-the-broker).
