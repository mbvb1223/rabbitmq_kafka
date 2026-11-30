# Demo 10: conclusions / kết luận

[English](#english) · [Tiếng Việt](#tiếng-việt)

## English

**One sentence:** "acknowledged" is a promise about where the data is. Kafka lets each producer pick it (`acks=1` can lose acked data with no error; `acks=all` + `min.insync.replicas=2` loses nothing), a quorum queue has one promise (a majority wrote and fsynced it). Configured right, neither lost a message; Kafka's defaults are what bite.

Not run or walked through act by act: summarized from the README's recorded runs to close the series. Re-read the README before using it on stage.

| | Kafka `acks=1` | Kafka `acks=all`, `min.insync=2` | RabbitMQ quorum queue + confirms |
|---|---|---|---|
| Ack means | the leader has it | every ISR member (≥ 2) has it | a majority wrote + fsynced it |
| Leader killed, followers current | LOST 0 | LOST 0 | LOST 0 |
| Leader killed, followers 3 s behind | **LOST 61,104, 0 errors reported** | LOST 0, acks pause | LOST 0, confirms pause |
| Failover pause (`docker kill`) | ~10 s | ~10 s | ~1 s |
| 2 of 3 down | still acked by the leader alone | refused (`NOT_ENOUGH_REPLICAS`), PHP sees only `Message timed out` | confirms wait, no publish timeout |
| Default that bites | you must choose it (librdkafka defaults to `acks=all`) | `min.insync.replicas` defaults to 1 | classic queues live on one node; confirms are opt-in |

### Remember

- **`acks=1` fails silently:** the leader acks before the followers copy. Kill it while they lag (GC pause, network blip) and that tail is gone; the producer saw 0 failures. Without the 3 s stall a laptop lost nothing in 5 of 5 runs: never promise loss on stage without `kill-leader ... 3`.
- **Safe Kafka = `acks=all` + idempotent producer + RF 3 + `min.insync.replicas=2`** (topic config in IaC). The default `min.insync.replicas=1` makes `acks=all` mean one copy.
- **Durability is bought with availability on both sides:** with 2 of 3 down, nothing is written. Kafka refuses with `NOT_ENOUGH_REPLICAS`; RabbitMQ confirms just wait.
- **"Not confirmed" ≠ "not stored":** 333 messages were stored but never confirmed when the publisher's node died. Resending creates duplicates, so consumers must be idempotent (demo 03).
- **RabbitMQ failed over in ~1 s, Kafka in ~10 s** (`broker.session.timeout.ms`, lowerable). That's for `docker kill`; a powered-off node needs timeouts on both sides.
- **Always declare `x-queue-type: quorum`:** a classic queue lives on one node; with it down, publishes are nacked and even a declare times out.
- **Publisher confirms are opt-in** (`confirm_select`); without them RabbitMQ is `acks=0`.
- **What Docker can't show:** Kafka doesn't fsync per message by default (`log.flush.interval.messages` = max), a quorum queue fsyncs before confirming. That only matters when replicas lose power together. Vanlightly's counterpoint: replication across failure domains makes skipping fsync safe; KIP-966 (`Elr`) narrows the gap. The honest line: agree for separate AZs, then ask what shares a rack, a PDU or a zone.
- **Client limits** ([99-final §5](../99-final/README.md#5-it-depends-on-the-client-not-only-the-broker)): php-amqplib doesn't reconnect, so the publisher died with its node while librdkafka failed over by itself; librdkafka hides `NOT_ENOUGH_REPLICAS` behind a timeout (300 s default) where Java logs a WARN.
- **On stage:** pre-recorded, Q&A pocket for "is RabbitMQ really safer?": a tie when configured; Kafka's defaults bite.

## Tiếng Việt

**Một câu:** "acknowledged" là lời hứa dữ liệu đang nằm ở đâu. Kafka để từng producer tự chọn (`acks=1` có thể mất dữ liệu đã ack mà không báo lỗi; `acks=all` + `min.insync.replicas=2` không mất gì), quorum queue chỉ có một lời hứa (đa số đã ghi và fsync). Cấu hình đúng thì cả hai không mất message nào; cái gây hại là mặc định của Kafka.

Không chạy, cũng không đi qua từng act: tóm tắt từ các lần chạy ghi trong README để khép lại loạt bài. Đọc lại README trước khi dùng trên sân khấu.

| | Kafka `acks=1` | Kafka `acks=all`, `min.insync=2` | RabbitMQ quorum queue + confirms |
|---|---|---|---|
| Ack nghĩa là | leader đã có | mọi thành viên ISR (≥ 2) đã có | đa số đã ghi + fsync |
| Kill leader, follower theo kịp | LOST 0 | LOST 0 | LOST 0 |
| Kill leader, follower chậm 3 s | **LOST 61.104, không báo lỗi nào** | LOST 0, ack tạm dừng | LOST 0, confirm tạm dừng |
| Thời gian failover (`docker kill`) | ~10 s | ~10 s | ~1 s |
| 2/3 node chết | leader một mình vẫn ack | bị từ chối (`NOT_ENOUGH_REPLICAS`), PHP chỉ thấy `Message timed out` | confirm chờ, không có timeout khi publish |
| Mặc định gây hại | phải tự chọn (librdkafka mặc định `acks=all`) | `min.insync.replicas` mặc định 1 | classic queue nằm trên 1 node; confirm phải tự bật |

### Ghi nhớ

- **`acks=1` mất âm thầm:** leader ack trước khi follower chép xong. Kill leader lúc follower đang chậm (GC pause, mạng chập chờn) là mất phần đuôi đó; producer báo 0 lỗi. Không đóng băng follower 3 s thì laptop chạy 5/5 lần đều không mất gì: lên sân khấu đừng hứa sẽ mất nếu không dùng `kill-leader ... 3`.
- **Kafka an toàn = `acks=all` + idempotent producer + RF 3 + `min.insync.replicas=2`** (config topic trong IaC). Mặc định `min.insync.replicas=1` khiến `acks=all` chỉ còn nghĩa là một bản.
- **Cả hai bên đều đổi availability lấy durability:** 2/3 node chết thì không ghi được gì. Kafka từ chối bằng `NOT_ENOUGH_REPLICAS`; RabbitMQ thì confirm cứ chờ.
- **"Chưa confirm" ≠ "chưa lưu":** 333 message đã được lưu nhưng không bao giờ được confirm khi node của publisher chết. Gửi lại sẽ tạo bản trùng, nên consumer phải idempotent (demo 03).
- **RabbitMQ failover ~1 s, Kafka ~10 s** (`broker.session.timeout.ms`, hạ được). Đó là với `docker kill`; node bị mất điện thì cả hai đều phải chờ timeout.
- **Luôn khai báo `x-queue-type: quorum`:** classic queue nằm trên 1 node; node đó chết thì publish bị nack, declare cũng timeout.
- **Publisher confirm phải tự bật** (`confirm_select`); không bật thì RabbitMQ tương đương `acks=0`.
- **Docker không cho thấy được:** Kafka mặc định không fsync từng message (`log.flush.interval.messages` = max), quorum queue fsync rồi mới confirm. Khác biệt này chỉ lộ ra khi các replica cùng mất điện. Phản biện của Vanlightly: replicate qua nhiều failure domain thì bỏ fsync vẫn an toàn; KIP-966 (`Elr`) thu hẹp khoảng hở. Câu trả lời trung thực: đồng ý nếu khác AZ, rồi hỏi lại cái gì dùng chung rack, PDU hay zone.
- **Giới hạn client** ([99-final §5](../99-final/README.md#5-it-depends-on-the-client-not-only-the-broker)): php-amqplib không tự reconnect, nên publisher chết theo node của nó, còn librdkafka tự failover; librdkafka giấu `NOT_ENOUGH_REPLICAS` sau một timeout (mặc định 300 s), còn Java log WARN.
- **Trên sân khấu:** quay sẵn, để dành cho Q&A "RabbitMQ có thật sự an toàn hơn?": hoà nếu cấu hình đúng; mặc định của Kafka mới là cái gây hại.
