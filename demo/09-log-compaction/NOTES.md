# Demo 09: conclusions / kết luận

[English](#english) · [Tiếng Việt](#tiếng-việt)

## English

**One sentence:** a compacted Kafka topic keeps the latest value per key forever, so a service can rebuild its state from the broker on boot; RabbitMQ has nothing like it, a stream keeps every version until retention.

Results are from the runs recorded in the README; this session walked through them without re-running.

| | RabbitMQ stream | Kafka compacted topic |
|---|---|---|
| 7 updates to 3 keys | 7 messages, offsets 0-6, forever | 7 records, then 4 after the cleaner: `4 offsets compacted away` |
| Key | none: the routing key only routes, our `key` header is never read | the record key |
| Delete a key | no concept: an empty body is just a message | tombstone (`null`), dropped on a later pass after `delete.retention.ms` |
| Rebuild state on boot | replay every version, cost grows with updates | replay the topic, cost grows with keys (`user-1 v3`, `user-2 v2`) |
| Offsets after cleanup | unchanged | unchanged, with gaps |

### Remember

- **The one feature in the series RabbitMQ doesn't have.** Plugins don't close the gap: `recent_history_exchange` keeps the last N of an exchange, `lvc-exchange` needs Mnesia and can't run on 4.3 (Khepri-only).
- **Example:** a pricing service publishes `product-42 → 199000` to `product.prices` on every change, `null` when a product is removed. Checkout reads it from 0 on boot and has all 50k prices in seconds, keeps working if pricing is down, and a new service needs no API to bootstrap. At 100 changes per product per day, a year is ~50k records compacted vs ~1.8 billion in a stream.
- **Compaction is eventual.** The active segment is never cleaned; a segment rolls only when a record arrives after `segment.ms` (7 days by default), then the cleaner runs within `log.cleaner.backoff.ms` (15 s). Consumers must be last-write-wins: they can still see old versions. On prod, bound the delay with `max.compaction.lag.ms`, not a tiny `segment.ms`.
- **Tombstones stay on purpose:** the first pass keeps them so lagging consumers still see the delete; a later pass, at least `delete.retention.ms` after, drops them. That later pass needs new data to roll another segment: without a tick the tombstone stayed 60 s+.
- **On prod, `delete.retention.ms` must exceed** the longest a consumer can lag and the longest rebuild, or a missed delete brings the key back. For GDPR erasure, bound it with `max.compaction.lag.ms`.
- **Rebuild pattern:** `assign()` at the beginning, read to EOF, `null` = delete, never commit. Mark the service ready only after EOF.
- **Don't add partitions to a compacted topic:** a key moves partition and its old value comes back on rebuild.
- **`__consumer_offsets` is compacted:** Kafka's own committed offsets (demo 07) use this.
- **PHP fit:** PHP-FPM keeps no state between requests, so the in-memory rebuild suits long-running workers, or rebuild into Redis / APCu. Kafka Streams (KTable, state stores) is Java-only; PHP hand-rolls the map ([99-final §5](../99-final/README.md#5-it-depends-on-the-client-not-only-the-broker)). In a PHP + RabbitMQ shop a shared DB table or Redis hash + a `price.changed` event usually does the job, until many teams can't read each other's DBs.

## Tiếng Việt

**Một câu:** topic compacted của Kafka giữ giá trị mới nhất cho mỗi key mãi mãi, nên service có thể dựng lại state từ broker khi khởi động; RabbitMQ không có gì tương đương, stream giữ mọi phiên bản cho tới khi hết retention.

Kết quả lấy từ các lần chạy ghi trong README; buổi học này đi qua kết quả, không chạy lại.

| | RabbitMQ stream | Kafka compacted topic |
|---|---|---|
| 7 cập nhật cho 3 key | 7 message, offset 0-6, mãi mãi | 7 record, sau khi cleaner chạy còn 4: `4 offsets compacted away` |
| Key | không có: routing key chỉ để định tuyến, header `key` của mình broker không đọc | key của record |
| Xoá một key | không có khái niệm: body rỗng chỉ là một message | tombstone (`null`), bị bỏ ở lần dọn sau, sau `delete.retention.ms` |
| Dựng lại state khi khởi động | replay mọi phiên bản, chi phí tăng theo số cập nhật | replay topic, chi phí tăng theo số key (`user-1 v3`, `user-2 v2`) |
| Offset sau khi dọn | giữ nguyên | giữ nguyên, có chỗ nhảy cóc |

### Ghi nhớ

- **Tính năng duy nhất trong loạt demo mà RabbitMQ không có.** Plugin không lấp được: `recent_history_exchange` giữ N message cuối của cả exchange, `lvc-exchange` cần Mnesia nên không chạy trên 4.3 (chỉ Khepri).
- **Ví dụ:** pricing service publish `product-42 → 199000` vào `product.prices` mỗi lần đổi giá, `null` khi gỡ sản phẩm. Checkout đọc từ 0 lúc khởi động, có đủ 50k giá trong vài giây, pricing sập vẫn bán được, service mới không cần gọi API để lấy dữ liệu ban đầu. Mỗi sản phẩm đổi giá 100 lần/ngày thì sau 1 năm: compacted ~50k record, stream ~1,8 tỷ message.
- **Compaction là eventual.** Segment đang ghi không bao giờ được dọn; segment chỉ đóng khi có record mới đến sau `segment.ms` (mặc định 7 ngày), rồi cleaner chạy trong vòng `log.cleaner.backoff.ms` (15 s). Consumer phải last-write-wins vì vẫn có thể đọc thấy bản cũ. Trên prod, giới hạn độ trễ bằng `max.compaction.lag.ms`, đừng hạ `segment.ms` xuống quá nhỏ.
- **Tombstone được giữ lại có chủ đích:** lần dọn đầu giữ nó để consumer chậm vẫn thấy lệnh xoá; lần dọn sau, cách ít nhất `delete.retention.ms`, mới bỏ. Lần dọn sau cần dữ liệu mới để đóng thêm segment: không tick thì tombstone còn hơn 60 s.
- **Trên prod `delete.retention.ms` phải lớn hơn** thời gian consumer có thể bị chậm và thời gian một lần rebuild, nếu không consumer lỡ lệnh xoá và key sống lại. Xoá theo GDPR thì giới hạn bằng `max.compaction.lag.ms`.
- **Cách rebuild:** `assign()` từ đầu, đọc tới EOF, `null` = xoá, không commit. Chỉ báo service sẵn sàng sau khi tới EOF.
- **Không tăng partition của topic compacted:** key chuyển partition, bản cũ sống lại khi rebuild.
- **`__consumer_offsets` là topic compacted:** offset đã commit của chính Kafka (demo 07) được lưu bằng cơ chế này.
- **Với PHP:** PHP-FPM không giữ state giữa các request, nên rebuild vào bộ nhớ chỉ hợp với worker chạy lâu, hoặc rebuild vào Redis / APCu. Kafka Streams (KTable, state store) chỉ có cho Java; PHP phải tự viết map ([99-final §5](../99-final/README.md#5-it-depends-on-the-client-not-only-the-broker)). Trong hệ PHP + RabbitMQ, một bảng DB hoặc Redis hash dùng chung + event `price.changed` thường là đủ, cho tới khi nhiều team không được đọc DB của nhau.
