# Chia sẻ: học công nghệ mới cùng AI, case study RabbitMQ vs Kafka

> **Thông điệp:** AI biến việc học từ "tự mò theo docs" thành "học với một giáo viên riêng". Nhưng chạy thật mới là sự thật.

**Trạng thái:** nháp. Dàn ý giả định buổi 45 phút cho dev PHP như [proposal](03-topic-proposal.md); xem [Cần chốt](#cần-chốt).

## Dàn ý

| Phần | Nội dung | Thời lượng |
|---|---|---|
| 1 | Việc học: trước và sau AI | ~12 phút |
| 2 | Ứng dụng: học RabbitMQ vs Kafka | ~25 phút |
| Kết | Mẹo học cùng AI | ~5 phút |
| Q&A | | còn lại |

---

## Phần 1: việc học, trước và sau AI

### Trước AI

- Đọc docs: dài, khô, khó biết bắt đầu từ đâu.
- Nên sinh ra tutorial: làm theo được, nhưng nhiều khi làm mà không hiểu.
- Sai hoặc thiếu một bước (version, config, môi trường) là bế tắc, mất cả buổi tìm trên Google / StackOverflow.

### Sau AI

- Hỏi AI cái nhìn tổng quan trước, rồi đọc từng phần.
- Thực hành cùng AI: tắc ở đâu hỏi ngay, AI đọc được log, lỗi, code của mình.
- AI như một giáo viên riêng: thiết kế bài giảng theo cách mình học và tiếp cận.

### Chuyện thật: AI đổi cách dạy theo mình

| Mình gặp / nói | AI điều chỉnh |
|---|---|
| 20/10: chạy demo 03 theo README mà "không hiểu gì" (tham số `5 3`, mode `reject` không giải thích) | mọi lệnh có chú thích: làm gì, từng tham số nghĩa là gì, chạy ở terminal nào |
| 20/10: học bằng tiếng Việt, docs bằng tiếng Anh | mỗi bài có notes 2 phần EN + VN |
| 27/10: quên bài cũ giữa các buổi | ôn nhanh phần cũ trước khi học tiếp |
| 16/11: "Act 2 này để làm gì? Nêu ý nghĩa trước" | mỗi phần: mục đích + cách làm trên prod trước, lệnh sau |
| 16/11: "trên prod không ai gõ CLI bằng tay" | trả lời theo hướng code, pipeline, UI có phân quyền |
| 30/11: "ví dụ đi" | ví dụ pricing service, hiểu ngay compaction để làm gì |

AI **ghi nhớ** các điều chỉnh này qua nhiều buổi, không phải nhắc lại.

### Quy trình thật, không chỉ "hỏi AI"

1. **Research** (04/10, 1 ngày): 9 file về tin tức, benchmark, case study, PHP client, myth. Có cả phần soi thiên vị của trang so sánh do chính RabbitMQ viết.
2. **Proposal**: 5 ý chính, khung 16 slide.
3. **10 demo** (xong 10/10): mỗi demo chứng minh 1 nhận định, chạy trên cả 2 broker, bằng PHP.
4. **Học từng demo** (20/10 → 30/11): notes EN + VN sau mỗi bài.
5. **Tổng hợp**: bảng so sánh + chọn demo lên sân khấu ([99-final](../demo/99-final/README.md)).

Khoảng 2 tháng, 70 commit.

### Mặt trái: dùng AI thế nào cho đúng

- **AI tự tin cả khi sai.** Proposal do AI viết; chạy demo thì **6 nhận định sai** ([99-final §4](../demo/99-final/README.md#4-what-the-demos-proved-wrong-in-the-proposal)). Ví dụ:
  - `x-match: all` bỏ qua header `x-`, nên cả 2 DLQ nhận hết.
  - `x-delivery-limit=3` nghĩa là 4 lần giao, không phải 3.
  - Bài học: AI cho tốc độ, chạy thật mới là sự thật.
- **Bẫy "đọc kết quả thay vì tự chạy":** hiểu nhanh, nhưng cũng quên nhanh.
- **Chuyện vui:** một commit message do AI sinh vẫn nằm trong git log: *"No diff provided. Please provide the code differences (diff) so I can generate an appropriate commit message for you."*

---

## Phần 2: ứng dụng, học RabbitMQ vs Kafka

Không đi vào chi tiết. Mỗi điểm: kết quả nổi bật + AI đã giúp ở đâu.

**Thông điệp kỹ thuật:** hai bên đã hội tụ về streaming. Khác biệt thật là **broker biết bao nhiêu về từng message**; với PHP, thêm **độ trưởng thành của client và mô hình process**.

### 1. Thêm worker mà không nhanh hơn (demo 02)

- 20 worker PHP, 200 job × 50 ms: RabbitMQ **0,52 s**, cả 20 đều bận; Kafka **2,59 s**, **16 worker ngồi chơi** vì topic chỉ có 4 partition.
- AI giúp: dựng bench chạy được trên cả 2 broker; phát hiện image `php:8.4-cli` có librdkafka 2.8.0, quá cũ cho consumer group kiểu mới (KIP-848, cần ≥ 2.12).

### 2. 61.000 message đã ack biến mất (demo 10)

- Kafka `acks=1`, follower chậm 3 s, kill leader: **LOST 61.104, producer báo 0 lỗi**.
- `acks=all` + `min.insync.replicas=2`: LOST 0. RabbitMQ quorum queue: LOST 0 ở mọi kịch bản.
- AI giúp: thiết kế kịch bản "đóng băng follower". Kill leader bình thường thì 5/5 lần không mất gì; không có kịch bản này thì không thấy được lỗi.

### 3. Phụ thuộc client, không chỉ broker ([99-final §5](../demo/99-final/README.md#5-it-depends-on-the-client-not-only-the-broker))

- 11 giới hạn đến từ client PHP chứ không phải broker. Ví dụ:
  - RabbitMQ stream lưu được offset trên broker, nhưng PHP chỉ nói AMQP 0-9-1 nên app phải tự lưu.
  - Share group (queue thật của Kafka) không có binding PHP.
  - php-amqplib không tự reconnect khi node chết.
- Phát hiện trong lúc học (demo 07), rồi gom lại qua từng bài. Chưa thấy bài so sánh nào nói tới.
- Nối về phần 1: hỏi đúng câu ("cái này do broker hay do client?") quan trọng hơn biết đáp án.

### Dự phòng (nếu còn giờ / Q&A)

- **03 retry + DLQ:** RabbitMQ 5 argument của queue, Kafka ~95 dòng code + 3 topic.
- **09 compaction:** chỗ Kafka thắng thật, giữ cho phần so sánh công bằng.

---

## Kết: mẹo học cùng AI

1. Hỏi tổng quan trước, chi tiết sau.
2. Hỏi "để làm gì" trước "làm thế nào".
3. Bắt AI dựng bài thực hành chạy được, mỗi bài chứng minh một ý.
4. Kiểm chứng bằng chạy thật, đừng tin câu trả lời chỉ vì nó tự tin.
5. Để AI ghi notes và nhớ cách mình học.

## Cần chốt

- [ ] Thời lượng + khán giả: dàn ý trên giả định 45 phút cho dev PHP
- [ ] Demo live (02, 03) hay chỉ slide / video
- [ ] Quay video demo 10 (chưa quay)
