# Learning with AI: From Answers to Experiments

An English technical sharing talk, using RabbitMQ and Kafka as a learning case study.

**Format:** seven slides, two short prerecorded clips, approximately 14 minutes of presentation plus 3 minutes of Q&A. Audience: developers; no detailed broker knowledge required.

**Main idea:** AI helps build explanations and experiments. Predicting, running, and explaining the result helps turn them into understanding.

**Status:** proposed narration and recording plan. The video clips have not been created or embedded. The timings are rehearsal targets, not measured delivery times. Verify the first-person details before presenting; the script does not imply that every demo in this repository was personally run.

**Slide deck:** [open the offline HTML deck](slides/04-talk-ai-learning.html) in a browser, or use the [PDF handout](slides/04-talk-ai-learning.pdf). Use arrow keys or Space to navigate, **N** for notes, **F** for fullscreen, and **P** to print or save as PDF. **V** opens the video dialog: clip A on slide 3, clip B on slide 4, and a replay of clip B on slide 5. It does not start playback automatically. The slides already show the documented results; the video dialog says no clip is selected until you choose a local file.

**Before presenting:** on slide 3, press **V**, select **Choose local video**, select clip A, and click **Play**. Repeat on slide 4 for clip B. During the talk, press **V** and then **Play** at the stage cues below. The selected files stay on your computer and must be selected again if you reload or reopen the deck.

## Run of show

| Slide | Title | Time | Cumulative | What the audience should remember |
|---|---|---:|---:|---|
| 1 | Learning with AI / From Answers to Experiments | 1.5 min | 0:00–1:30 | Having a working demo still leaves understanding to do. |
| 2 | How I changed the lesson | 2 min | 1:30–3:30 | Ask for purpose, familiar language, and a concrete example. |
| 3 | Twenty workers. Four partitions. | 1.5 min, including clip A | 3:30–5:00 | Make a prediction before seeing the answer. |
| 4 | Four workers got the work | 2 min, including clip B | 5:00–7:00 | In this consumer group, four partitions kept four workers busy. |
| 5 | Twenty partitions, twenty busy workers | 2 min | 7:00–9:00 | Changing the limiting condition changed the result. |
| 6 | One assumption the experiment corrected | 2 min | 9:00–11:00 | Check the assumptions in an AI-assisted explanation. |
| 7 | A learning loop I can reuse | 3 min | 11:00–14:00 | Take a small, repeatable learning routine home. |
| — | Q&A, keeping slide 7 visible | 3 min | 14:00–17:00 | Discuss the learning method or the demo's scope. |

On slide 3, ask for a prediction, play clip A, then advance to slide 4 to explain the result. On slide 4, ask what to change, play clip B, then advance to slide 5. This keeps each answer hidden until after the audience has made a prediction. Use separate clips so clip A cannot reveal the second answer early.

## Presenter script

The paragraphs below are proposed spoken English. Vietnamese stage cues are instructions for the presenter and are not spoken. Read the code setting on slide 6 as “delivery limit of three”; there is no need to pronounce every symbol.

### Slide 1 — Learning with AI / From Answers to Experiments

**On screen:** the title, with “A RabbitMQ and Kafka learning story” as a small subtitle.

**Stage cue:** Nói chậm ở hai câu đầu. Dừng một nhịp sau “understanding them”. Không mở bằng lịch sử AI hay danh sách tính năng của hai broker.

<!-- script-start -->
AI helped me build the demos. Understanding them was the next step.

I started this project because I wanted to understand RabbitMQ and Kafka in a way that mattered to my work with PHP. There were plenty of articles and comparison tables. I could read the features, but I still wanted to know what they meant when an application was actually running.

With AI, it became much easier to turn a question into code, commands, and a small example. The project grew into a set of ten demos.

Then I reached a familiar problem: I could follow the commands, but I could not always explain what they did or why the result mattered. A working example can make you feel that you understand something before you can explain it yourself.

Today I want to share how I changed that learning process. We will use one small experiment, make a prediction, and see what happens when we change one condition.
<!-- script-end -->

### Slide 2 — How I changed the lesson

**On screen:** “Purpose before commands” · “Examples from my work” · “Notes I can return to”. The notes example includes English and Vietnamese.

**Stage cue:** Đây là các cách diễn đạt lại nhu cầu học, không phải ảnh chụp hay trích nguyên văn cuộc trò chuyện. Kể một ví dụ rõ thay vì đọc ba bullet.

<!-- script-start -->
The first improvement came from explaining how I wanted to learn.

Sometimes the answer started with several commands. I needed the purpose first. What problem are we solving? What should I pay attention to? What would this look like in a real application?

For example, if a command publishes five jobs and makes job three fail, I want to know that before I run it. Then I know which job to follow and what the experiment is testing. The command becomes part of a story I can understand.

I also used English and Vietnamese notes. English helped me connect the explanation to the documentation. Vietnamese helped me check that I understood the idea in my own words.

And when an explanation was too abstract, I asked for a concrete example. A pricing service, for example, gave me a reason to care about keeping the latest value for each product.

AI was useful here because I could keep adjusting the lesson. But I still needed a way to check my understanding. That is where a prediction helped.
<!-- script-end -->

### Slide 3 — Twenty workers. Four partitions.

**On screen:** 20 workers, 4 Kafka partitions, 200 jobs, 50 ms per job. Do not show worker assignment, elapsed times, or the answer.

**Stage cue:** Đặt câu hỏi, dừng khoảng 5 giây. Cho phép trả lời bằng tay hoặc nói nhanh; không biến thành thảo luận. Vẫn ở slide 3, nhấn **V** rồi **Play** để phát clip A, khoảng 35–40 giây. Đóng hộp video rồi mới chuyển sang slide 4 để giải thích kết quả.

<!-- script-start -->
Here is the setup. We have two hundred independent jobs. Each job waits for fifty milliseconds, simulating time spent waiting for I/O.

We start twenty PHP workers. Each worker processes one job at a time. On Kafka, all the workers belong to one consumer group, and the topic has four partitions.

Before we look at the result: how many of those twenty workers do you expect to be busy?

Take a moment to choose your answer. Then watch the worker counts in the recording.
<!-- script-end -->

### Slide 4 — Four workers got the work

**On screen:** Kafka: 4 busy, 16 idle, approximately 2.59 s. RabbitMQ: 20 busy, approximately 0.52 s. Label the measurements “Recorded demo results”.

**Stage cue:** Clip A đã được phát ở slide 3. Giải thích kết quả trên slide 4, chỉ vào số worker có việc và không có việc. Sau câu hỏi cuối “What could we change…?”, dừng cho khán giả đoán. Vẫn ở slide 4, nhấn **V** rồi **Play** để phát clip B, khoảng 25–35 giây; sau đó đóng hộp video và chuyển sang slide 5. Thời gian clip B đã nằm trong 2 phút của slide 4.

<!-- script-start -->
Four Kafka workers got the work. Sixteen were idle.

The same workload took about two point six seconds on Kafka and about half a second on RabbitMQ in the recorded demo. On RabbitMQ, all twenty workers handled jobs.

The useful question is what caused that difference.

In this Kafka consumer group, a partition is assigned to one consumer at a time. With four partitions, only four of our sequential workers had work to do. Starting more processes did not create more partitions.

RabbitMQ handed individual jobs to the workers in this setup, with a prefetch limit configured.

These are small simulated jobs. The measurements start after the workers are ready, so the Kafka group startup time is excluded. We are observing work assignment in this experiment.

Now we have an explanation we can test. We already have twenty workers. What could we change to let more of them work?
<!-- script-end -->

### Slide 5 — Twenty partitions, twenty busy workers

**On screen:** Kafka, same 20 workers and workload, 20 partitions → 20 busy → approximately 0.52 s. Small note: “This experiment: one sequential consumer per worker, in one group.”

**Stage cue:** Clip B đã được phát trước khi chuyển sang slide 5. Bây giờ giải thích kết quả và bài học; chỉ nhấn **V** rồi **Play** để phát lại nếu cần. Không trình bày thêm prefetch trap ở đây. Giữ trọng tâm vào việc đổi một điều kiện và kiểm tra giải thích.

<!-- script-start -->
We increase the topic to twenty partitions and repeat the experiment.

Now all twenty workers are busy. The recorded time is about half a second, matching the RabbitMQ result in this small test.

The explanation made a prediction, and changing the condition produced the result we expected. That gave me something I could explain: the number of workers was only one part of the setup. The way work was assigned mattered too.

This applies to the consumer group and sequential worker model we are using here. Other processing models need their own explanation and experiment.

Adding partitions also deserves thought in a real application, especially when keys and ordering matter. That is a useful next question for a longer session.

For learning, this was the valuable part: AI helped create a test I could inspect. Predicting the result gave me a way to check whether I understood the explanation.
<!-- script-end -->

### Slide 6 — One assumption the experiment corrected

**On screen:** `x-delivery-limit = 3`; “Expected: 3 deliveries”; “Observed: 4 deliveries”; “1 initial delivery + 3 retries”. Label the case “RabbitMQ quorum queue, demo 03”.

**Stage cue:** Đây là một ví dụ ngắn từ demo khác, không mở video thứ ba. Nói rõ đó là giả định trong phần chuẩn bị cần sửa, không đánh đồng mọi điểm hiệu chỉnh với một lỗi AI độc lập.

<!-- script-start -->
There was another important part of learning with AI: checking the assumptions in the material we prepared.

Here is a small example from the retry demo. We configured a RabbitMQ quorum queue with a delivery limit of three. An early assumption was that this meant three deliveries in total.

The recorded demo showed four: the initial delivery, followed by three retries. The logs let us count each delivery and correct the explanation.

It is a small difference, but it matters when you are deciding how often a failing job should run. A clear sentence and a plausible configuration value are still things to check.

This changed the kind of follow-up question I wanted to ask. I wanted to know what the claim predicted, where the evidence would appear, and what result would tell us to change our explanation.

The project collected several corrected assumptions this way. For this talk, one example is enough. The habit I want to keep is to give an explanation a chance to fail a concrete test.
<!-- script-end -->

### Slide 7 — A learning loop I can reuse

**On screen:** Ask → Predict → Run → Explain. Keep the reusable prompt available in speaker notes or the shared Markdown. Leave this slide visible during Q&A.

**Stage cue:** Đọc bốn bước chậm, mỗi bước nối với ví dụ vừa xem. Dừng sau câu kết rồi mời câu hỏi. Nếu đang quá giờ, bỏ đoạn “There is also…” và đi thẳng tới prompt.

<!-- script-start -->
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
<!-- script-end -->

## Video recording plan

**Readiness:** clip A and clip B are planned, not recorded. The displayed numbers above come from the repository's recorded demo results. Actual new timings will vary. After recording, use the values visible in the new clips consistently in the slides and script, or explicitly identify the older figures as prior measurements. Never edit a log to match a target time.

**Total edited length:** 60–75 seconds across both clips. Record full runs first; cut waiting time for the presentation and label an edited wait if the cut could be mistaken for elapsed execution time. The benchmark's own time starts after worker readiness and excludes Kafka group settling.

| Clip | Target length | Sequence | Ending frame |
|---|---:|---|---|
| A — four partitions | 35–40 s | Show the workload caption and RabbitMQ's 20-worker result; show Kafka configured with 4 partitions and the 20-worker run; cut the group-settle wait; hold the final per-worker table. | Kafka: 4 busy / 16 idle; RabbitMQ: 20 busy. Keep each run's actual elapsed time visible. |
| B — twenty partitions | 25–35 s | Show the partition-change command and the topic now having 20 partitions; repeat the same 20-worker benchmark; cut settling; hold the final table. | Kafka: 20 busy. Keep the actual elapsed time visible. |

Use a large terminal font and crop unrelated terminal content. Keep the captions in English. Record without narration or background music so the presenter can explain the result at their own pace. Export a still of each ending frame as a playback fallback. Do not let clip A include the 20-partition result.

### Commands to record

These commands are taken from [demo 02](../demo/02-scale-consumers/README.md) and the [shared setup](../demo/README.md#one-time-setup). They are a preparation guide; none were executed while preparing this talk document. The reset deletes and recreates this demo's `scale.jobs` resources and clears its consumer-group state. Use the local demo environment.

**One-time setup — host terminal, repository root:**

```bash
docker compose up -d --build
docker compose exec php composer install
```

**Before recording clip A — host terminal, repository root:**

```bash
# Restore the demo to a clean queue and a Kafka topic with four partitions.
demo/02-scale-consumers/reset.sh

# Show the topic configuration for the recording.
demo/bin/kafka kafka-topics --describe --topic scale.jobs

# Open a shell in the PHP container; its working directory is /demo.
docker compose exec php sh
```

**Record clip A — inside that PHP container shell, `/demo`:**

```bash
# Twenty RabbitMQ workers; default prefetch is 10.
php 02-scale-consumers/rabbitmq/bench.php 20

# Twenty Kafka workers; the topic still has four partitions.
02-scale-consumers/kafka/run bench.php 20
```

Each benchmark publishes 200 jobs that call `usleep(50_000)` and reports jobs per worker, busy/idle counts, and wall time. The delay simulates waiting for I/O; this is not a CPU throughput benchmark. Wait for the complete final table before stopping the recording.

**Record clip B — second host terminal, repository root:**

```bash
# Change only the topic's partition count for the next run.
demo/bin/kafka kafka-topics --alter --topic scale.jobs --partitions 20

# Show the new count.
demo/bin/kafka kafka-topics --describe --topic scale.jobs
```

**Then return to the PHP container shell, `/demo`:**

```bash
# Same twenty workers and same workload; now twenty partitions.
02-scale-consumers/kafka/run bench.php 20
```

Do not reset between clips A and B. For another complete take, run `demo/02-scale-consumers/reset.sh` from the host first; this restores four partitions. If a run is interrupted, check for leftover consumer-group members before the next take using the troubleshooting instructions in [demo 02](../demo/02-scale-consumers/README.md#gotchas-hit-while-building-this).

## Scope and evidence for rehearsal

Keep the main delivery simple. Use this table to prepare accurate answers and check the slide footnotes.

| Statement used in the talk | Evidence | Scope to preserve |
|---|---|---|
| The learning material includes ten demos; commands sometimes needed more explanation. | The earlier talk draft recorded the demo-03 learning difficulty on 20 October and purpose-first requests on 16 November; [demo index](../demo/README.md). | First-person narration is proposed wording. Confirm which experiences the presenter wants to describe; do not imply all ten demos were personally executed. |
| RabbitMQ: 20 busy, approximately 0.52 s. Kafka with four partitions: 4 busy, 16 idle, approximately 2.59 s. | [Demo 02, RabbitMQ Act 1 and Kafka Act 1](../demo/02-scale-consumers/README.md); [bilingual notes](../demo/02-scale-consumers/NOTES.md). | 200 independent jobs with 50 ms simulated I/O wait; one sequential consumer per PHP worker; one Kafka consumer group; RabbitMQ prefetch 10. Recorded demo environment: RabbitMQ 4.3.6 and Kafka 4.3.1. |
| Kafka with twenty partitions: 20 busy, approximately 0.52 s. | [Demo 02, Kafka Act 2](../demo/02-scale-consumers/README.md#act-2-add-partitions). | Same workload and worker count. A measured result under this setup, not a universal performance comparison. |
| Kafka group settling is excluded from the displayed wall time. | [Demo 02 setup](../demo/02-scale-consumers/README.md#setup). | The clock starts when jobs are published after workers are ready. Do not describe 0.52 s as end-to-end process startup time. |
| Delivery limit 3 produced four deliveries. | [Demo 03, retry log](../demo/03-retry-dlq/README.md#act-1-retry-with-backoff-then-dead-letter); [notes](../demo/03-retry-dlq/NOTES.md). | RabbitMQ quorum queue and `reject(requeue)` in this demo: one initial delivery plus three retries. Count the four worker log lines; the final death header is separate. |
| Experiments corrected assumptions in the proposal. | [Recorded corrections](../demo/99-final/README.md#4-what-the-demos-proved-wrong-in-the-proposal). | The list includes wrong claims, missing conditions, and implementation changes. Avoid presenting all six rows as six equivalent AI errors. |

The partition limit here concerns active consumers in one consumer group under the sequential worker model used by the demo. It is not a blanket limit on every Kafka application: other group types and application-level processing models require separate analysis. The demo also does not establish that RabbitMQ scales without limit or preserves processing order across competing workers.

## Optional material — outside the seven-slide deck

### A 15-second aside, only if it fits naturally

The repository contains commit `5c0b94c` with this message:

> No diff provided. Please provide the code differences (diff) so I can generate an appropriate commit message for you.

Possible spoken line: “There is even a commit in this project whose message asks me to provide the diff. That was a useful reminder to read what I was accepting.”

This aside is optional and has no dedicated slide. Verify the context before presenting it as a personal anecdote. If time is tight, skip it.

### Demo 10 — a follow-up about experiment design

Keep [the durability demo](../demo/10-durability/README.md) as reading material or for a later session. Its [learning notes](../demo/10-durability/NOTES.md) explicitly state that the learning session summarized recorded README runs rather than running or walking through every act. A stage-ready personal account and recording still need preparation.

The recorded sequence is interesting: ordinary leader kills lost no messages in five runs; deliberately pausing followers for three seconds before killing the leader exposed loss with `acks=1`, while the producer reported zero failures. A run using `acks=all` with `min.insync.replicas=2` recorded zero loss under that scenario. In this brief stall, the ISR did not shrink; `acks=all` is the change responsible for waiting for the followers, while the separate reduced-replica act demonstrates the role of `min.insync.replicas`.

Its learning question is: “What failure did our successful test actually cover?” This needs additional setup and explanation, so it is not part of the 14-minute main talk. Do not describe `acks=1` as the demo client's default or use a process kill as evidence of correlated machine power loss.

### Q&A prompts

- **“So which broker should we use?”** The main experiment answers a work-assignment question under a specific setup. Broader choices also involve ordering, replay, retry behavior, and client support. Refer to the [comparison matrix](../demo/99-final/README.md) for the larger project.
- **“Why not always add partitions?”** The demo shows that it helps this independent-job workload. Partition changes need planning when key routing and ordering matter; see [demo 02 Act 2](../demo/02-scale-consumers/README.md#act-2-add-partitions).
- **“Does AI automatically remember my learning preferences?”** Describe the concrete practice used in this project: explicit instructions and written notes. Avoid making a product-wide memory promise; behavior depends on the tool and session context.
- **“What should I try tomorrow?”** Choose one small behavior from a technology you are learning. Ask for an experiment, write your prediction, run it, and explain one change to the setup.

## Preparation checklist

- [ ] Confirm the audience and the 14-minute talk plus 3-minute Q&A allocation.
- [ ] Review the proposed first-person narration and keep only experiences you can personally describe.
- [ ] Run and record demo 02 clips A and B; check worker counts and actual timing values.
- [ ] Make two separate video files, 60–75 seconds combined; export final-frame stills.
- [ ] On slide 3, press **V**, choose the local clip A, and click **Play**; repeat on slide 4 for clip B. Select the files again after reloading or reopening the deck.
- [ ] Align displayed numbers, script, and recordings; retain the workload and timing scope.
- [ ] Check slide 3 asks for a prediction before clip A; slide 4 asks what to change before clip B. Clip A must reveal no 20-partition result.
- [ ] Revisit the demo-03 log so you can explain the initial delivery and three retries.
- [ ] Rehearse aloud in English with the clips and a timer; count pauses and slide changes.
- [ ] If short on time, remove the optional aside and shorten slide 7; preserve both result reveals.
- [ ] Test playback offline on the presentation machine and keep the stills ready.
- [ ] Share the HTML deck and this Markdown as the detailed companion; send the video files separately when available.
