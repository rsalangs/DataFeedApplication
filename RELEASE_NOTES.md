# Release Notes

| Version | Date | Author | Notes |
| ------- | ---------- | ------ | ----- |
| Unreleased | 2026-12-04 | Rolando Salangsang | Published single-message parametric ZIPs with `CHUNK_INDEX = 0` and `TOTAL_CHUNKS = 1` so Kafka consumers can use the same zero-based chunk handling for all parametric ZIPs. |
| Unreleased | 2026-09-25 | Rolando Salangsang | Generalized `KafkaConsumerWithBackoffPressure.extractStandardHeader(...)` into a reusable `extractSection(JsonNode, String sectionName)` helper that extracts any named section from the record value payload, preserving the existing fallback (absent section returns the whole value node) and array-unwrapping (non-empty object array returns the first element) behavior. |
| Unreleased | 2026-09-25 | Rolando Salangsang | Updated `KafkaConsumerWithBackoffPressure.toTask(...)` to read `HOST`, `FILE_NAME`, `FILE_TYPE`, and `PATH` from the `FILE_LOCATOR` section instead of the `STANDARD_HEADER` section, while `TRANS_SEQ` continues to be read from `STANDARD_HEADER`. |
| Unreleased | 2026-09-25 | Rolando Salangsang | Updated `KafkaConsumerWithBackoffPressure.toTask(...)` to pass the extracted `STANDARD_HEADER` node to `ZipProcessingTask` as the value node, keeping the existing value-node contract unchanged while `FILE_LOCATOR` fields are supplied as individual task fields. |
| Unreleased | 2026-08-06 | Rolando Salangsang | Updated `ZipProcessingService.java` to process included inner ZIP entries from a single open `ZipFile`, avoiding repeated outer ZIP scans and reopen operations for each inner ZIP. |
| Unreleased | 2026-08-06 | Rolando Salangsang | Updated chunked payload handling in `ZipProcessingService.java` to Base64-encode raw chunks incrementally instead of materializing the full inner ZIP byte array and full Base64 string before chunking. |
| Unreleased | 2026-08-06 | Rolando Salangsang | Added Base64 chunk-size normalization and streamed raw-chunk reads while preserving existing chunk metadata, Kafka message-size validation, and `TEST_TIME_BY_STATE` inclusion on each chunk. |
| Unreleased | 2026-08-06 | Rolando Salangsang | Added `OuterZipProcessor.isIncludedInnerZip(...)` so ZIP inclusion filtering can be reused by streaming outer ZIP iteration. |
| Unreleased | 2026-08-06 | Rolando Salangsang | Added `SimpleNestedZipExtractor.extractStateAndSeq(ZipFile)` so TEST_TIME_BY_STATE extraction can reuse the already-open outer ZIP. |
| Unreleased | 2026-08-06 | Rolando Salangsang | Created timestamped source backups with suffix `.bak_20260806_093233` for the modified ZIP processing classes. |
| Unreleased | 2026-07-15 | Rolando Salangsang | Reworked `KafkaConsumerWithBackoffPressure.java` lines 66-101, 115-175, 241-280, and 352-421 to add bounded per-partition dispatch, pause/resume backpressure, source offset commits only after successful target publish acknowledgments, seek-back retry behavior, rebalance draining, and configurable poll/group membership settings. |
| Unreleased | 2026-07-15 | Rolando Salangsang | Updated `KafkaMessagePublisher.java` lines 37-46, 149-165 to support asynchronous producer sends through `publishAsync(...)`, wait-for-all acknowledgment handling through `awaitAll(...)`, and clean producer shutdown. |
| Unreleased | 2026-07-15 | Rolando Salangsang | Updated `ZipProcessingService.java` lines 84, 122-153, 179-223, 233-303, 395-396, and 407-422 to use a bounded `ThreadPoolExecutor`, return async task results to the consumer, collect target publish futures per source record, wait once before offset commit, and close the Kafka producer during service shutdown. |
| Unreleased | 2026-07-15 | Rolando Salangsang | Updated `ServiceFactory.java` lines 43 and 48-52 to configure producer buffer memory, max in-flight requests, compression, delivery timeout, request timeout, and max block timeout from application configuration. |
| Unreleased | 2026-07-15 | Rolando Salangsang | Updated `AppConfig.java` lines 144-166, 243, and 269-281 to expose configurable Kafka poll limits, static group membership, producer buffering, commit retry, processing retry, and rebalance drain settings. |
| Unreleased | 2026-07-15 | Rolando Salangsang | Updated `config.properties` lines 32-40, 43-49, and 69-73 with Kafka consumer/producer tuning defaults, enabled producer batching, documented optional static group membership, and corrected a stray uncommented comment line. |
| Unreleased | 2026-06-25 | Rolando Salangnsang. | Added `stop` script to stop the application with a normal `SIGTERM` instead of manually finding the process ID or using `kill -9`. |
| Unreleased | 2026-06-25 | Rolando Salangnsang. | Updated `startbg` to write `.DataFeedKafkaApplication.pid`, prevent duplicate background starts, and remove stale PID files. |
| Unreleased | 2026-06-25 | Rolando Salangnsang. | Updated `start` to use `exec java` so background starts track the actual Java application process. |
| Unreleased | 2026-06-25 | Rolando Salangnsang. | Added `.DataFeedKafkaApplication.pid` to `.gitignore` as a runtime file. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Changed Kafka consumption to disable auto-commit and commit offsets only after a record is successfully processed. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Added per-partition offset commits using `TopicPartition` and `OffsetAndMetadata`. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Added seek-back behavior when record processing fails, so the failed record can be retried instead of being marked complete. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Changed Kafka message processing to call ZIP processing synchronously for commit correctness. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Added `ZipProcessingService.processTask(...)` to return processing success or failure to the Kafka consumer. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Changed Kafka publishing to wait for broker acknowledgment before treating output publish as successful. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Added `kafka.instance.id` support for unique `DFA_PRODUCER_ID` values when multiple instances run on the same host. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Added support for overriding `kafka.instance.id` with `-Dkafka.instance.id=<id>` or `KAFKA_INSTANCE_ID=<id>`. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Verified and tightened chunking logic for large parametric ZIP payloads. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Added stable `MESSAGE_ID` generation for chunked and single-message payloads. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Made inner ZIP parametric-name extraction case-insensitive for `.zip` and `.ZIP` filenames. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Added chunk-size adjustment that accounts for message metadata and Kafka request limits. |
| Unreleased | 2026-06-11 | Rolando Salangnsang. | Changed producer `max.request.size` to use `kafka.producer.max.request.size` from configuration. |

---

Seagate Internal
