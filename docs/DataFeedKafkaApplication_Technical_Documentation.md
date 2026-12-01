<table><tr><td><img src="assets/figures/seagate-internal-logo.png" alt="Seagate Internal" width="180"></td><td><h1>DataFeedKafkaApplication Technical Documentation</h1><p><strong>Classification:</strong> Seagate Internal<br><strong>Application Version:</strong> 1.35.0<br><strong>Document Version:</strong> 1.0.0<br><strong>Date:</strong> 2026-06-11</p></td></tr></table>

| Version | Date | Author | Notes |
| ------- | ---------- | ------ | --------------- |
| 1.0.0 | 2026-06-11 | TBD | Initial Release |

## Table of Contents

- [Executive Summary](#executive-summary)
- [Source Inputs Reviewed](#source-inputs-reviewed)
- [System Architecture](#system-architecture)
- [Code Structure and Key Modules](#code-structure-and-key-modules)
- [Runtime Behavior](#runtime-behavior)
- [External Integrations](#external-integrations)
- [Configuration and Deployment](#configuration-and-deployment)
- [Operational Considerations](#operational-considerations)
- [Appendix](#appendix)
- [Config.properties Parameter Reference](#configproperties-parameter-reference)
- [Figure Inventory](#figure-inventory)

## Executive Summary

DataFeedKafkaApplication is a Java 1.35.0 Kafka processing application that consumes Seagate standard-header messages, resolves referenced outer ZIP files from a mounted or local filesystem path, extracts selected inner parametric ZIP files, Base64-encodes them, enriches the original Kafka message metadata, and publishes the result to generated Kafka topics. The production entry point is `com.seagate.fis.zipExtractor.app.DataFeedKafkaApplication`.

High-level capabilities:

- Consumes one configured Kafka topic with manual offset commits.
- Parses key and value JSON payloads, including composite messages that wrap the standard header in `STANDARD_HEADER[0]`.
- Resolves outer ZIP files from message metadata and configured path prefix.
- Filters inner ZIP files through `UnloadAlwaysRegistry`, populated from PostgreSQL and an optional supplemental text file.
- Extracts `TEST_TIME_BY_STATE` rows from the nested `TEST_TIME_BY_STATE.ZIP` file when present.
- Publishes single or chunked Kafka messages depending on Base64 payload size and producer request-size limits.
- Emits missing-file notifications to a configured Kafka topic.
- Exposes simple JMX timing data for chunk publication.

Intended users and use cases:

- Software engineers maintaining Kafka ZIP ingestion and payload transformation logic.
- Support engineers diagnosing Kafka offset behavior, missing ZIP files, or chunk-size failures.
- Architects reviewing how Seagate standard-header records are converted into per-parametric output topics.

Information not defined in source: deployment orchestrator, CI/CD pipeline, Kafka authentication/TLS settings, schema registry use, ownership metadata, and formal SLA/SLO targets are not defined in the current codebase.

## Source Inputs Reviewed

This documentation is based on the following local source inputs. No external assumptions were added.

- `src/main/java/com/seagate/fis/zipExtractor/app/DataFeedKafkaApplication.java`
- `src/main/java/com/seagate/fis/zipExtractor/config/AppConfig.java`
- `src/main/java/com/seagate/fis/zipExtractor/factory/ServiceFactory.java`
- `src/main/java/com/seagate/fis/zipExtractor/kafka/KafkaConsumerWithBackoffPressure.java`
- `src/main/java/com/seagate/fis/zipExtractor/kafka/KafkaMessagePublisher.java`
- `src/main/java/com/seagate/fis/zipExtractor/service/ZipProcessingService.java`
- `src/main/java/com/seagate/fis/zipExtractor/registry/ServiceRegistry.java`
- `src/main/java/com/seagate/fis/zipExtractor/registry/UnloadAlwaysRegistry.java`
- `src/main/java/com/seagate/fis/zipExtractor/zip/OuterZipProcessor.java`
- `src/main/java/com/seagate/fis/zipExtractor/util/SimpleNestedZipExtractor.java`
- `config.properties, build.gradle, settings.gradle, start, src/scripts/start, log4j2.xml`
- `README.md, REANDME.md, RELEASE_NOTES.md, sumplementaryTableList.txt`
- `docs/ was present but contained no source files at generation time`

## System Architecture

The application is a single JVM process with Kafka consumer and producer roles. It consumes header messages, performs local filesystem ZIP inspection and transformation, and publishes derived payloads back to Kafka.

![End-to-End Flow](assets/figures/fig-01-end-to-end-flow.png)

Diagram description:

1. `DataFeedKafkaApplication` loads root-level `config.properties` from the current working directory.
2. `ServiceRegistry` initializes shared runtime services, including `KafkaMessagePublisher`.
3. `UnloadAlwaysRegistry` loads the `unload_always` PostgreSQL table and a supplemental table-name list.
4. `KafkaConsumerWithBackoffPressure` polls the configured source Kafka topic.
5. The consumer parses the key and value JSON into a `ZipProcessingTask`.
6. `ZipProcessingService` resolves the outer ZIP path, extracts selected inner ZIP entries, enriches metadata, chunks large payloads, and publishes to generated output topics.
7. The consumer commits the Kafka offset only after processing succeeds; failed processing seeks back to the failed offset.

Major components and responsibilities:

| Component | Source | Responsibility |
|---|---|---|
| Application entry point | `DataFeedKafkaApplication` | Loads configuration, initializes registries and services, starts Kafka polling, installs shutdown hook. |
| Configuration | `AppConfig` | Loads properties, exposes typed accessors, computes `DFA_PRODUCER_ID`. |
| Service factory/registry | `ServiceFactory`, `ServiceRegistry` | Builds Kafka producer, exposes shared configuration, initializes optional CSV/ORC buffer. |
| Kafka consumer | `KafkaConsumerWithBackoffPressure` | Polls source topic, parses message JSON, disables auto-commit, commits per record after successful processing. |
| Processing service | `ZipProcessingService` | Resolves files, extracts nested ZIP payloads, enriches and publishes output records, handles chunking and missing files. |
| ZIP helpers | `OuterZipProcessor`, `InnerZipProcessor`, `SimpleNestedZipExtractor` | Read outer ZIP entries, encode inner ZIP streams, extract `TEST_TIME_BY_STATE` metadata. |
| Registry | `UnloadAlwaysRegistry` | Holds table/parametric names that should be included during inner ZIP selection. |
| Publisher | `KafkaMessagePublisher` | Sends Kafka producer records synchronously and optionally wraps each publish in a transaction. |
| Monitoring | `TimingData`, `TimingDataMBean` | Stores elapsed time per chunk key through a registered JMX MBean. |

Control flow is primarily synchronous in the current Kafka path: `KafkaConsumerWithBackoffPressure.processMessage()` calls `ZipProcessingService.processTask()` and waits for a boolean success/failure result before committing or seeking the Kafka offset.

## Code Structure and Key Modules

Directory and package layout:

| Path | Purpose |
|---|---|
| `src/main/java/com/seagate/fis/zipExtractor/app` | Production and local/demo application entry points. |
| `src/main/java/com/seagate/fis/zipExtractor/config` | Runtime property loading and typed configuration access. |
| `src/main/java/com/seagate/fis/zipExtractor/factory` | Service construction from configuration. |
| `src/main/java/com/seagate/fis/zipExtractor/kafka` | Kafka consumer, producer, and chunk reassembly test utilities. |
| `src/main/java/com/seagate/fis/zipExtractor/model` | `ZipProcessingTask` data holder. |
| `src/main/java/com/seagate/fis/zipExtractor/registry` | Static service and unload-always registries. |
| `src/main/java/com/seagate/fis/zipExtractor/service` | Core ZIP-to-Kafka processing service. |
| `src/main/java/com/seagate/fis/zipExtractor/util` | CSV, ORC, nested ZIP, object mapper, and offset-viewer utilities. |
| `src/main/java/com/seagate/fis/zipExtractor/zip` | ZIP scanning and inner-ZIP stream helpers. |
| `src/main/resources` | Log4j2 configuration and manifest. |
| `libs` | Local runtime libraries and native Snappy assets used by scripts/classpath. |
| `src/test/java` | Standalone Kafka chunking and harness utilities; not conventional assertions. |

Key classes:

- `DataFeedKafkaApplication`: production main class. It reads `config.properties` from the process working directory, initializes `ServiceRegistry`, loads registries, starts `ZipProcessingService`, creates `KafkaConsumerWithBackoffPressure`, and waits for shutdown.
- `AppConfig`: wraps Java `Properties`; supplies default values for selected properties; constructs `DFA_PRODUCER_ID` as `kafka.producer.id.prefix + '-' + instanceId + '-' + hostName`.
- `ServiceRegistry`: static singleton registry for producer, paths, mode flags, output buffer, and topic settings.
- `UnloadAlwaysRegistry`: loads table names from PostgreSQL query `SELECT table_name FROM unload_always` and from `sumplementaryTableList.txt`; `OuterZipProcessor` uses it to filter inner ZIP entries.
- `KafkaConsumerWithBackoffPressure`: uses `KafkaConsumer<String,String>`, subscribes to one configured topic, disables auto-commit, processes records partition by partition, commits per record on success, and seeks back on failure.
- `ZipProcessingService`: central processing unit. It resolves outer ZIP files, extracts metadata from `TEST_TIME_BY_STATE.ZIP`, Base64-encodes inner ZIPs, chunks oversized payloads, validates Kafka request size, and publishes output.
- `KafkaMessagePublisher`: wraps `KafkaProducer<String,String>`; publishes synchronously using `producer.send(record).get()`; supports optional transactions when `producer.config.transaction=true`.
- `ParametricDataBuffer`, `CsvFileWriter`, `OrcFileWriter`: CSV/ORC utilities. In the current production Kafka path, output is Kafka-oriented; the CSV/ORC buffer is initialized only when `mode=csv` or ORC is enabled.

Important configuration files:

| File | Role |
|---|---|
| `config.properties` | Main runtime configuration. Production main expects it in the current working directory. |
| `src/main/resources/log4j2.xml` | Console and rolling-file logging configuration. |
| `build.gradle` | Java library build, dependencies, app version `1.35.0`, and manifest main class. |
| `settings.gradle` | Root project name `DataFeedKafkaApplication`. |
| `start`, `src/scripts/start`, `startbg` | Shell startup scripts for Linux-style runtime environments. |
| `sumplementaryTableList.txt` | Supplemental parametric names loaded into `UnloadAlwaysRegistry`. Filename is spelled as present in source. |

## Runtime Behavior

![Startup and Processing Sequence](assets/figures/fig-02-startup-processing-sequence.png)

Startup sequence:

1. `DataFeedKafkaApplication.main()` logs version and build time system properties.
2. It computes `config.properties` as `System.getProperty("user.dir") + file.separator + "config.properties"`.
3. It constructs `AppConfig` from a `FileInputStream`.
4. It calls `ServiceRegistry.init(config)`, which creates `ServiceFactory`, resolves configured directories, creates `KafkaMessagePublisher`, and initializes `ParametricDataBuffer` only if CSV mode or ORC output is enabled.
5. It calls `config.initializeRegistries()`, which loads `UnloadAlwaysRegistry` from PostgreSQL and the supplemental list.
6. It reads `thread.pool.size`, `queue.capacity`, and `max.backoff.ms`.
7. It creates `ZipProcessingService`, calls `init()`, constructs `KafkaConsumerWithBackoffPressure`, installs a shutdown hook, and starts consumer polling.
8. `KafkaConsumerWithBackoffPressure.startWithBackoff()` calls `zipProcessingService.init()` again before polling. This double initialization is present in source.

Main execution flow per Kafka record:

1. Poll records using `config.getKafkaPollDurationMs()`.
2. If no records are returned, sleep with exponential backoff up to `max.backoff.ms`.
3. Parse record key JSON and read `SERIAL_NUM`.
4. Parse record value JSON. If `STANDARD_HEADER` exists as a non-empty array of objects, use its first object; otherwise use the value root.
5. Read `TRANS_SEQ`, `HOST`, `FILE_NAME`, `FILE_TYPE`, and `PATH` from the selected value node.
6. Build `ZipProcessingTask` with original key and selected value JSON nodes.
7. Resolve the outer ZIP path as `Paths.get(pathPrefix + task.getPath(), task.getFileName())`.
8. If the outer ZIP does not exist, publish a JSON issue to `kafka.filenotfound.topic` and treat processing as successful only if the publish succeeds.
9. Attempt to extract `TEST_TIME_BY_STATE` rows from inner `TEST_TIME_BY_STATE.ZIP`. Extraction errors are logged and processing continues with an empty array.
10. Enumerate inner ZIP entries through `OuterZipProcessor.extractInnerZipNames()`. Only `.zip` entries whose basename exists in `UnloadAlwaysRegistry` are included.
11. Read each selected inner ZIP into memory, Base64-encode it, and derive `PARAMETRIC_NAME` from the inner ZIP filename without `.zip`.
12. Publish a single message if the Base64 string length is within the configured chunk limit; otherwise publish multiple chunks with `MESSAGE_ID`, `CHUNK_INDEX`, and `TOTAL_CHUNKS`.
13. Flush the producer after publishing each single inner ZIP or after all chunks for an inner ZIP.
14. Return success to the consumer. On success, commit offset `record.offset() + 1` synchronously. On failure, seek back to the failed offset and stop processing additional records from that partition for the current poll.

Error handling and logging strategy:

- Application startup configuration load failures are logged and rethrown as runtime exceptions.
- Kafka consumer processing exceptions return `false`, causing seek-back and no offset commit.
- Kafka publish failures throw runtime exceptions from `KafkaMessagePublisher.publish()`.
- Missing outer ZIP files are converted into Kafka file-not-found messages; successful notification publication allows offset commit.
- PostgreSQL and supplemental-list loading errors are logged inside `UnloadAlwaysRegistry` and do not stop startup.
- Log4j2 writes to console and `logs/application.log`, with daily and 10 MB rolling policies and up to 10 retained archives.

## External Integrations

Kafka:

- Consumer cluster: `kafka.bootstrap.servers`.
- Producer cluster: `kafka.producer.bootstrap.servers`, defaulting to the consumer cluster if absent.
- Source topic: `kafka.consume.topic`.
- Output topic pattern: `kafka.topic.pub.prefix + PARAMETRIC_NAME + kafka.topic.pub.suffix`.
- Missing-file topic: `kafka.filenotfound.topic`.
- Consumer offsets: auto-commit disabled; successful records are committed synchronously per partition.
- Producer delivery: send waits for broker acknowledgment through `Future.get()`. The producer uses `acks=all`, idempotence enabled, retries set to `2147483647`, and max in-flight requests set to `1`.

Input message format expected by source code:

| Location | Required field | Use |
|---|---|---|
| Key JSON | `SERIAL_NUM` | Serial identifier added to `ZipProcessingTask` and message id. |
| Value JSON or `STANDARD_HEADER[0]` | `TRANS_SEQ` | Transaction sequence added to task and message id. |
| Value JSON or `STANDARD_HEADER[0]` | `HOST` | Logged and used in missing-file notification. |
| Value JSON or `STANDARD_HEADER[0]` | `FILE_NAME` | Outer ZIP filename. |
| Value JSON or `STANDARD_HEADER[0]` | `FILE_TYPE` | Stored in task; no additional processing logic observed. |
| Value JSON or `STANDARD_HEADER[0]` | `PATH` | Filesystem path component used to resolve outer ZIP. |

Output Kafka key/value format:

| Message type | Key additions | Value additions |
|---|---|---|
| Single inner ZIP | `PARAMETRIC_NAME` | `MESSAGE_ID`, `DFA_PRODUCER_ID`, `PARAMETRIC_BASE64_DATA`, optional `TEST_TIME_BY_STATE`. |
| Chunked inner ZIP | `PARAMETRIC_NAME` | `MESSAGE_ID`, `CHUNK_INDEX`, `TOTAL_CHUNKS`, `DFA_PRODUCER_ID`, `PARAMETRIC_BASE64_DATA`, optional `TEST_TIME_BY_STATE`. |
| Missing file | Key is `FILE_NAME` string | JSON object with `host`, `path`, `fileName`, `error`, `DFA_PRODUCER_ID`. |

PostgreSQL:

- `UnloadAlwaysRegistry.loadFromDatabase()` connects through `DriverManager.getConnection(postgresJdbcUrl, postgresUser, postgresPassword)`.
- It executes `SELECT table_name FROM unload_always`.
- Each non-empty `table_name` is trimmed and stored in a concurrent map.
- `postgresDriver` is present in configuration and has an accessor, but no source code path was observed using it.

Filesystem:

- Outer ZIP path comes from message `PATH` and `FILE_NAME`, optionally prefixed by `path.prefix`.
- The configured `zip.input.dir` is loaded and stored but is not the active file-resolution base in `ZipProcessingService.process()`.
- Supplemental table names are loaded from `unload.always.supplement.list`.
- CSV/ORC outputs, when enabled, write below `csv.output.dir`.

Other integrations:

- JMX: registers `com.seagate.fis.zipExtractor.monitoring:type=TimingData`.
- Apache ORC/Hadoop/Hive libraries: used by ORC writer utilities.
- Snappy native libraries: present under `libs/opt` and referenced by the startup script's `java.library.path`.

## Configuration and Deployment

Build and runtime requirements observed in source:

| Area | Observed requirement |
|---|---|
| Build tool | Gradle wrapper configured for Gradle 8.5. |
| Java | Java project; exact source/target Java version is not defined in `build.gradle`. |
| Main class | `com.seagate.fis.zipExtractor.app.DataFeedKafkaApplication`. |
| Artifact version | `1.35.0` in `build.gradle`. |
| Dependencies | Kafka clients 4.1.0, Jackson 2.15.2, Log4j2 2.20.0, SLF4J, Commons CSV 1.14.1, Hive/ORC, Snappy, local JARs under `libs`. |
| Runtime config | Root-level `config.properties` in the process working directory. |
| Runtime filesystem | Access to outer ZIP locations referenced by Kafka message `PATH` and `FILE_NAME`. |
| Runtime services | Kafka consumer/producer clusters and PostgreSQL database with `unload_always` table. |

Deployment behavior defined by startup scripts:

- `start` runs `java -cp "DataFeedKafkaApplication.jar:libs/*"` with `DataFeedKafkaApplication` as main class.
- The script sets `-Djava.io.tmpdir=/data/kafka/tmp` and `-Djava.library.path=./libs/opt/org/xerial/snappy/native/Linux/x86_64`.
- JVM memory and GC options are present after the class name in the active command. In Java command syntax, JVM options normally need to appear before the main class; the active script places them after the main class.
- A commented command includes JMX remote settings on port 9010.

Environment-specific behavior:

- `kafka.instance.id` can be overridden by JVM property `-Dkafka.instance.id=<id>` or environment variable `KAFKA_INSTANCE_ID`.
- `path.prefix` allows a site or mount-specific prefix to be prepended to message paths.
- Producer and consumer bootstrap server lists can point to different Kafka clusters.

Conflict notes from supplemental documentation:

- `REANDME.md` states that `config.properties` is located in `src/main/resources`; the production main class loads it from the process working directory.
- `REANDME.md` describes `mode=csv` as a CSV input mode; the production main class still starts the Kafka consumer without branching on `mode`.
- `config.properties` comments state Kafka batching defaults of `10` and `32768`; `AppConfig` code defaults are `0` for `kafka.linger.ms` and `1` for `kafka.batch.size`.

## Operational Considerations

Performance considerations:

- `ZipProcessingService` reads each selected inner ZIP fully into a byte array and then creates a Base64 string. Peak memory for a large inner ZIP includes raw bytes plus Base64 expansion and JSON string construction.
- `SimpleNestedZipExtractor` bounds `TEST_TIME_BY_STATE.ZIP` extraction to 50 MB, 1000 outer entries, and 100000 CSV lines.
- Chunk payload size is reduced from the configured maximum by `CHUNK_PAYLOAD_RATIO` of 0.75 and checked against a `KAFKA_REQUEST_SAFETY_RATIO` of 0.95 after metadata overhead is estimated.
- The consumer processes each Kafka record synchronously for commit correctness. This favors offset safety over maximum consumer throughput.
- `ZipProcessingService` creates a fixed worker pool and queue, but the current Kafka path calls `processTask()` synchronously, so the queue-based path is not used by the consumer.

Scalability characteristics:

- Multiple process instances can use unique `DFA_PRODUCER_ID` values through `kafka.instance.id`, system property, or environment variable.
- Kafka consumer scalability depends on Kafka partitions and shared consumer group membership.
- Static `ServiceRegistry` and `UnloadAlwaysRegistry` are process-local singletons.
- Output topics scale by parametric name; every selected inner ZIP maps to its own generated topic name.

Failure modes and recovery behavior:

| Failure mode | Observed behavior |
|---|---|
| No Kafka records | Consumer logs and backs off exponentially up to `max.backoff.ms`. |
| Invalid or missing JSON fields | Processing exception is logged; record is not committed; consumer seeks back to failed offset. |
| Outer ZIP missing | Publishes an issue to `kafka.filenotfound.topic`; commits if that publish succeeds. |
| `TEST_TIME_BY_STATE` extraction failure | Error is logged; output continues without that array. |
| Inner ZIP message exceeds producer request size | `validateMessageSize()` throws; processing fails; offset is not committed. |
| Kafka publish failure | Exception propagates from publisher; processing fails; offset is not committed. |
| PostgreSQL registry load failure | Error is logged; startup continues with registry contents available from any successfully loaded sources. |
| Supplemental list load failure | Error is logged; startup continues. |
| Failure after publishing some output but before final success | Offset is not committed; retry can republish already-sent derived messages. End-to-end exactly-once processing is not defined. |

Operational gaps not defined in source:

- No health endpoint is defined.
- No metrics exporter beyond the JMX timing map is defined.
- No Kafka security, SASL, SSL, or ACL configuration is defined.
- No retry limit or dead-letter topic for malformed input messages is defined.
- No explicit Kafka producer close method is exposed by `KafkaMessagePublisher`.

## Appendix

Glossary:

| Term | Definition |
|---|---|
| Outer ZIP | ZIP file referenced by Kafka message `PATH` and `FILE_NAME`. |
| Inner ZIP | ZIP entry inside an outer ZIP, treated as a parametric payload. |
| Parametric name | Inner ZIP filename without the `.zip` extension; used to generate output topic names. |
| `DFA_PRODUCER_ID` | Producer identity inserted into output records, built from configured prefix, instance id, and hostname. |
| `TEST_TIME_BY_STATE` | Optional metadata array extracted from nested `TEST_TIME_BY_STATE.ZIP` CSV rows containing `STATE_NAME` and `SEQ`. |
| Unload always | Registry of parametric/table names that should be selected from outer ZIP files. |
| Chunked message | Output record containing one segment of a large Base64 payload with `MESSAGE_ID`, `CHUNK_INDEX`, and `TOTAL_CHUNKS`. |

Key design decisions observed in code:

- Kafka auto-commit is disabled and offsets are committed only after successful processing.
- Failed records are retried by seeking back to the failed offset.
- Output topic names are derived dynamically from inner ZIP parametric names.
- Inner ZIP inclusion is controlled by a database-backed and file-augmented registry.
- Large payloads are split at the Base64 string level, with additional room reserved for JSON metadata.
- `TEST_TIME_BY_STATE` is added to outputs for other parametric payloads when the metadata can be extracted.
- Producer identity is embedded in each output message for traceability.

Observed limitations:

- `mode=csv` does not redirect the production main class away from Kafka consumption.
- `max.zip.file.size` is exposed but not enforced in the current processing method.
- `ZipProcessingService.init()` is called twice during startup in the current production path.
- The consumer commits offsets independently from producer transactions; producer transactions, when enabled, do not include consumer offset commits.
- Local documentation under `docs/` was present but empty at generation time.

## Config.properties Parameter Reference

This section is a comprehensive technical parameter reference for `config.properties`. Current values are summarized from the checked-in file; sensitive values are redacted. Runtime defaults are taken from the source code when defined. If a default is not present in source, the table explicitly states `Not defined`.

| Parameter | Use in source | Current configured value | Runtime default from source | Status |
| --- | --- | --- | --- | --- |
| mode | Selects logical mode via AppConfig.isKafkaMode()/isCsvMode(); ServiceRegistry records the mode. DataFeedKafkaApplication still starts the Kafka consumer unconditionally. | kafka | Not defined | Active |
| zip.input.dir | Read by ServiceFactory.getZipInputDir() and stored in ServiceRegistry; also placed on ZipProcessingTask. Current ZipProcessingService resolves files from path.prefix + message PATH + FILE_NAME instead of task.rootDir. | /mnt/data/zips | Not defined | Active |
| csv.output.dir | Base directory for ParametricDataBuffer CSV/ORC output when csv mode or ORC output is enabled. | /mnt/data/csv-output | Not defined | Active |
| unload.always.supplement.list | Supplemental file loaded into UnloadAlwaysRegistry after the PostgreSQL unload_always table. | ./supplementaryTableList.txt | Not defined | Active |
| path.prefix | Optional prefix prepended to message PATH before resolving the outer ZIP path. | Commented out / empty | Empty string | Optional/commented |
| kafka.bootstrap.servers | Kafka bootstrap list for the consumer cluster. | un.colo.seagate.com ports 49192-49692 | Not defined | Active |
| kafka.producer.bootstrap.servers | Kafka bootstrap list for the producer cluster; falls back to consumer bootstrap servers if absent. | un.colo.seagate.com ports 49192-49692 | kafka.bootstrap.servers | Active |
| kafka.poll.duration.ms | Consumer poll timeout in milliseconds. | 100 | 100 | Active |
| kafka.linger.ms | Kafka producer linger.ms batching setting. | Commented out | 0 | Optional/commented |
| kafka.batch.size | Kafka producer batch.size setting. | Commented out | 1 | Optional/commented |
| kafka.consume.topic | Single Kafka topic subscribed by KafkaConsumerWithBackoffPressure. | STX_GFIT_SEATRACK_COMPOSITE_HEADER_TOPIC | STX_GFIT_SEATRACK_COMPOSITE_HEADER_TOPIC | Active |
| kafka.topic.pub.prefix | Prefix used to construct output topic names. | STX_DRV_DFA_ | STX_DRV_DFA_ | Active |
| kafka.topic.pub.suffix | Suffix used to construct output topic names. | _TOPIC | _TOPIC | Active |
| kafka.filenotfound.topic | Topic used for missing outer ZIP notifications. | STX_DRV_DFA_FILE_NOT_FOUND_TOPIC | Not defined | Active |
| kafka.auto.offset.reset | Kafka consumer offset reset policy. | earliest | earliest | Active |
| kafka.group.id | Kafka consumer group id. | stx-gfit-seatrack-std-header-consumer-group-4 | stx-gfit-seatrack-std-header-group | Active |
| kafka.producer.id.prefix | Required prefix for DFA_PRODUCER_ID. AppConfig exits the JVM if missing or blank. | LCO-DFA-01 | Required; no default | Active |
| kafka.instance.id | Instance component of DFA_PRODUCER_ID. May be overridden by -Dkafka.instance.id or KAFKA_INSTANCE_ID. | 01 | Process id if no config, system property, or environment override | Active |
| kafka.producer.max.request.size | Producer max.request.size and internal validation limit for key + value JSON payload size. | 3145728 | 5242880 | Active |
| write.csv | Enables CSV output in ParametricDataBuffer when the buffer is initialized. | false | false | Active |
| write.csv.gzip | When CSV output is enabled, writes .csv.gz instead of plain .csv. | true | false | Active |
| write.orc | Enables ORC output in ParametricDataBuffer when initialized. | false | false | Active |
| batch.row.limit | Row-count threshold for ParametricDataBuffer flush. | 10000 | 10000 | Active |
| batch.timeout.seconds | Age threshold for ParametricDataBuffer flush scheduler. | 30 | 30 | Active |
| max.backoff.ms | Maximum exponential backoff sleep when Kafka polls return no records. | 5000 | 5000 | Active |
| postgresJdbcUrl | JDBC URL used by UnloadAlwaysRegistry.loadFromDatabase(). | Configured in config.properties | Not defined | Active |
| postgresUser | Database user used for UnloadAlwaysRegistry.loadFromDatabase(). | ehc_read | Not defined | Active |
| postgresPassword | Database password used for UnloadAlwaysRegistry.loadFromDatabase(). | Redacted | Not defined | Active; sensitive |
| postgresDriver | Accessor exists in AppConfig, but no observed runtime use in the current code path. | org.postgresql.Driver | Not defined | Active but not observed as used |
| max.zip.file.size | Exposed through AppConfig and ServiceRegistry. No enforcement was observed in ZipProcessingService.process(). | 10485760 | 10485760 | Active; not observed as enforced |
| max.chunk.size | Configured payload chunk ceiling before metadata adjustment and Kafka request-size validation. | 2097152 | 1048576 | Active |
| producer.config.transaction | Enables Kafka producer transactions by setting transactional.id and wrapping each publish in begin/commit. | false | false | Active |

Additional code-read parameters not currently present in `config.properties`:

| Parameter | Use in source | Current configured value | Runtime default from source |
| --- | --- | --- | --- |
| thread.pool.size | ZipProcessingService worker-pool size read by DataFeedKafkaApplication. | Not present in config.properties | Runtime.availableProcessors() |
| queue.capacity | ZipProcessingService ArrayBlockingQueue capacity read by DataFeedKafkaApplication. | Not present in config.properties | 1000 |
| kafka.schema.registry.url | Getter exists in AppConfig; no observed use in current code path. | Not present | Not defined |
| kafka.avro.serializer | Getter exists in AppConfig; no observed use in current code path. | Not present | Not defined |
| kafka.avro.deserializer | Getter exists in AppConfig; no observed use in current code path. | Not present | Not defined |
| kafka.key.deserializer | Getter exists in AppConfig; no observed use in current code path. | Not present | Not defined |
| kafka.value.deserializer | Getter exists in AppConfig; no observed use in current code path. | Not present | Not defined |

Parameter notes:

- The active code treats `kafka.producer.id.prefix` as mandatory and exits the JVM if it is blank.
- The active code validates produced key plus value byte size against `kafka.producer.max.request.size`.
- `max.chunk.size` controls payload chunking, but the final chunk size is adjusted downward for metadata and Kafka request safety.
- `postgresPassword` is required for the registry database connection but should be externalized to a secret manager or protected runtime secret in future deployments; source currently stores it in `config.properties`.
- `postgresDriver` exists in configuration but is not used by the observed source path.

## Figure Inventory

| Figure | Path | Source |
| --- | --- | --- |
| End-to-End Flow | assets/figures/fig-01-end-to-end-flow.png | Generated from source flow in app, kafka, service, registry, zip, and util packages |
| Startup and Processing Sequence | assets/figures/fig-02-startup-processing-sequence.png | Generated from source-level class interactions and shutdown behavior |
| Seagate Internal Title Logo | assets/figures/seagate-internal-logo.png | Generated local branding asset for Markdown and DOCX title pages |
