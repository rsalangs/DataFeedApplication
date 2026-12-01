<table><tr><td><img src="assets/figures/seagate-internal-logo.png" alt="Seagate Internal" width="180"></td><td><h1>DataFeedKafka Application Properties Reference</h1><p><strong>Classification:</strong> Seagate Internal<br><strong>Application Version:</strong> 1.36.0<br><strong>Document Version:</strong> 1.1.0<br><strong>Date:</strong> 2026-06-25</p></td></tr></table>

| Version | Date | Author | Notes |
| ------- | ---------- | ------ | --------------- |
| 1.1.0 | 2026-06-25 | Rolando Salangnsang. | Documented recent parameter additions and changes; renamed this reference file. |
| 1.0.0 | 2026-06-11 | TBD | Initial Release |

# DataFeedKafka Application Properties Reference

This section is a comprehensive technical parameter reference for `config.properties`. Current values are summarized from the checked-in file; sensitive values are redacted. Runtime defaults are taken from the source code when defined. If a default is not present in source, the table explicitly states `Not defined`.

## Recent Parameter Updates

| Parameter | Change | Operational guidance |
| --- | --- | --- |
| kafka.instance.id | Added as the per-instance component of `DFA_PRODUCER_ID`. Override precedence is `-Dkafka.instance.id`, then `KAFKA_INSTANCE_ID`, then `config.properties`, then process id fallback. | Set a unique value for each application instance, especially when running multiple copies on the same host. |
| kafka.producer.max.request.size | Added as the configured Kafka producer `max.request.size` and the internal key plus value payload validation limit. | Keep this larger than the effective `max.chunk.size` plus message metadata, or large parametric payloads can be rejected before publish. |
| thread.pool.size | Read by `DataFeedKafkaApplication`, but not currently present in `config.properties`. | Add only when the ZIP processing worker count needs to be fixed; otherwise the app uses available processors. |
| queue.capacity | Read by `DataFeedKafkaApplication`, but not currently present in `config.properties`. | Add only when the ZIP processing queue limit needs to be tuned; otherwise the app uses `1000`. |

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
| kafka.instance.id | Instance component of DFA_PRODUCER_ID. May be overridden by `-Dkafka.instance.id` or `KAFKA_INSTANCE_ID`; runtime precedence is system property, environment variable, config file, then process id fallback. | 01 | Process id if no config, system property, or environment override is supplied | Active |
| kafka.producer.max.request.size | Kafka producer max.request.size and internal validation limit for key + value JSON payload size. | 3145728 | 5242880 | Active |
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

JVM runtime properties not currently stored in `config.properties`:

| Parameter | Use in source | Current configured value | Runtime default from source |
| --- | --- | --- | --- |
| app.version | Logged by `DataFeedKafkaApplication` at startup when provided as a JVM system property. Gradle `JavaExec` passes the project version. | Not present in config.properties | Unknown Version |
| app.buildTime | Logged by `DataFeedKafkaApplication` at startup when provided as a JVM system property. Gradle `JavaExec` passes the build timestamp. | Not present in config.properties | Unknown Build Time |

Parameter notes:

- The active code treats `kafka.producer.id.prefix` as mandatory and exits the JVM if it is blank.
- The active code validates produced key plus value byte size against `kafka.producer.max.request.size`.
- `kafka.instance.id` should be unique per running instance so `DFA_PRODUCER_ID` remains distinguishable across parallel deployments.
- `max.chunk.size` controls payload chunking, but the final chunk size is adjusted downward for metadata and Kafka request safety.
- `postgresPassword` is required for the registry database connection but should be externalized to a secret manager or protected runtime secret in future deployments; source currently stores it in `config.properties`.
- `postgresDriver` exists in configuration but is not used by the observed source path.
