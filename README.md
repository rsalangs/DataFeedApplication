```markdown
# Project Overview

This project processes data using either Kafka or CSV files, based on the configuration provided in the `config.properties` file. It supports batch processing with configurable limits and timeouts, and can output data in CSV or ORC formats.

## 🚀 Features

- Stream-based ZIP extraction and Base64 encoding
- Kafka publishing with structured JSON payloads
- SLF4J + Log4j2 logging with rotation and JSON formatting
- Bounded thread pool for high-throughput ingestion
- Lifecycle hooks (`init()` / `close()`) for safe resource management
- Fat JAR generation for easy deployment
- Modular design for reuse in other applications

## Configuration

The project uses a `config.properties` file located in `src/main/resources/` to control its behavior. Below are the key configuration options:

- **Mode Selection**:
  - `mode`: Determines the processing mode. Options are:
    - `kafka`: Processes data from Kafka topics.

- **Directories**:
  - `zip.input.dir`: Directory containing input ZIP files.

- **Kafka Settings**:
  - `kafka.bootstrap.servers`: Kafka server address.
  - `kafka.topic.prefix`: Prefix for Kafka topics to be processed.

- **Batch Processing**:
  - `batch.row.limit`: Maximum number of rows per batch.
  - `batch.timeout.seconds`: Timeout in seconds for batch processing.

## Project Flow

1. **Initialization**:
   - The application reads the `config.properties` file to determine the mode and other settings.

2. **Data Input**:
   - If `mode=kafka`, the application connects to the Kafka server and consumes messages from topics with the specified prefix.
   - If `mode=csv`, the application reads data from CSV files in the specified input directory.

3. **Processing**:
   - Data is processed in batches, adhering to the configured row limit and timeout.

4. **Output**:
   - Processed data is written to the output directory in the specified format (CSV or ORC).
   - If `write.csv.gzip=true`, the CSV output is compressed using GZIP.

## Prerequisites

- Java Development Kit (JDK) installed.
- Gradle build tool installed.
- Kafka server running (if using Kafka mode).

## How to Run

1. Clone the repository and navigate to the project directory.
2. Update the `config.properties` file with the desired configuration.
3. Build the project using Gradle:
   ```bash
   gradle build
   ```
4. Run the application:
   ```bash
   java -jar build/libs/your-application.jar
   ```

## Notes

- Ensure the directories specified in `zip.input.dir` and `csv.output.dir` exist and have the necessary permissions.
- For Kafka mode, ensure the Kafka server is running and accessible at the specified `kafka.bootstrap.servers` address.
```