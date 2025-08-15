# Kafka Clone (Work in Progress)

This project is a work-in-progress implementation of a Kafka-like server in Go. The goal is to build a minimal clone that can handle basic Kafka protocol requests and responses, suitable for learning and experimentation.

## Current Features

- **TCP Server**: Binds to port `9092` and accepts incoming client connections.
- **Concurrent Clients**: Handles multiple clients concurrently (each client handled in a separate goroutine).
- **Request Parsing**:
  - Parses incoming requests for Correlation ID and API Version.
  - Handles API Versions requests (Kafka protocol).
- **Response Handling**:
  - Sends back responses with the correct Correlation ID.
  - Returns supported API versions.

## Work In Progress / TODO

- Listing partitions:
    - List for an unknown topic
    - List for a single partition
    - List for multiple partitions
    - List for multiple topics
- Consuming messages:
  - Include Fetch in API versions
  - Fetching with no topics
  - Fetching with an unknown topic
  - Fetching with an empty topic
  - Fetching a single message
  - Fetching multiple messages

## Getting Started

1. **Clone the repository**
2. **Run the server**:
   ```sh
   go run main.go
   ```
3. **Connect with a Kafka client** (for protocol testing)