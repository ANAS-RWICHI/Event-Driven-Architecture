# Event-Driven Architecture with Kafka and Spring Cloud Stream

A Spring Boot app that publishes, consumes and processes page-visit events through Kafka, then shows live analytics in the browser.

## Stack

- Java 21, Spring Boot 4, Spring Cloud Stream (Kafka binder and Kafka Streams binder)
- Kafka and Zookeeper in Docker (Confluent 7.6.1 images)

## How it works

| Component | What it does | Topic |
|-----------|--------------|-------|
| `GET /publish?name=P1&topic=T2` | Sends one `PageEvent` with `StreamBridge` | any topic you choose |
| `pageEventConsumer` | Prints every event it receives | reads `T2` |
| `pageEventSupplier` | Sends a random event (`P1`/`P2`) every 200 ms | writes `T3` |
| `kStreamFunction` | Kafka Streams: counts visits per page over 5-second windows, stored in `count-store` | `T3` → `T4` |
| `GET /analytics` | Streams the per-page counts every second (server-sent events) | reads `count-store` |
| `index.html` | Live chart of the counts | uses `/analytics` |

A `PageEvent` holds `name`, `user`, `date` and `duration`.

## Run it

1. Start Kafka and Zookeeper:

   ```
   docker compose up -d
   ```

2. Start the app with JDK 21:

   ```
   ./mvnw spring-boot:run
   ```

   The app runs on port **8081**.

3. Open http://localhost:8081/index.html for the live chart. For the first few seconds after startup, `/analytics` returns an error until the stream is running.

## Useful commands

Publish an event:

```
curl "http://localhost:8081/publish?name=P1&topic=T2"
```

Read the windowed counts from `T4`:

```
docker exec -it kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T4 --property print.key=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

Read the raw events from `T3`:

```
docker exec -it kafka-broker kafka-console-consumer --bootstrap-server localhost:9092 --topic T3
```

List topics:

```
docker exec -it kafka-broker kafka-topics --bootstrap-server localhost:9092 --list
```

## Reference

Based on [mohamedYoussfi/event-driven-kafka-spring-cloud-stream](https://github.com/mohamedYoussfi/event-driven-kafka-spring-cloud-stream).
