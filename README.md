# Kafka Demo Project

## Run

```bash
docker-compose up -d
./gradlew bootRun
```

## Send messages

```bash
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d "Sup, partner!"
```

### What is being demo'd

- manual ack (send + listen)
- batch processing
- custom partitioner
- producer idempotence config
