**Creating a Kafka Topic**

```
kafka-topics --create --zookeeper 11.222.333.444:2181/kafka --replication-factor 1 --partitions 1 --topic TOPIC_NAME
```

**Deleting a Kafka Topic**

```
kafka-topics --delete --topic TOPIC_NAME --zookeeper 11.222.333.444:2181/kafka 
```