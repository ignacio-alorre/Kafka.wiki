### 1- Creating a Kafka Topic

Command to create a new Topic in Kafka

**Syntax to create Kafka Topic**

``` kafka
kafka-topics.sh --create --zookeeper <ZOOKEEPER_URL:PORT> --replication-factor <NO_OF_REPLICATIONS> --partitions <NO_OF_PARTITIONS> --topic <TOPIC_NAME>
```

**Arguments**

* **<ZOOKEEPER_URL:PORT>**: IP and port at which zookeeper is running.
* **<NO_OF_REPLICATIONS>**: Number of replications that the topic has to maintain in the Kafka Cluster.
* **<NO_OF_PARTITIONS>**: Number of partitions into which the Topic has to be partitioned.
* **<TOPIC_NAME>**: Name of the Kafka Topic to be created.

**Example:**

```
kafka-topics --create --zookeeper 11.222.333.444:2181/kafka --replication-factor 1 --partitions 1 --topic TOPIC_NAME
```

### 2- Listing all the topics

Command to list all the existing topics in Kafka

```
kafka-topics --zookeeper 11.222.333.444:2181/kafka --list
```

### 3- Describing a Topic

Describing a particular Kafka Topic

```
kafka-topics.sh --zookeeper <ZOOKEEPER_URL:PORT> --describe --topic <TOPIC_NAME>
```

**Arguments**

* **<ZOOKEEPER_URL:PORT>**: IP and port at which zookeeper is running.
* **<TOPIC_NAME>**: Name of the Kafka Topic to be created.

**Example**

```
kafka-topics.sh --zookeeper 11.222.333.444:2181/kafka --describe --topic TOPIC_NAME
```

This command will return something like:

```
Topic:TOPIC_NAME       PartitionCount:1        ReplicationFactor:1     Configs:
        Topic: TOPIC_NAME      Partition: 0    Leader: 123     Replicas: 123 Isr: 123
```

* **Leader**: Broker instance 123 is responsible for all reads and writes for the given partition. Reads and Writes are done by Kafka Consumers and Kafka Producers respectively.
* **Replicas**: Broker instance 123 is acting as node that replicate the log (this node doesn't need to be the same than the Leader)
* **Isr**: Broker instance 123 is handlind the in-sync replicas


### 4- Deleting a Kafka Topic

Deleting a topic in Kafka

```
kafka-topics.sh --zookeeper <ZOOKEEPER_URL:PORT> --delete --topic <TOPIC_NAME>
```

**Arguments**

* **<ZOOKEEPER_URL:PORT>**: IP and port at which zookeeper is running.
* **<TOPIC_NAME>**: Name of the Kafka Topic to be created.

Example:

```
kafka-topics --delete --topic TOPIC_NAME --zookeeper 11.222.333.444:2181/kafka 
```

```kafka-topics.sh --delete``` will only delete a topic if the topic’s leader broker is available (and can acknowledge the removal). In the case the broker 123 is down and currently unavailable, the topic deletion will only been recorded in Zookeeper.

**Sources**

* https://www.tutorialkart.com/apache-kafka/create-a-topic-in-apache-kafka/
* https://jaceklaskowski.gitbooks.io/apache-kafka/kafka-topic-deletion.html