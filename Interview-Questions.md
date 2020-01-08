###  What is Kafka?

It is an open-source message broker project developed by the Apache Software Foundation written in Scala and is a distributed publish-subscribe messaging system. Kafka Salient Features:

* **High Throughput**: Support for millions of messages with modest hardware
* **Scalability**: Highly scalable distributed systems with no downtime
* **Replication**: Messages are replicated across the cluster to provide support for multiple subscribers and balances the consumers in case of failures
* **Durability**: Provides support for persistence of message to disk
* **Stream Processing**: Used with real-time streaming applications like Apache Spark & Storm
* **Data Loss**: Kafka with proper configurations can ensure zero data loss

### List the various components in Kafka

The four major components of Kafka are:

* **Topic**: A stream of messages belonging to the same type
* **Producer**: That can publish messages to a topic
* **Brokers**: A set of servers where the publishes messages are stored
* **Consumer**: That subscribes to various topics and pulls data from the brokers.

### Explain the role of the offset

Messages contained in the partitions are assigned a unique ID number that is called the offset. The role of the offset is to uniquely identify every message within the partition.

### What is a Consumer Group?

Every Kafka consumer group consists of one or more consumers that jointly consume a set of subscribed topics.

### What is the role of the ZooKeeper in Kafka?

Kafka uses Zookeeper to store offsets of messages consumed for a specific topic and partition by a specific Consumer Group.

### Is it possible to use Kafka without ZooKeeper?

No, it is not possible to bypass Zookeeper and connect directly to the Kafka server. If, for some reason, ZooKeeper is down, you cannot service any client request.

### Explain the concept of Leader and Follower.

Every partition in Kafka has one server which plays the role of a Leader, and none or more servers that act as Followers. The Leader performs the task of all read and write requests for the partition, while the role of the Followers is to passively replicate the leader. In the event of the Leader failing, one of the Followers will take on the role of the Leader. This ensures load balancing of the server.

### What roles do Replicas and the ISR play?

* **Replicas** are essentially a list of nodes that replicate the log for a particular partition irrespective of whether they play the role of the Leader. 
* **ISR** stands for In-Sync Replicas. It is essentially a set of message replicas that are synced to the leaders.

### Why are Replications critical in Kafka?

Replication ensures that published messages are not lost and can be consumed in the event of any machine error, program error or frequent software upgrades.

### If a Replica stays out of the ISR for a long time, what does it signify?

It means that the Follower is unable to fetch data as fast as data accumulated by the Leader.

### What is the process for starting a Kafka server?

Since Kafka uses ZooKeeper, it is essential to initialize the ZooKeeper server, and then fire up the Kafka server.

### How do you define a Partitioning Key?

Within the Producer, the role of a Partitioning Key is to indicate the destination partition of the message. By default, a hashing-based Partitioner is used to determine the partition ID given the key. Alternatively, users can also use customized Partitions.

### In the Producer, when does QueueFullException occur?

QueueFullException typically occurs when the Producer attempts to send messages at a pace that the Broker cannot handle. Since the Producer doesn’t block, users will need to add enough brokers to collaboratively handle the increased load.

### Explain the role of the Kafka Producer API.

The role of Kafka’s Producer API is to wrap the two producers – kafka.producer.SyncProducer and the kafka.producer.async.AsyncProducer. The goal is to expose all the producer functionality through a single API to the client.

### What is the main difference between Kafka and Flume?

Even though both are used for real-time processing, Kafka is scalable and ensures message durability.


### What is the difference between partition and replica of a topic in Kafka cluster?

**Partitions**: A single piece of a Kafka topic. The number of partitions is configurable on a per topic basis. More partitions allow for great parallelism when reading from the topics. The number of partitions determines how many consumers you have in a consumer group. This partition number is somewhat hard to determine until you know how fast you are producing data and how fast you are consuming the data. If you have a topic that you know will be high volume, you will need to have more partitions.

**Replicas**: These are copies of the partitions. They are never written to or read. Their only purpose is for data redundancy. If your topic has n replicas, n-1 brokers can fail before there is any data loss. Additionally, you cannot have a topic with a replication factor greater than the number of brokers that you have.

### What is Geo-Replication in Kafka?
```Kafka MirrorMaker``` provides geo-replication support for your clusters. With MirrorMaker, messages are replicated across multiple datacenters or cloud regions. You can use this in active/passive scenarios for backup and recovery, or inactive/active scenarios to place data closer to your users, or support data locality requirements.

### What is the benefits of Apache Kafka over the traditional techniques

Apache Kafka has following benefits above traditional messaging technique:

* **Fast**: A single Kafka broker can serve thousands of clients by handling megabytes of reads and writes per second
* **Scalable**: Data are partitioned and streamlined over a cluster of machines to enable larger data
* **Durable**: Messages are persistent and is replicated within the cluster to prevent data loss
* **Distributed by Design**: It provides fault tolerance guarantees and durability

### How does the process of Assigning partitions to broker works?

When a consumer wants to join a group, it sends a JoinGroup request to the group coordinator. The first consumer to join the group becomes the group leader. The leader receives a list of all consumers in the group from the group coordinator and is responsible for assigning a subset of partitions to each consumer. It uses an implementation of PartitionAssignor to decide which partitions should be handled by which consumer.

After deciding on the partition assignment, the consumer group leader sends the list of assignments to the Group Coordinator, which sends this information to all the consumers. Each consumer only sees his own assignment—the leader is the only client process that has the full list of consumers in the group and their assignments. This process repeats every time a rebalance happens.

### What is Rebalancing in Kafka?

Rebalancing is the process where a group of consumer instances (belonging to the same group) co-ordinate to own a mutually exclusive set of partitions of topics that the group is subscribed to. 

At the end of a successful rebalance operation for a consumer group, every partition for all subscribed topics will be owned by a single consumer instance within the group. The way rebalancing works is as follows. Every broker is elected as the coordinator for a subset of the consumer groups. The co-ordinator broker for a group is responsible for orchestrating a rebalance operation on consumer group membership changes or partition changes for the subscribed topics. It is also responsible for communicating the resulting partition ownership configuration to all consumers of the group undergoing a rebalance operation.

### What is a partition in Kafka?

Kafka topics are divided into a number of partitions. Partitions allow you to parallelize a topic by splitting the data in a particular topic across multiple brokers. Each partition can be placed on a separate machine to allow for multiple consumers to read from a topic in parallel. Consumers can also be parallelized so that multiple consumers can read from multiple partitions in a topic allowing for very high message processing throughput.

Each message within a partition has an identifier called its *offset*. The offset is used to order the messages as an immutable sequence. Kafka maintains this message ordering for you. Consumers can read messages starting from a specific offset and are allowed to read from any offset point they choose, allowing consumers to join the cluster at any point in time they see fit. Given these constraints, each specific message in a Kafka cluster can be uniquely identified by a tuple consisting of the message’s topic, partition, and offset within the partition.

### How to uniquely identify a message in a Kafka cluster

By a tuple consisting of the message’s topic, partition, and offset within the partition.

### When does rebalancing happens?

Every consumer in a consumer group is assigned one or more topic partitions exclusively, and rebalance is the re-assignment of partition ownership among consumers. A rebalance happens when:

* A consumer JOINS the group
* A consumer SHUTS DOWN cleanly
* A consumer is considered DEAD by the group coordinator. This may happen after a crash or when the consumer is busy with a long-running processing, which means that no heartbeats has been sent in the meanwhile by the consumer to the group coordinator within the configured session interval
* New partitions are added.

### Differences between Group Coordinator and Group Leader. Their role during Rebalance

* **Group Coordinator**: One of the brokers in the cluster
* **Group Leader**: The first consumer that joins the group.

During Rebalance:

* The leader receives a list of all consumers in the group from the group coordinator (this will include all consumers that sent a heartbeat recently and which are therefore considered alive) and is responsible for assigning a subset of partitions to each consumer.

* After deciding on the partition assignment (Kafka has a couple built-in partition assignment policies), the group leader sends the list of assignments to the group coordinator, which sends this information to all the consumers.

///////////////////////

More about rebalancing... this part may be taking out from the interview questions

Consumer rebalance decide which consumer is responsible for which subset of all available partitions for some topic(s). For example, you might have a topic with 20 partitions and 10 consumers; at the end of a rebalance, you might expect each consumer to be reading from 2 partitions. If you shut down 10 of those consumers, you might expect each consumer to have 1 partitions after a rebalance has completed. Consumer rebalance is dynamic partition assignment which can handle automatically by Kafka.

A Group Coordinator is one of broker responsible to communicate with consumers to achieve rebalances between consumer.In earlier version Zookeeper stored metadata details but latest version it store on brokers.Consumer coordinator receive heartbeat and polling from all consumers of consumer group so he aware about each consumer heartbeat and manager their offset on partitions.

Group Leader: One of consumer of Consumer Group work as group leader which is chosen by Group coordinator and will responsible for making partition assignment decision on behalf of all consumers in a group.

Rebalance Scenario:

Consumer Group subscribes to any topics
A Consumer instance could not able to send heart beat with session.heart.beat time interval.
Consumer long process exceed poll timeout

Consumer of Consumer group through exception

New partition added.

Scaling Up and Down consumer . Added new consumer or remove existing consumer manually for

Consumer Rebalance

Consumer rebalance initiated when consumer requests to join a group or leaves a group. The Group Leader receive a list of all active consumer from the Group Coordinator. Group Leader decide partition(s) assigned to each consumer by using PartitionAssigner. Once Group Leader finalize partition assignment it send assignments list to Group Coordinator which send back these information to all consumer. Group only send applicable partitions to their consumer not other consumer assigned partitions. Only Group Leader aware about all consumer and its assigned partitions. After the rebalance is complete, consumers start sending Heartbeat to Group Coordinator that its alive. Consumers send a OffsetFetch request to the Group Coordinator to get last committed offsets for their assigned partitions. Consumers start consuming messaged for newly assigned partition.

State Management

While rebalancing, Group coordinator set its state to Rebalance and wait all consumer to re-join the group.

When the Group start rebalancing , the group coordinator first switches its state to rebalance so that all interacting consumers are notified to rejoin the group. Once rebalance completed Group coordinator create new generation ID and notified to all consumers and group proceed to sync stage where consumers send sync request and go to wait until group Leader finish generating new assign partition.Once consumers received new assigne partition they moved to stable stage.

enter image description here

Static Membership

Thies rebalancing is quite heavy operation as it required to stop all consumer and wait to get new assigned partition. On each rebalance always create new generation id means refresh everything. To solve this overhead Kafka 2.3+ introduced Static Membership to reduce unnecessary Rebalance. KIP-345

In Static Membership consumer state will persist and on Rebalance the same assignment will get apply. It uses new group.instance.id to persist member identity. So even in worst case scenario member id get reshuffle to assigne new partition but still same consumer instance id will get same partition assignment

instanceId: A, memberId: 1, assignment: {0, 1, 2}
instanceId: B, memberId: 2, assignment: {3, 4, 5}
instanceId: C, memberId: 3, assignment: {6, 7, 8}
And after the restart:

instanceId: A, memberId: 4, assignment: {0, 1, 2}
instanceId: B, memberId: 2, assignment: {3, 4, 5}
instanceId: C, memberId: 3, assignment: {6, 7, 8}   

/////////////////////////
Source [Already in the list below: https://stackoverflow.com/questions/38024514/understanding-kafka-topics-and-partitions]

**1 - When a producer is producing a message - It will specify the topic it wants to send the message to, is that right? Does it care about partitions?**

By default, the producer doesn't care about partitioning. You have the option to use a customized partitioner to have a better control, but it's totally optional. Then three possible scenarios are:

* **Partition Id**, if it is specified within the message (By producer)
* **Message Key % num partitions**, if no partition id is mentioned
* **Round Robin Algorithm**, if neither *partition id* nor *message key* are available in message, that is only value is available

**2 - When a consumer is running - Does it specify its group id so that it can be part of a cluster of consumers of the same topic or several topics that this group of consumers is interested in?**

Consumers join a consumer group to share load, you specify this by configuring **group.id**. In case the consumer is alone it will create its own group. It can not happen that two consumers in the same group will ever receive the same message.

There is a case, when you may be ussing the simple assignment API, where you don't need to store offsets in Kafka. Check more here: [https://docs.confluent.io/current/clients/consumer.html#configuration]

**THIS CAN BE REMOVED OR REFORMULATED AT LEAST**
**3 - Does each consumer group have a corresponding partition on the broker or does each consumer have one?**

Neither. All consumers in a consumer group are assigned a set of partitions, under two conditions: no two consumers in the same group have any partition in common - and the consumer group as a whole is assigned every existing partition.

Opt2:
In one consumer group, each partition will be processed by one consumer only. These are the possible scenarios:

* Number of **consumers** is **LESS THAN** number of topic **partitions**, then multiple partitions can be assigned to one of the consumer in the group

<img src="/ignacio-alorre/Kafka/blob/master/_img/partitions/kaf1.png" alt="kaf1" width="300"/>

* Number of **consumers** **SAME** as number of topic **partitions**, then partition and consumer mapping can one to one

<img src="/ignacio-alorre/Kafka/blob/master/_img/partitions/kaf2.png" alt="kaf2" width="300"/>

* Number of consumers is higher than number of topic partitions, then partition and consumer mapping can be as seen below (basically con consumer will remain idle)

<img src="/ignacio-alorre/Kafka/blob/master/_img/partitions/kaf3.png" alt="kaf3" width="300"/>


**This one better delete**
**4 - Are the partitions created by the broker, therefore not a concern for the consumers?**

They're not, but you can see from 3 that it's totally useless to have more consumers than existing partitions, so it's your maximum parallelism level for consuming.

**5 - Since this is a queue with an offset for each partition, is it responsibility of the consumer to specify which messages it wants to read? Does it need to save its state?**

Yes, consumers save an offset per topic per partition. This is totally handled by Kafka, no worries about it.

Kafka (to be specific Group Coordinator) takes care of the offset state by producing a message to an internal __consumer_offsets topic, this behavior can be configurable to manual as well by setting enable.auto.commit to false. In that case consumer.commitSync() and consumer.commitAsync() can be helpful for managing offset.

More about Group Coordinator:

* It's one of the elected broker in the cluster from Kafka server side.
* Consumers interact with Group Coordinator for offset commits and fetch requests.
* Consumer sends periodic heartbeats to Group Coordinator.

**6 - What happens when a message is deleted from the queue? - For example: The retention was for 3 hours, then the time passes, how is the offset being handled on both sides?**

If a consumer ever request an offset not available for a partition on the brokers (for example, due to deletion), it enters an error mode, and ultimately reset itself for this partition to either the most recent or the oldest message available (depending on the auto.offset.reset configuration value), and continue working.

**another option

If any consumer starts after retention period, messages will be consumed as per auto.offset.reset configuration which could be latest/earliest. technically it's latest(start processing new messages) because all the messages got expired by that time and retention is topic level configuration.

//////////////////////////

////////////////

------------------- 2 ------------

### How to determine the number of Partitions for a Topic in Kafka?



////////////////////

Sources:

* https://www.edureka.co/blog/interview-questions/top-apache-kafka-interview-questions-for-beginners/ [Unfinished]
----
To add:
* https://intellipaat.com/blog/interview-question/kafka-interview-questions/
* https://data-flair.training/blogs/kafka-interview-questions/
* https://www.educba.com/kafka-interview-questions/
* https://www.janbasktraining.com/blog/kafka-interview-questions-answers/
* https://stackoverflow.com/questions/30988002/what-does-rebalancing-mean-in-apache-kafka-context


More about Understanding Kafka
* https://sookocheff.com/post/kafka/kafka-in-a-nutshell/
* https://stackoverflow.com/questions/38024514/understanding-kafka-topics-and-partitions