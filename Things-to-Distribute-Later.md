### Consumer Offset Tracking

Kafka consumer tracks the maximum offset it has consumed in each partition and has the capability to commit offsets so that it can resume from those offsets in the event of a restart.

Kafka provides the option to store all the offsets for a given consumer group in a designated broker (for that group) called the group coordinator. i.e., any consumer instance in that consumer group should send its offset commits and fetches to that group coordinator (broker)

Consumer groups are assigned to coordinators based on their group names. A consumer can look up its coordinator by issuing a ```FindCoordinatorRequest``` to any Kafka broker and reading the ```FindCoordinatorResponse``` which will contain the coordinator details. In case the coordinator moves, the consumer will need to rediscover the coordinator.

Offset commits can be done automatically or manually by consumer instance.


### Consumer Groups

A consumer group is a set of consumers which cooperate to consume data from some topics. The partitions of all the topics are divided among the consumers in the group. As new group members arrive and old members leave, the partitions are re-assigned so that each member receives a proportional share of the partitions. This is known as rebalancing the group.

One of the brokers is designated as the **Group’s Coordinator** and is responsible for managing the members of the group as well as their partition assignments. The **Coordinator** of each group is chosen from the **Leaders** of the internal offsets topic, which is used to store committed offsets. 

Basically the group’s ID is hashed to one of the partitions for this topic and the leader of that partition is selected as the coordinator. In this way, management of consumer groups is divided roughly equally across all the brokers in the cluster, which allows the number of groups to scale by increasing the number of brokers.

When the consumer starts up, it finds the coordinator for its group and sends a request to join the group. The coordinator then begins a group rebalance so that the new member is assigned its fair share of the group’s partitions. Every rebalance results in a new generation of the group.

Each member in the group must send heartbeats to the coordinator in order to remain a member of the group. If no hearbeat is received before expiration of the configured session timeout, then the coordinator will kick the member out of the group and reassign its partitions to another member.


### Topics

Topics are virtual groups of one or many partitions across Kafka brokers in a Kafka cluster.

A single Kafka broker stores messages in a partition in an ordered fashion, i.e. appends them one message after another and creates a log file.

Kafka scales topic consumption by distributing partitions among a consumer group, which is set of consumers sharing a common group identifier

For each topic, the Kafka cluster maintains a partitioned log that looks like this:

...

Each partition is an ordered immutable sequence of records that is continually appended to a structured commit log. The records in the partitions are each assigned a sequential id number called the offset that uniquely identifies each record within the partition

The Kafka cluster durably persists all published records, whether or not they have been consumed, using a configurable retention period.

The only metadata retained on a per-consumer basis is the offset or position of that consumer in the log. This offset is controlled by the consumer: normally a consumer will advance its offset linearly as it reads records, but in fact, since the position is controlled by the consumer it can consume records in any order it likes.

The partitions in the log serve several purposes. First, they allow the log to scale beyond a size that will fit on a single server. Each individual partition must fit on the servers that host it, but a topic may have many partitions so it can handle an arbitrary amount of data. They act as the unit of parallelism

### Distribution

The partitions of the log are distributed over the servers in the Kafka cluster with each server handling data and requests for a share of the partitions. Each partition is replicated across a configurable number of servers for fault tolerance.

Each partition has one server which acts as the **Leader** and zero or more servers which act as **Followers**. The leader handles all read and write requests for the partition while the followers passively replicate the leader. If the leader fails, one of the followers will automatically become the new leader. Each server acts as a leader for some of its partition and a follower for others so load is well balanced within the cluster

### Producers

Producers publish data to the topics of their choice. The producer is responsible for choosing which record to assign to which partition within the topic. This can be done in a round-robin fashion simply to balance load or it can be done according to some semantic partition function (say based on some key in the record)

### Consumers

Consumers label themselves with a consumer group name, and each record published to a topic is delivered to one consumer instance within each subscribing consumer group. Consumer instances can be in separate processes or on separate machines.

If all the consumer instances have the same consumer group, then the records will effectively be load balanced over the consumer instances

If all the consumers instances have different consumer groups, then each record will be broadcast to all the consumer processes

More commonly we find that topics have a small number of consumers groups, one for each "logical subscriber". Each group is composed of many consumer instances for scalability and fault tolerance. This is nothing more than publish-subscribe semantics where the subscriber is a cluster of consumers instead of a single process

The way consumption is implemented in Kafka is by dividing up the partitions in the log over the consumer instances so that each instance is the exclusive consumer of a "fair share" of partitions at any point in time. This process of maintaining membership in the group is handled by the Kafka protocol dynamically. If new instances join the group they will take over some partitions from other members of the group; if an instance dies, its partitions will be distributed to the remaining instances.

**Kafka only provides a total order over records within a partition**, not between different partitions in a topic. Per-partition ordering combined with the ability to partition data by key is sufficient for most applications. However, if you require a total order over records this can be achieved with a topic that has only one partition, though this will mean only one consumer process per consumer group.

### Guarantees

At a high-level Kafka gives the following guarantees:

* Messages sent by a producer to a particular topic partition will be appended in the order they are sent. That is, if a record M1 is sent by the same producer as a record M2, and M1 is sent first, then M1 will have a lower offset than M2 and appear earlier in the log
* A consumer instance sees records in the order they are stored in the log
* For a topic with replication factor N, we will tolerate up to N-1 server failures without losing any records committed to the log

### Kafka as a Storage System

Any message queue that allows publishing messages decoupled from consuming them is effectively acting as a storage system for the in-flight messages. What is different about Kafka is that it is a very good storage system

Data written to Kafka is written to disk and replicated for fault-tolerance. Kafka allows producers to wait on acknowledgement so that a write isn't considered complete until it is fully replicated and guaranteed to persist even if the server written to fails.

As a result of taking storage seriously and allowing the clients to control their read position, you can think of Kafka as a kind of special purpose distributed filesystem dedicated to high-performance, low-latency commit log storage, replication and propagation


## DESIGN

### The Producer

The producer sends data directly to the broker that is the leader for the partition without any intervening routing tier. To help the producer do this, all Kafka nodes can answer a request for metadata about which server are alive and where the leaders for the partitions of a topic are at any given time to allow the producer to appropriately direct its requests

The client controls which partition it publishes messages to. This can be done at random, implementing a kind of random load balancing, or it can be done by some semantic partitioning function. We expose the interface for semantic partitioning by allowing the user to specify a key to partition by and using this to hash to a partition (there is also an option to override the partition function if need be). For example if the key chosen was a user id then all data for a given user would be sent to the same partition. This in turn will allow consumers to make locality assumptions about their consumption. This style of partitioning is explicitly designed to allow locality-sensitive processing in consumers.

### Static Membership

Static membership aims to improve the availability of stream applications, consumer groups and other applications built on top of the group rebalance protocol. The rebalance protocol relies on the group coordinator to allocate entity ids to group members. These generated ids are ephemeral and will change when members restart and rejoin. For consumer based apps, this "dynamic membership" can cause a large percentage of tasks re-assigned to different instances during administrative operations such as code deploys, configuration updates and periodic restarts. For large state applications, shuffled tasks need a long time to recover their local states before processing and cause applications to be partially or entirely unavailable. Motivated by this observation, Kafka’s group management protocol allows group members to provide persistent entity ids. Group membership remains unchanged based on those ids, thus no rebalance will be triggered.





About rebalancing:

https://stackoverflow.com/questions/30988002/what-does-rebalancing-mean-in-apache-kafka-context#:~:text=Rebalancing%20is%20the%20process%20where,the%20group%20is%20subscribed%20to.

About a Broker going down:

https://stackoverflow.com/questions/47132158/what-happens-after-a-broker-is-down-in-a-cluster#:~:text=Kafka%20does%20not%20create%20a,replicas%20that%20are%20in%2Dsync.&text=When%20restarting%20the%20broker%2C%20it,it%20is%20the%20prefered%20replica.



About how many partitions are needed for Kafka:
https://dattell.com/data-architecture-blog/kafka-optimization-how-many-partitions-are-needed/


What happens when a broker goes down:
https://stackoverflow.com/questions/47132158/what-happens-after-a-broker-is-down-in-a-cluster#:~:text=Kafka%20does%20not%20create%20a,replicas%20that%20are%20in%2Dsync.&text=When%20restarting%20the%20broker%2C%20it,it%20is%20the%20prefered%20replica.

At most once, at least once, exactly once
https://dzone.com/articles/kafka-clients-at-most-once-at-least-once-exactly-o

############################33


A Kafka server, a Kafka broker and a Kafka node all refer to the same concept and are synonymous


**Source**
* https://docs.confluent.io/platform/current/clients/consumer.html
* https://kafka.apache.org/documentation/
* https://www.jakubkorab.net/2015/12/message-distribution-and-topic-partitioning-in-kafka.html
* http://kafka.apache.org/23/documentation.html#gettingStarted
* https://jaceklaskowski.gitbooks.io/apache-kafka/content/kafka-brokers.html