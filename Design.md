### [Motivation](https://kafka.apache.org/documentation/#majordesignelements)

We designed Kafka to be able to act as a unified platform for handling all the real-time data feeds a large company might have. To do this we had to think through a fairly broad set of use cases.

* It would have to have high-throughput to support high volume event streams such as real-time log aggregation.

* It would need to deal gracefully with large data backlogs to be able to support periodic data loads from offline systems.

* It also meant the system would have to handle low-latency delivery to handle more traditional messaging use-cases.

We wanted to support partitioned, distributed, real-time processing of these feeds to create new, derived feeds. This motivated our partitioning and consumer model.

Finally in cases where the stream is fed into other data systems for serving, we knew the system would have to be able to guarantee fault-tolerance in the presence of machine failures.

Supporting these uses led us to a design with a number of unique elements, more akin to a database log than a traditional messaging system. We will outline some elements of the design in the following sections.

### [Persistence](https://kafka.apache.org/documentation/#persistence)

Kafka relies heavily on the filesystem for storing and caching messages. There is a general perception that "disks are slow" which makes people skeptical that a persistent structure can offer competitive performance. In fact disks are both much slower and much faster than people expect depending on how they are used; and a properly designed disk structure can often be as fast as the network.

<u>**Constant Time Suffices**</u>

The persistent data structure used in messaging systems are often a per-consumer queue with an associated BTree or other general-purpose random access data structures to maintain metadata about messages. BTrees are the most versatile data structure available, and make it possible to support a wide variety of transactional and non-transactional semantics in the messaging system. They do come with a fairly high cost, though: Btree operations are O(log N). 

Normally O(log N) is considered essentially equivalent to constant time, but this is not true for disk operations. Disk seeks come at 10 ms a pop, and each disk can do only one seek at a time so parallelism is limited. Hence even a handful of disk seeks leads to very high overhead. Since storage systems mix very fast cached operations with very slow physical disk operations, the observed performance of tree structures is often superlinear as data increases with fixed cache--i.e. doubling your data makes things much worse than twice as slow.

Intuitively a persistent queue could be built on simple reads and appends to files as is commonly the case with logging solutions. This structure has the advantage that all operations are O(1) and reads do not block writes or each other. This has obvious performance advantages since the performance is completely decoupled from the data size (one server can now take full advantage of a number of cheap, low-rotational speed 1+TB SATA drives). Though they have poor seek performance, these drives have acceptable performance for large reads and writes and come at 1/3 the price and 3x the capacity.

**Having access to virtually unlimited disk space without any performance penalty** means that we can provide some features not usually found in a messaging system. For example, in Kafka, **instead** of attempting to **delete messages** as soon as they are **consumed**, we can **retain messages** for a relatively **long period (say a week)**. This leads to a **great deal of flexibility for consumers**, as we will describe.

<u>**Efficiency**</u>

We discussed disk efficiency in the previous section. Once poor disk access patterns have been eliminated, there are two common causes of inefficiency in this type of system: too many small I/O operations, and excessive byte copying.

* **The small I/O operations problem** happens both between the client and the server and in the server's own persistent operations. To avoid this, **Kafka protocol is built around a "message set" abstraction that naturally groups messages together**. This allows network requests to group messages together and **amortize the overhead of the network roundtrip** rather than sending a single message at a time. The **server** in turn **appends chunks of messages to its log in one go**, and the **consumer fetches large linear chunks at a time**. This simple optimization produces orders of magnitude speed up. **Batching leads to larger network packets, larger sequential disk operations, contiguous memory blocks**, and so on, all of which allows Kafka to turn a bursty stream of random message writes into linear writes that flow to the consumers.

* **Byte copying**. At low message rates this is not an issue, but under load the impact is significant. To **avoid this** we employ a **standardized binary message format** that is **shared by the producer, the broker, and the consumer** (so **data chunks** can be **transferred without modification** between them).

The **message log maintained by the broker is itself just a directory of files**, each **populated** by a **sequence of message** sets that **have been written to disk** in the same **format used** by the **producer and consumer**. Maintaining this common format allows optimization of the most important operation: network transfer of persistent log chunks. Modern unix operating systems offer a highly optimized code path for transferring data out of pagecache to a socket; in Linux this is done with the sendfile system call.

To understand the impact of sendfile, it is important to understand the common data path for transfer of data from file to socket:

1. The operating system reads data from the disk into pagecache in kernel space
2. The application reads the data from kernel space into a user-space buffer
3. The application writes the data back into kernel space into a socket buffer
4. The operating system copies the data from the socket buffer to the NIC buffer where it is sent over the network

This is clearly inefficient, there are four copies and two system calls. Using sendfile, this re-copying is avoided by allowing the OS to send the data from pagecache to the network directly. So in this optimized path, only the final copy to the NIC buffer is needed.

We **expect** a common **use case** to be **multiple consumers on a topic**. Using the **zero-copy optimization** above, **data is copied** into **pagecache** exactly **once** and **reused on each consumption** instead of being stored in memory and copied out to user-space every time it is read. This **allows messages to be consumed at a rate that approaches the limit of the network connection**.

This combination of pagecache and sendfile means that on a Kafka cluster where the consumers are mostly caught up you will see no read activity on the disks whatsoever as they will be serving data entirely from cache.

For more background on the sendfile and zero-copy support in Java, see this [article](https://developer.ibm.com/articles/j-zerocopy/).

<u>**End-to-end Batch Compression**</u>

In some cases the bottleneck is actually not CPU or disk but network bandwidth. This is particularly true for a **data pipeline** that needs to **send messages between data centers over a wide-area network**. Of course, the **user** can always **compress** its **messages** one at a time without any support needed from Kafka, but this can **lead to very poor compression ratios as** much of the **redundancy** is **due** to **repetition between messages of the same type** (e.g. **field names in JSON** or **user agents in web logs** or common string values). **Efficient compression requires compressing multiple messages together rather than compressing each message individually**.

Kafka supports this with an efficient batching format. A **batch of messages** can be clumped together **compressed and sent to the server in this form**. This **batch of messages** will be written in **compressed form** and will **remain compressed in the log** and will only be **decompressed by the consumer**.

Kafka supports GZIP, Snappy, LZ4 and ZStandard compression protocols. More details on compression can be found [here](https://cwiki.apache.org/confluence/display/KAFKA/Compression).

### [The Producer](https://kafka.apache.org/documentation/#theproducer)

<u>**Load balancing**</u>

The **producer sends data** directly to the **broker** that is the **leader** for the partition without any intervening routing tier. To help the producer do this **all Kafka nodes can answer** a request for metadata about **which servers are alive** and where the **leaders for the partitions of a topic** are at any given time to allow the producer to appropriately direct its requests.

The **client controls** which **partition it publishes messages to**. This **can be** done at **random**, implementing a kind of **random load balancing**, or it can be done by some **semantic partitioning function**. We expose the interface for semantic partitioning by **allowing the user to specify a key to partition by** and using this to hash to a partition (there is also an option to override the partition function if need be). **For example if the key** chosen was a **user_id** then **all data** for a **given user would be sent to the same partition**. This in turn will allow consumers to make locality assumptions about their consumption. This style of partitioning is explicitly designed to allow locality-sensitive processing in consumers.

<u>**Asynchronous send**</u>

Batching is one of the big drivers of efficiency, and to **enable batching** the **Kafka producer** will attempt to **accumulate data in memory** and to **send out larger batches in a single request**. The **batching** can be **configured** to accumulate no more than a fixed number of messages and to **wait no longer than some fixed latency** bound (say 64k or 10 ms). This **allows the accumulation** of **more bytes to send, and few larger I/O operations on the servers**. This **buffering** is **configurable** and gives a mechanism to **trade off a small amount of additional latency for better throughput**.

Details on [configuration](https://kafka.apache.org/documentation/#producerconfigs) and the [api](http://kafka.apache.org/082/javadoc/index.html?org/apache/kafka/clients/producer/KafkaProducer.html) for the producer.


### [The Consumer](https://kafka.apache.org/documentation/#theconsumer)

The Kafka consumer works by issuing **"fetch" requests to the brokers leading the partitions it wants to consume**. The **consumer specifies** its **offset in** the **log** with each request and **receives back a chunk of log beginning from that position**. The consumer thus has significant **control over this position and can rewind it to re-consume data** if need be.

<u>**Push vs. Pull**</u>

An initial question we considered is whether consumers should pull data from brokers or brokers should push data to the consumer. In this respect Kafka follows a combined design, where data is pushed to the broker from the producer and pulled from the broker by the consumer. A push-based system has difficulty dealing with diverse consumers as the broker controls the rate at which data is transferred. 

The goal is generally for the consumer to be able to consume at the maximum possible rate; unfortunately, in a push system this means the consumer tends to be overwhelmed when its rate of consumption falls below the rate of production. A pull-based system has the nicer property that the consumer simply falls behind and catches up when it can. This can be mitigated with some kind of backoff protocol by which the consumer can indicate it is overwhelmed, but getting the rate of transfer to fully utilize (but never over-utilize) the consumer is trickier than it seems.

Another **advantage** of a **pull-based system** is that it lends itself to **aggressive batching of data sent to the consumer**. A **push-based system** must **choose** to either **send a request immediately or accumulate more data** and then send it later **without knowledge** of whether the **downstream consumer will be able** to immediately **process** it. If tuned for low latency, this will result in sending a single message at a time only for the transfer to end up being buffered anyway, which is wasteful. A **pull-based design** fixes this as the **consumer always pulls all available messages after its current position in the log** (or up to some configurable max size). So one gets optimal batching without introducing unnecessary latency.

The **deficiency of a naive pull-based system** is that if the **broker has no data** the **consumer** may **end up polling in a tight loop**, effectively busy-waiting for data to arrive. **To avoid this** we have **parameters** in our **pull request** that **allow** the **consumer request to block in a "long poll"** waiting until data arrives (and optionally waiting until a given number of bytes is available to ensure large transfer sizes).

<u>**Consumer Position**</u>

Keeping track of what has been consumed is one of the key performance points of a messaging system. In Kafka our **topic is divided into a set of totally ordered partitions**, **each** of which is **consumed by** exactly **one consumer within each subscribing consumer group** at any given time. This means that the **position of a consumer** in each partition is just a **single integer**, the **offset of the next message to consume**. This makes the state about what has been consumed very small, **just one number for each partition**. This **state** can be **periodically checkpointed**. This makes the equivalent of message acknowledgements very cheap.

There is a side benefit of this decision. A **consumer can** deliberately **rewind back to an old offset and re-consume data**. This violates the common contract of a queue, but turns out to be an essential feature for many consumers. For example, if the consumer code has a bug and is discovered after some messages are consumed, the consumer can re-consume those messages once the bug is fixed.

<u>**Offline Data Load**</u>

Scalable persistence allows for the possibility of consumers that only periodically consume such as batch data loads that periodically bulk-load data into an offline system such as Hadoop or a relational data warehouse.
In the case of Hadoop we parallelize the data load by splitting the load over individual map tasks, one for each node/topic/partition combination, allowing full parallelism in the loading. Hadoop provides the task management, and tasks which fail can restart without danger of duplicate data—they simply restart from their original position.

### Message Delivery Semantics

Now that we understand a little about how producers and consumers work, let's discuss the semantic guarantees Kafka provides between producer and consumer. Clearly there are multiple possible message delivery guarantees that could be provided:

* _**At most once**_: Messages may be lost but are never redelivered.
* _**At least once**_: Messages are never lost but may be redelivered.
* _**Exactly once**_: Each message is delivered once and only once. Desired scenario

It's worth noting that this breaks down into two problems: the **durability guarantees for publishing a message** and the **guarantees when consuming a message**.

Kafka's semantics are straight-forward. **When publishing a message** we have a notion of the **message being "committed" to the log**. Once a published message is committed it **will not be lost as long as one broker that replicates the partition to which this message was written remains "alive"**. For now let's assume a perfect, lossless broker and try to understand the guarantees to the producer and consumer. **If a producer attempts to publish a message and experiences a network error it cannot be sure if this error happened before or after the message was committed**.

* Prior to 0.11.0.0: If a **producer failed to receive** a **response** indicating that a message was **committed**, it had little choice but to **resend the message**. This provides **at-least-once delivery semantics** since the message may be written to the log again during resending if the original request had in fact succeeded. 

* Since 0.11.0.0: The Kafka **producer** also **supports** an **idempotent** delivery option which **guarantees** that **resending will not result in duplicate entries in the log**. To achieve this, the **broker assigns each producer an ID and deduplicates messages using a sequence number that is sent by the producer along with every message**. **Also** beginning with 0.11.0.0, the **producer** supports the ability to **send messages to multiple topic partitions** using transaction-like semantics: i.e. either all messages are successfully written or none of them are. The main use case for this is exactly-once processing between Kafka topics (described below).

Not all use cases require such strong guarantees. For uses which are latency sensitive we allow the producer to specify the durability level it desires. If the producer specifies that it wants to wait on the message being committed this can take on the order of 10 ms. However the producer can also specify that it wants to perform the send completely asynchronously or that it wants to wait only until the leader (but not necessarily the followers) have the message.


Now let's describe the semantics from the point-of-view of the consumer. **All replicas have the exact same log with the same offsets**. The consumer controls its position in this log. If the consumer never crashed it could just store this position in memory, but **if the consumer fails and we want this topic partition to be taken over by another process, the new process will need to choose an appropriate position from which to start processing**. Let's say the consumer reads some messages -- it has several options for processing the messages and updating its position:

1. It can **read the messages, then save its position in the log, and finally process the messages**. In this case there is a possibility that the **consumer process crashes after saving its position but before saving the output of its message processing**. In this case the **new process** that took over processing would **start at the saved position** even though a few messages prior to that position had not been processed. This corresponds to **"at-most-once"** semantics as in the case of a consumer failure messages may not be processed (ensure no duplicates).

2. It can **read the messages, process the messages, and finally save its position**. In this case there is a possibility that the **consumer process crashes after processing messages but before saving its position**. In this case when the **new process** takes over the **first few messages it receives will already have been processed**. This corresponds to the **"at-least-once"** semantics in the case of consumer failure. In **many cases messages have a primary key and so the updates are idempotent** (receiving the same message twice just overwrites a record with another copy of itself).


**Replication**

Kafka **replicates the log for each topic's partitions** across a configurable number of servers (you can set this replication factor on a topic-by-topic basis). This **allows automatic failover** to these **replicas when a server in the cluster fails** so messages remain available in the presence of failures.

The **unit of replication is the topic partition**. Under **non-failure conditions**, each **partition in Kafka has a single leader and zero or more followers**. The **total number of replicas** including the leader constitute the **replication factor**. **All reads and writes go to the leader of the partition**. 

**Typically, there are many more partitions than brokers** and the **leaders are evenly distributed among brokers**. The **logs on the followers are identical to the leader's log, that is all have the same offsets and messages in the same order** (though, of course, at any given time the leader may have a few as-yet unreplicated messages at the end of its log).

Followers consume messages from the leader just as a normal Kafka consumer would and apply them to their own log. Having the followers pull from the leader has the nice property of allowing the follower to naturally batch together log entries they are applying to their log.

As with most distributed systems automatically handling failures requires having a precise definition of **what does it mean for a node to be "alive"**. For Kafka node liveness has two conditions

1. A **node** must be able to **maintain its session with ZooKeeper** (via ZooKeeper's heartbeat mechanism)
2. If it is a **follower** it must **replicate the writes happening on the leader** and not fall "too far" behind

We refer to nodes satisfying these two conditions as being "in sync" to avoid the vagueness of "alive" or "failed". The leader keeps track of the set of "in sync" nodes. **If a follower dies, gets stuck, or falls behind, the leader will remove it from the list of in sync replicas**. The determination of stuck and lagging replicas is controlled by the replica.lag.time.max.ms configuration.

We can now more precisely define that a message is considered committed when all in sync replicas for that partition have applied it to their log. Only committed messages are ever given out to the consumer. This means that the consumer need not worry about potentially seeing a message that could be lost if the leader fails.

Producers, on the other hand, have the option of either waiting for the message to be committed or not, depending on their preference for tradeoff between latency and durability.

<u>**Replicated Logs: Quorums, ISRs, and State Machines**</u>

At its heart a **Kafka partition is a replicated log**. A replicated log models the process of coming into consensus on the order of a series of values (generally numbering the log entries 0, 1, 2, ...). In Kafka the leader chooses the order and as long as the leader remains alive, all followers need to only copy the values and ordering the leader chooses.

When the leader does die we need to choose a new leader from among the followers. But followers themselves may fall behind or crash so we must ensure we choose an up-to-date follower. The **fundamental** guarantee a log replication algorithm must provide is that **if we tell** the **client a message is committed**, and the leader fails, the **new leader** we elect **must also have that message**. This yields a tradeoff: **if the leader waits for more followers to acknowledge a message before declaring it committed then there will be more potentially electable leaders**.

If you **choose** the **number of acknowledgements required** and the **number of logs that must be compared to elect a leader** such that there is **guaranteed to be an overlap**, then this **is called a Quorum**.

To choose the quorum set, **Kafka** dynamically **maintains a set of in-sync replicas (ISR)** that are **caught-up to the leader**. **Only members** of this **set** are **eligible for election as leader**. A **write to a Kafka partition is not considered committed until all in-sync replicas have received the write**. This **ISR set is persisted to ZooKeeper** whenever it changes. Because of this, any **replica in the ISR is eligible to be elected leader**. This is an important factor for Kafka's usage model where there are many partitions and ensuring leadership balance is important. With this **ISR model and f+1 replicas, a Kafka topic can tolerate f failures without losing committed messages**.

An important design improvement is that **Kafka does not require** that **crashed nodes recover with all their data intact**. It is not uncommon for replication algorithms in this space to depend on the existence of "stable storage" that cannot be lost in any failure-recovery scenario without potential consistency violations. There are two primary problems with this assumption. First, disk errors are the most common problem we observe in real operation of persistent data systems and they often do not leave data intact. Secondly, even if this were not a problem, we do not want to require the use of fsync on every write for our consistency guarantees as this can reduce performance by two to three orders of magnitude. Our protocol for allowing a replica to rejoin the ISR ensures that before rejoining, it must fully re-sync again even if it lost unflushed data in its crash.

<u>**Unclean leader election: What if they all die?**</u>

Note that **Kafka's guarantee** with respect to **data loss** is predicated on **at least one replica remaining in sync**. If all the nodes replicating a partition die, this guarantee no longer holds. There are two behaviors that could be implemented to be safe in the scenario of all replicas die:

1. Wait for a replica in the ISR to come back to life and choose this replica as the leader (hopefully it still has all its data).
2. Choose the first replica (not necessarily in the ISR) that comes back to life as the leader.

This is a simple **tradeoff between availability and consistency**:
* If we **wait for replicas in the ISR**, then we will remain **unavailable as long as those replicas are down**. If such **replicas were destroyed or their data was lost, then we are permanently down**. 
* If, on the other hand, a **non-in-sync replica comes back to life and we allow it to become leader**, then its **log becomes the source of truth** even though it is **not guaranteed to have every committed message**. By default from version 0.11.0.0, Kafka chooses the first strategy and favor waiting for a consistent replica. This behavior can be changed using configuration property unclean.leader.election.enable, to support use cases where uptime is preferable to consistency.

This dilemma is not specific to Kafka. It exists in any quorum-based scheme. For example in a majority voting scheme, if a majority of servers suffer a permanent failure, then you must either choose to lose 100% of your data or violate consistency by taking what remains on an existing server as your new source of truth.

<u>**Availability and Durability Guarantees**</u>

When writing to Kafka, **producers can choose whether they wait for the message to be acknowledged by 0,1 or all (-1) replicas**. Note that **"acknowledgement by all replicas" does not guarantee that the full set of assigned replicas have received the message**. By default, when acks=all, acknowledgement happens as soon as all the **current in-sync replicas have received the message**. For example, if a topic is configured with only two replicas and one fails (i.e., only one in sync replica remains), then writes that specify acks=all will succeed. However, these writes could be lost if the remaining replica also fails. Although this ensures maximum availability of the partition, this behavior may be undesirable to some users who prefer durability over availability. Therefore, we provide **two topic-level configurations** that can be used to **prefer message durability over availability**:

1. **Disable unclean leader election**: If **all replicas** become **unavailable**, then the **partition** will **remain unavailable until** the **most recent leader becomes available again**. This effectively **prefers unavailability over the risk of message loss**. See the previous section on Unclean Leader Election for clarification.

2. **Specify a minimum ISR size**: The **partition will only accept writes if the size of the ISR is above a certain minimum**, in order **to prevent the loss of messages that were written to just a single replica, which subsequently becomes unavailable**. This setting only takes effect if the producer uses acks=all and guarantees that the message will be acknowledged by at least this many in-sync replicas. This setting offers a trade-off between consistency and availability. A **higher setting for minimum ISR size guarantees better consistency since the message is guaranteed to be written to more replicas which reduces the probability that it will be lost. However, it reduces availability since the partition will be unavailable for writes if the number of in-sync replicas drops below the minimum threshold**.

<u>**Replica Management**</u>

The above discussion on replicated logs really covers only a single log, i.e. one topic partition. However a **Kafka cluster** will **manage hundreds or thousands of these partitions**. We attempt to **balance partitions within a cluster in a round-robin fashion to avoid clustering all partitions for high-volume topics on a small number of nodes**. Likewise we try to **balance leadership** so that **each node** is the **leader for a proportional share of its partitions**.

It is also important to optimize the **leadership election** process as that is the critical window of unavailability. A naive implementation of leader election would end up running an election per partition for all partitions a node hosted when that node failed. Instead, we **elect one of the brokers as the "controller"**. This **controller detects failures at the broker level** and is responsible for **changing the leader of all affected partitions in a failed broker**. The result is that we are able to **batch together many of the required leadership change notifications** which makes the **election process far cheaper and faster for a large number of partitions**. If the **controller fails**, one of the **surviving brokers will become the new controller**.

Sources:

* https://kafka.apache.org/documentation/#design