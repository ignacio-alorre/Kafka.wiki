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

**Constant Time Suffices**

The persistent data structure used in messaging systems are often a per-consumer queue with an associated BTree or other general-purpose random access data structures to maintain metadata about messages. BTrees are the most versatile data structure available, and make it possible to support a wide variety of transactional and non-transactional semantics in the messaging system. They do come with a fairly high cost, though: Btree operations are O(log N). 

Normally O(log N) is considered essentially equivalent to constant time, but this is not true for disk operations. Disk seeks come at 10 ms a pop, and each disk can do only one seek at a time so parallelism is limited. Hence even a handful of disk seeks leads to very high overhead. Since storage systems mix very fast cached operations with very slow physical disk operations, the observed performance of tree structures is often superlinear as data increases with fixed cache--i.e. doubling your data makes things much worse than twice as slow.

Intuitively a persistent queue could be built on simple reads and appends to files as is commonly the case with logging solutions. This structure has the advantage that all operations are O(1) and reads do not block writes or each other. This has obvious performance advantages since the performance is completely decoupled from the data size (one server can now take full advantage of a number of cheap, low-rotational speed 1+TB SATA drives). Though they have poor seek performance, these drives have acceptable performance for large reads and writes and come at 1/3 the price and 3x the capacity.

**Having access to virtually unlimited disk space without any performance penalty** means that we can provide some features not usually found in a messaging system. For example, in Kafka, **instead** of attempting to **delete messages** as soon as they are **consumed**, we can **retain messages** for a relatively **long period (say a week)**. This leads to a **great deal of flexibility for consumers**, as we will describe.

**Efficiency**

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

**End-to-end Batch Compression**

In some cases the bottleneck is actually not CPU or disk but network bandwidth. This is particularly true for a **data pipeline** that needs to **send messages between data centers over a wide-area network**. Of course, the **user** can always **compress** its **messages** one at a time without any support needed from Kafka, but this can **lead to very poor compression ratios as** much of the **redundancy** is **due** to **repetition between messages of the same type** (e.g. **field names in JSON** or **user agents in web logs** or common string values). **Efficient compression requires compressing multiple messages together rather than compressing each message individually**.

Kafka supports this with an efficient batching format. A **batch of messages** can be clumped together **compressed and sent to the server in this form**. This **batch of messages** will be written in **compressed form** and will **remain compressed in the log** and will only be **decompressed by the consumer**.

Kafka supports GZIP, Snappy, LZ4 and ZStandard compression protocols. More details on compression can be found [here](https://cwiki.apache.org/confluence/display/KAFKA/Compression).

### [The Producer](https://kafka.apache.org/documentation/#theproducer)

**Load balancing**

The **producer sends data** directly to the **broker** that is the **leader** for the partition without any intervening routing tier. To help the producer do this **all Kafka nodes can answer** a request for metadata about **which servers are alive** and where the **leaders for the partitions of a topic** are at any given time to allow the producer to appropriately direct its requests.

The **client controls** which **partition it publishes messages to**. This **can be** done at **random**, implementing a kind of **random load balancing**, or it can be done by some **semantic partitioning function**. We expose the interface for semantic partitioning by **allowing the user to specify a key to partition by** and using this to hash to a partition (there is also an option to override the partition function if need be). **For example if the key** chosen was a **user_id** then **all data** for a **given user would be sent to the same partition**. This in turn will allow consumers to make locality assumptions about their consumption. This style of partitioning is explicitly designed to allow locality-sensitive processing in consumers.

**Asynchronous send**

Batching is one of the big drivers of efficiency, and to **enable batching** the **Kafka producer** will attempt to **accumulate data in memory** and to **send out larger batches in a single request**. The **batching** can be **configured** to accumulate no more than a fixed number of messages and to **wait no longer than some fixed latency** bound (say 64k or 10 ms). This **allows the accumulation** of **more bytes to send, and few larger I/O operations on the servers**. This **buffering** is **configurable** and gives a mechanism to **trade off a small amount of additional latency for better throughput**.

Details on [configuration](https://kafka.apache.org/documentation/#producerconfigs) and the [api](http://kafka.apache.org/082/javadoc/index.html?org/apache/kafka/clients/producer/KafkaProducer.html) for the producer.


### [The Consumer](https://kafka.apache.org/documentation/#theconsumer)

The Kafka consumer works by issuing **"fetch" requests to the brokers leading the partitions it wants to consume**. The **consumer specifies** its **offset in** the **log** with each request and **receives back a chunk of log beginning from that position**. The consumer thus has significant **control over this position and can rewind it to re-consume data** if need be.

**Push vs. Pull**

An initial question we considered is whether consumers should pull data from brokers or brokers should push data to the consumer. In this respect Kafka follows a combined design, where data is pushed to the broker from the producer and pulled from the broker by the consumer. A push-based system has difficulty dealing with diverse consumers as the broker controls the rate at which data is transferred. 

The goal is generally for the consumer to be able to consume at the maximum possible rate; unfortunately, in a push system this means the consumer tends to be overwhelmed when its rate of consumption falls below the rate of production. A pull-based system has the nicer property that the consumer simply falls behind and catches up when it can. This can be mitigated with some kind of backoff protocol by which the consumer can indicate it is overwhelmed, but getting the rate of transfer to fully utilize (but never over-utilize) the consumer is trickier than it seems.

Another **advantage** of a **pull-based system** is that it lends itself to **aggressive batching of data sent to the consumer**. A **push-based system** must **choose** to either **send a request immediately or accumulate more data** and then send it later **without knowledge** of whether the **downstream consumer will be able** to immediately **process** it. If tuned for low latency, this will result in sending a single message at a time only for the transfer to end up being buffered anyway, which is wasteful. A **pull-based design** fixes this as the **consumer always pulls all available messages after its current position in the log** (or up to some configurable max size). So one gets optimal batching without introducing unnecessary latency.

The **deficiency of a naive pull-based system** is that if the **broker has no data** the **consumer** may **end up polling in a tight loop**, effectively busy-waiting for data to arrive. **To avoid this** we have **parameters** in our **pull request** that **allow** the **consumer request to block in a "long poll"** waiting until data arrives (and optionally waiting until a given number of bytes is available to ensure large transfer sizes).

**Consumer Position**

Keeping track of what has been consumed is one of the key performance points of a messaging system. In Kafka our **topic is divided into a set of totally ordered partitions**, **each** of which is **consumed by** exactly **one consumer within each subscribing consumer group** at any given time. This means that the **position of a consumer** in each partition is just a **single integer**, the **offset of the next message to consume**. This makes the state about what has been consumed very small, **just one number for each partition**. This **state** can be **periodically checkpointed**. This makes the equivalent of message acknowledgements very cheap.

There is a side benefit of this decision. A **consumer can** deliberately **rewind back to an old offset and re-consume data**. This violates the common contract of a queue, but turns out to be an essential feature for many consumers. For example, if the consumer code has a bug and is discovered after some messages are consumed, the consumer can re-consume those messages once the bug is fixed.

<u>**Offline Data Load**</u>

Scalable persistence allows for the possibility of consumers that only periodically consume such as batch data loads that periodically bulk-load data into an offline system such as Hadoop or a relational data warehouse.
In the case of Hadoop we parallelize the data load by splitting the load over individual map tasks, one for each node/topic/partition combination, allowing full parallelism in the loading. Hadoop provides the task management, and tasks which fail can restart without danger of duplicate data—they simply restart from their original position.

Static Membership
Static membership aims to improve the availability of stream applications, consumer groups and other applications built on top of the group rebalance protocol. The rebalance protocol relies on the group coordinator to allocate entity ids to group members. These generated ids are ephemeral and will change when members restart and rejoin. For consumer based apps, this "dynamic membership" can cause a large percentage of tasks re-assigned to different instances during administrative operations such as code deploys, configuration updates and periodic restarts. For large state applications, shuffled tasks need a long time to recover their local states before processing and cause applications to be partially or entirely unavailable. Motivated by this observation, Kafka’s group management protocol allows group members to provide persistent entity ids. Group membership remains unchanged based on those ids, thus no rebalance will be triggered.
If you want to use static membership,

Upgrade both broker cluster and client apps to 2.3 or beyond, and also make sure the upgraded brokers are using inter.broker.protocol.version of 2.3 or beyond as well.
Set the config ConsumerConfig#GROUP_INSTANCE_ID_CONFIG to a unique value for each consumer instance under one group.
For Kafka Streams applications, it is sufficient to set a unique ConsumerConfig#GROUP_INSTANCE_ID_CONFIG per KafkaStreams instance, independent of the number of used threads for an instance.
If your broker is on an older version than 2.3, but you choose to set ConsumerConfig#GROUP_INSTANCE_ID_CONFIG on the client side, the application will detect the broker version and then throws an UnsupportedException. If you accidentally configure duplicate ids for different instances, a fencing mechanism on broker side will inform your duplicate client to shutdown immediately by triggering a org.apache.kafka.common.errors.FencedInstanceIdException. For more details, see KIP-345



Sources:

* https://kafka.apache.org/documentation/#design