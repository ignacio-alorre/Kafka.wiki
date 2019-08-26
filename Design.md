### Motivation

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



Sources:

* https://kafka.apache.org/documentation/#design