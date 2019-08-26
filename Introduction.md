Kafka is a distributed, partitioned, replicated commit log service. It provides the functionality of a messaging system, but with a unique design.

**Basic messaging terminology**

* Kafka maintains feeds of messages in categories called ```topics```
* We'll call processes that publish messages to a Kafka topic ```producers```
* We'll call processes that subscribe to topics and process the feed of published messages ```consumers```
* Kafka is run as a cluster compised of one or more servers, each of which is called a ```broker```

At a high level, producers send messages over the network to the Kafka cluster which in turns serves them up to consumers like this:

<img src="/ignacio-alorre/Kafka/blob/master/_img/intro/kf1.png" alt="kf1" width="350"/>

Communication between the clients and servers is done with a simple, high-performance, language agnostic [TCP protocol](https://cwiki.apache.org/confluence/display/KAFKA/A+Guide+To+The+Kafka+Protocol).


### Topics and Logs

A topic is a category or feed name to which messages are published. For each topic, the ```Kafka``` cluster maintains a partitioned log that looks like this:

<img src="/ignacio-alorre/Kafka/blob/master/_img/intro/kf2.png" alt="kf2" width="400"/>

Each partition is an ordered, immutable sequence of messages that is continually appended to/a commit log. The messages in the partitions are each assigned a sequential id number called the offset that uniquely identifies each message within the partition.

The **Kafka cluster retains all published messages, whether or not they have been consumed**, for a configurable period of time. For example if the log retention is set to two days, then for the two days after a message is published it is available for consumption, after which it will be discarded to free up space. Kafka's performance is effectively constant with respect to data size, so retaining lots of data is not a problem.

In fact the **only metadata retained on a per-consumer** basis is the position of the consumer in the log, called the **offset**. This offset is controlled by the consumer: **normally a consumer will advance its offset linearly as it reads messages**, but in fact the position is controlled by the consumer and it can consume messages in any order it likes. For example a consumer can reset to an older offset to reprocess.

This combination of features means that Kafka consumers are very cheap, they can come and go without much impact on the cluster or on other consumers. For example, you can use our command line tools to "tail" the contents of any topic without changing what is consumed by any existing consumers.

The partitions in the log serve several purposes:

* They **allow the log to scale beyond a size** that will fit on a **single server**. **Each individual partition must fit on the servers that host it**, but a topic may have many partitions so it can handle an arbitrary amount of data. 
* They act as the **unit of parallelism**.

### Distribution

The **partitions** of the log **are distributed over the servers in the Kafka cluster** with each server handling data and requests for a share of the partitions. **Each partition** is **replicated across a configurable number of servers** for **fault tolerance**.

* **Each partition has one server which acts as the ```leader```** and **zero or more** servers which act as **```followers```**. The **```leader``` handles** all **read and write requests for the partition** while the **```followers```** passively replicate the **```leader```**. 
* If the **leader fails**, **one** of the **followers** will automatically **become** the new **leader**. 
* **Each server** acts as a **leader for** some of **its partitions** and a **follower for others** so load is well balanced within the cluster.

### Producers

Producers **publish data to the topics** of their choice. The producer is **responsible** for choosing which message to **assign** to which **partition within the topic**. This **can be done in a round-robin fashion** simply to **balance load OR** it can be done **according** to some **semantic partition function** (say based on **some key** in the message). 

### Consumers

Messaging traditionally has two models: [https://en.wikipedia.org/wiki/Message_queue](queuing) and [https://en.wikipedia.org/wiki/Publish%E2%80%93subscribe_pattern](publish-subscribe). 

* **queuing**: a pool of consumers may read from a server and each message goes to one of them
* **publish-subscribe**: the message is broadcast to all consumers. 

Kafka offers a single consumer abstraction that generalises both of these: **the ```consumer group```**.

* **```Consumers```** **label themselves** with a **consumer group name**
* **Each message** published to a **```topic```** is **delivered to one consumer instance within** each **subscribing ```consumer group```**. 
* **Consumer instances** **can be** in **separate processes** or on **separate machines**.

Possible messaging models depending on consumers distribution among consumer groups:

* If **all** the **consumer instances** have the **same consumer group**, then this works just like a traditional **queue** balancing load over the consumers.
* If **all** the **consumer instances** have **different consumer groups**, then this works like **publish-subscribe** and all messages are broadcast to all consumers.
* More commonly, however, we have found that **topics have a small number of consumer groups, one for each "logical subscriber"**. **Each group** is **composed** of **many consumer instances for scalability and fault tolerance**. This is nothing more than publish-subscribe semantics where the subscriber is cluster of consumers instead of a single process.


<img src="/ignacio-alorre/Kafka/blob/master/_img/intro/kf3.png" alt="kf3" width="400"/><br>
_A two server Kafka cluster hosting four partitions (P0-P3) with two consumer groups. Consumer group A has two consumer instances and group B has four._<br><br>

Kafka has stronger ordering guarantees than a traditional messaging system, too.

A traditional queue retains messages in-order on the server, and if multiple consumers consume from the queue then the server hands out messages in the order they are stored. However, **although** the **server hands out messages in order**, the **messages are delivered asynchronously to consumers**, so they **may arrive out of order on different consumers**. This effectively means the **ordering** of the messages is **lost** in the **presence of parallel consumption**. Messaging systems often work around this by having a notion of "exclusive consumer" that allows only one process to consume from a queue, but of course this means that there is no parallelism in processing.

Kafka does it better. By having a notion of parallelism (the partition within the topics), **Kafka** is able to **provide** both **ordering guarantees** and **load balancing** over a pool of consumer processes. This is **achieved** by **assigning** the **partitions in the topic** to the **consumers** in the **consumer group** so that **each partition is consumed by exactly one consumer in the group**. By doing this we **ensure** that the **consumer** is the **only reader of that partition** and **consumes** the **data in order**. Since there are many partitions this still balances the load over many consumer instances. Note however that there **cannot be more consumer instances in a consumer group than partitions**.

**Kafka only provides a total order over messages within a partition, not between different partitions in a topic**. Per-partition ordering combined with the ability to partition data by key is sufficient for most applications. However, if you require a total order over messages this can be achieved with a topic that has only one partition, though this will mean only one consumer process per consumer group.

### Guarantees

At a high-level Kafka gives the following guarantees:

* **Messages** **sent** by a **producer** to a **particular topic partition** will be **appended in the order they are sent**. That is, if a **message M1** is **sent** by the **same producer** as a **message M2**, and **M1 is sent first**, then **M1** will have a **lower offset than M2** and **appear earlier in the log**.

* A **consumer** instance **sees messages** in the **order they are stored in the log**.

* For a **topic** with **replication factor N**, we will **tolerate** up to **N-1 server failures without losing any messages** committed to the log.


Sources:

* https://kafka.apache.org/090/documentation.html