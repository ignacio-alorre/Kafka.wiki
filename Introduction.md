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

**Distribution**

The **partitions** of the log **are distributed over the servers in the Kafka cluster** with each server handling data and requests for a share of the partitions. **Each partition** is **replicated across a configurable number of servers** for **fault tolerance**.

* **Each partition has one server which acts as the ```leader```** and **zero or more** servers which act as **```followers```**. The **```leader``` handles** all **read and write requests for the partition** while the **```followers```** passively replicate the **```leader```**. 
* If the **leader fails**, **one** of the **followers** will automatically **become** the new **leader**. 
* **Each server** acts as a **leader for** some of **its partitions** and a **follower for others** so load is well balanced within the cluster.


Sources:

* https://kafka.apache.org/090/documentation.html