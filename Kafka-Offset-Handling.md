### How does Kafka store offsets for each topic

**Unfinished**

**
Kafka store the offset commits in a topic, when consumer commit the offset, kafka publish a commit offset message to a "commit-log" topic and keep an in-memory structure that mapped group/topic/partition to the latest offset for fast retrieval. More design information could be found in this page about offset management.

Now, I want to set the offset from which I want to read from each topic, without resubscribing after every seek() and poll() from a topic.

There is a new feature about kafka admin tools to reset offset.

```scala
kafka-consumer-group.sh --bootstrap-server 127.0.0.1:9092 --group your-consumer-group **--reset-offsets** --to-offset 1 --all-topics --execute
```
**

## Offset Management API

### OffsetCommit

Saves out the consumer's position in the stream for one or more partitions. In the scala API this happens when the consumer calls ```commit()``` or in the background if ```autocommit``` is enabled. This is the position the consumer will pick up from if it crashes before its next commit()

**Request**

```
OffsetCommitRequest => ConsumerGroup [TopicName [Partition Offset Metadata]]
  ConsumerGroup => string
  TopicName => string
  Partition => int32
  Offset => int64
  Metadata => string
``` 

These fields should be mostly self explanatory, except for metadata. This is meant as a way to attach arbitrary metadata that should be committed with this offset commit. It could be the name of a file that contains state information for the processor, or a small piece of state. Basically it is just a generic string field that will be passed back to the client when the offset is fetched. 

**Response**

```
OffsetCommitResponse => [TopicName [Partition ErrorCode]]]
  ErrorCode => int16
```

## OffsetFetch

Reads back a consumer position previously written using the OffsetCommit

**Request**

```
OffsetFetchRequest => ConsumerGroup [TopicName [Partition]]
```

**Response**

```
OffsetFetchResponse => [TopicName [Partition Offset Metadata ErrorCode]]
```

## Backend storage

Kafka has moved the offset storage from ```Zookeper``` to ```Kafka Brokers```.

Zookeeper is not a good way to service a high-write load such as offset updates because zookeeper routes each write though every node and hence has no ability to partition or otherwise scale writes. We have always known this, but chose this implementation as a kind of "marriage of convenience" since we already depended on zk.

**Offset Storage Requirements**

* **High write load**: it should be okay if consumers want to commit after every message if they need to do that (it will be slower, but the system shouldn't collapse). We need to be able to horizontally scale offset writes.
* **Durability**: once an offset is written it can't be lost even if a server crashes or disappears.
* **Consistent reads**: all reads must return the last written value--no "eventual consistency" can be apparent.
* **Small data size**. A consumer-group/topic/partition/offset tuple should be no more than 64 bytes in memory even with all the inefficiencies of jvm object overhead assuming the strings are interned and a compact lookup structure. So each 1GB of memory could potentially support ~16 million entries.
* **Transactionality** across updates for multiple topic/partitions. The current implementation doesn't have this property, which is basically a bug. For example if you subscribe to N partitions in one consumer process and we mix those together into one iterator, when you call commit() it should not be possible for some of these offsets to get saved and some not as that leaves you in an inconsistent state. To fix the current implementation we would need to switch to ZK multi-write (only available in 3.4.x).


Sources:
https://cwiki.apache.org/confluence/display/KAFKA/Offset+Management
