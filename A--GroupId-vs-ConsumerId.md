**Consumers Groups**: It is a Kafka abstraction that enables supporting both point-to-point and publish/subscribe messaging. A consumer can join a consumer group (let us say group_1) by setting its group.id to group_1. Consumer groups is also a way of supporting parallel consumption of the data i.e. different consumers of the same consumer group consume data in parallel from different partitions.

**Consumer Id**: Is used by Kafka to identify the currently ACTIVE consumer of a particular consumer group. In the topic hasn't been partitioned, then only 1 consumer is going to consumer messages. In case one scenario requires two consumers, belonging to the same consumer group, to consume messages in parallel, then you need to partition your topic.


Based on the consumer groups, we can determine the messaging model of the consumer: 

* **All consumer instances have the same consumer group**: Then this works just like a **traditional queue balancing load** over the consumers. 

* **All consumer instances have different consumer groups**: Then this works like a **publish-subscribe** and all messages are broadcast to all the consumers.


