Based on the consumer groups, we can determine the messaging model of the consumer: ** If all consumer instances have the same consumer group, then this works just like a traditional queue balancing load over the consumers. If all consumer instances have different consumer groups, then this works like a publish-subscribe and all messages are broadcast to all the consumers.** . as per above statement, to act as publish-subscribe all consumer group should be unique name. then why cant be consumer id. why consumer group id?. what does group means


/////////////////////////

**Consumers Groups**: It is a Kafka abstraction that enables supporting both point-to-point and publish/subscribe messaging. A consumer can join a consumer group (let us say group_1) by setting its group.id to group_1. Consumer groups is also a way of supporting parallel consumption of the data i.e. different consumers of the same consumer group consume data in parallel from different partitions.

**Consumer Id**: Is used by Kafka to identify the currently ACTIVE consumer of a particular consumer group. In the topic hasn't been partitioned, then only 1 consumer is going to consumer messages. In case one scenario requires two consumers, belonging to the same consumer group, to consume messages in parallel, then you need to partition your topic.

