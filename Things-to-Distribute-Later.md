### Consumer Offset Tracking

Kafka consumer tracks the maximum offset it has consumed in each partition and has the capability to commit offsets so that it can resume from those offsets in the event of a restart.

Kafka provides the option to store all the offsets for a given consumer group in a designated broker (for that group) called the group coordinator. i.e., any consumer instance in that consumer group should send its offset commits and fetches to that group coordinator (broker)

Consumer groups are assigned to coordinators based on their group names. A consumer can look up its coordinator by issuing a ```FindCoordinatorRequest``` to any Kafka broker and reading the ```FindCoordinatorResponse``` which will contain the coordinator details. In case the coordinator moves, the consumer will need to rediscover the coordinator.

Offset commits can be done automatically or manually by consumer instance.


**Source**
* https://kafka.apache.org/documentation/
