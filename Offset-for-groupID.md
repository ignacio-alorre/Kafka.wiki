What value should we assign to AUTO_OFFSET_RESET_CONFIG?

Ideal Scenario

* ```Producer``` pushes 5 messages into ```Topic1```
* ```Consumer``` which belongs to ```groupID1``` consumes the existing 5 messages and disconnects
* ```Producer``` pushes 2 new messages into ```Topic1```
* ```Consumer``` comes back online and consumes the new 2 messages in ```Topic1```

In this scenario what we want is to have a ```Consumer``` which is not continuously online, and every time it comes back online reads **just** the newly pushed messages on the topic.

If you start a new consumer group (i.e. one for which there are no existing offsets stored in Kafka), you have to choose if the consumer should be starting from the ```EARLIEST``` possible messages (**the oldest message still available in the topic**) or from the ```LATEST``` (**only messages that produced from now on**). For this reason it is not recommended to start a consumer with ```LATEST``` since you will be missing all existing messages in the topic.

Is there a better solution than switching the ```AUTO_OFFSET_RESET_CONFIG``` after the first time I run the consumer?

For the following runs you can keep it at ```EARLIEST```, because the second time you run the consumer, it will already have stored offsets and just pick up there.  So no matter what you set the reset policy to, it will get these two new messages. The reset policy is only used when a new consumer group is created. Since the consumer group was running the day before, it will find its committed offsets and just pick up where it left off.

Kafka does not store these offsets forever, how long the offsets are retain can be configured. And in case the consumer is shut down for longer than the retain time, the offsets may be aged out, and you could run into an accidental reset to ```EARLIEST``` (which may be expensive for large topics). In case you may face this scenario, it will be prudent to change ```AUTO_OFFSET_RESET_CONFIG``` to ```LATEST``` from the second iteration.