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

<img src="/master/_img/intro/kf2.png" alt="kf2" width="350"/>
<img src="/ignacio-alorre/Kafka/blob/master/_img/intro/kf2.png" alt="kf2" width="350"/>
<img src="/Kafka/blob/master/_img/intro/kf2.png" alt="kf2" width="350"/>



Sources:

* https://kafka.apache.org/090/documentation.html