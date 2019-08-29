Below is a full list of the tasks the Zookeeper has got related with Kafka:

* **Electing a controller**: The controller is one of the brokers and is responsible for maintaining the leader/follower relationship for all the partitions. When a node shuts down, it is the controller that tells other replicas to become partition leaders to replace the partition leaders on the node that is going away. Zookeeper is used to elect a controller, make sure there is only one and elect a new one it if it crashes.

* **Cluster membership**: Which brokers are alive and part of the cluster? this is also managed through ZooKeeper.

* **Topic configuration**: Which topics exist, how many partitions each has, where are the replicas, who is the preferred leader, what configuration overrides are set for each topic

* **(0.9.0) - Quotas**: How much data is each client allowed to read and write

* **(0.9.0) - ACLs**: Who is allowed to read and write to which topic

* **(old high level consumer)**: Which consumer groups exist, who are their members and what is the latest offset each group got from each partition.

### Refreshing Kafka Architecture

The main agents in Kafka are:

* **Records**: Can have key (optional), value and timestamp. Kafka Records are immutable
* **Topics & Logs**: Is a stream of records ("/orders", "/user-signups"). You can think of a Topic as a feed name. A topic has a Log which is the topic’s storage on disk. A Topic Log is broken up into partitions and segments.
* **Consumers**: Consumer API is used to consume a stream of records from Kafka
* **Producers: Producer API is used to produce streams of data records
* Brokers: It is a Kafka server that runs in a Kafka Cluster. Kafka Brokers form a cluster.
* Partitions
* Clusters: The Kafka Cluster consists of many Kafka Brokers on many servers. Broker sometimes refer to more of a logical system or as Kafka as a whole.






Sources:

* https://www.quora.com/What-is-the-actual-role-of-Zookeeper-in-Kafka-What-benefits-will-I-miss-out-on-if-I-don%E2%80%99t-use-Zookeeper-and-Kafka-together