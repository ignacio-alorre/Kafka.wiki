
## **What does "rebalance" mean when it comes to Kafka?**

A *Kafka rebalance* is a distributed protocol for client-side applications to process a common set of resources in a dynamic group. Two primary goals for this protocol are:

* **1.** Group resource assignment
* **2.** Membership change capture

A group of Kafka consumers read input data from Kafka through subscriptions, and topic partitions are their shared unit of tasks. Three consumers (```C1```, ```C2``` and ```C3```), two topics (```T1``` and ```T2```) with three partitions each and subscriptions would appear as follows:

```
C1: T1, T2
C2: T2
C3: T1
```

The reabalance protocol ensures that ```C1``` and ```C2``` take non-overlapping assignments from topic ```T2``` and same goes for ```C1``` and ```C3``` from ```T1```. A valid assignment looks like this:

```
C1: t1-p1, t2-p1
C2: t2-p2, t2-p3
C3: t1-p2, t1-p3
```

**Note:** The consumer does not check if the assignment returned from the assignor respects these rules. If your customized assignor assigns partitions to multiple owners, it would still be silently accepted and cause double fetching. Strictly speaking, **only built-in rebalance assignors obey this rule for resource isolation**

However, the assignment below is not allowed as it introduces overlapping assignments:

```
C1: t1-p1, t2-p1
C2: t2-p1, t2-p2, t2-p3
C3: t1-p2, t1-p3
```

The rebalance protocol also needs to properly handle membership changes. For the above case, if a new member ```C4``` subscribing to ```T2``` joins, the rebalance protocol will try to adjust the load within the group:

```
C1: t1-p1, t2-p1
C2: t2-p2, t2-p3
C3: t1-p2, t1-p3
C4: t2-p2
```

In summary, the **rebalance protocol needs to "balance" the load within a client group as it scales**, while making the task ownership safe at the same time. Similar to most distributed consensus algorithms, Kafka takes a two-phase approach. For simplicity, we'll stick to the Kafka consumer for now.


## Consumer rebalance demo

The consumers commit progress to a ```group coordinator```, which is hosted on a designated broker. It also serves as the centralized manager of the group rebalances. When the group starts rebalancing, the ```group coordinator``` first switches its state to rebalance so that all interacting consumers are notified to rejoin the group.

Until all the members rejoin or the ```group coordinator``` waits long enough and reaches the rebalance timeout, the group proceeds to another stage called sync, which officially announces the formation of a valid consumer group.

To distinguish members who fall out of the group during this process, each successful rebalance increments a counter called generation ID and propagates its value to all the joined members, so that out-of-generation members can be fenced.

In the sync stage, the ```group coordinator replie```s to all members with the latest generation information. Specifically, it nominates one of the members as the ```group leader``` and replies to the leader with encoded membership and subscription metadata.

The ```group leader``` shall complete the assignment based on membership and topic metadata information, and reply to the ```group coordinator``` with the assignment information. During this period, all the ```followers``` are required to send a sync group request to get their actual assignments and go into a wait pool until the ```group leader``` finishes transmitting the assignment to the ```group coordinator```. Upon receiving the assignment, the ```group coordinator``` transitions the group from **sync** to **stable**. All pending and upcoming follower sync requests will be answered with individual assignment

The rebalance protocol is very effective at balancing task processing load in real time and letting users freely scale their applications, but it is a rather heavy operation as well, **requiring the entire consumer group to stop working temporarily**. Members are expected to revoke ongoing assignments and initialize new assignments at the start and end of each rebalance. Such operations take overhead, especially for stateful operations where the task needs to first restore a local state from its backup topic before serving.

A rebalance kicks in when following conditions are met:

* **1.** Group membership changes, such as a new member joining
* **2.** Member subscription changes, such as one consumer changing the subscribed topics
* **3.** Resource changes, such as adding more partitions to the subscribed topic

## When do we trigger an unnecessary rebalance?

There are many scenarios where a group coordinator triggers unnecessary rebalance that are detrimental to application performance. 

### Consumer heartbeat and session timeout

A Kafka **consumer** maintains a background thread to periodically **send heartbeat requests to the coordinator to indicate its liveness**. The consumer configuration called ```session.timeout.ms``` defines how long the coordinator waits after the member’s last heartbeat before it assuming the member failed. When this value is set too low, a network jitter or a long garbage collection (GC) might fail the liveness check, causing the group coordinator to remove this member and begin rebalancing. The solution is simple: instead of using the default 10-second session timeout, set it to a larger value to greatly reduce transient failure-caused rebalances.

### Rolling bounce procedure

Let's think in the scenario where we have modified the code of our consumers and we need to deploy the new version in production.

When a consumer instance shuts down, it sends a ```leave group``` request to the ```group coordinator```, letting itself be removed from the group and triggering another rebalance afterwards. When that consumer resumes after a bounce, it sends a ```join group``` request to the group coordinator, triggering another rebalance.

During a rolling bounce procedure, consecutive rebalances are triggered as consumer instances are shut down and resumed. This means partitions are reassigned back and forth. The final assignment result is purely random and incurs a large cost to pay for task shuffling and reinitialization.

How about letting members choose not to leave the group? Not an option either. To understand why, we need to talk about the member ID for a moment.



Sources:

https://www.confluent.io/blog/kafka-rebalance-protocol-static-membership/