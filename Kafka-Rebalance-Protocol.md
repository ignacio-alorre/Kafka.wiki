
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
C1: t1-p1, **t2-p1**
C2: **t2-p1**, t2-p2, t2-p3
C3: t1-p2, t1-p3
```

Sources:

https://www.confluent.io/blog/kafka-rebalance-protocol-static-membership/