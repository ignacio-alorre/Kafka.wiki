Kafka uses key-value pairs in the [https://en.wikipedia.org/wiki/.properties](```.property``` file format) for configuration. These values can be supplied either from a file or programmatically.

Here you can find the [https://kafka.apache.org/documentation/#configuration](complete list) of parameters. Below are the essential configurations:

* **zookeeper.connect**: Specifies the ZooKeeper connection string in the form hostname:port where host and port are the host and port of a ZooKeeper server. To allow connecting through other ZooKeeper nodes when that ZooKeeper machine is down you can also specify multiple hosts in the form hostname1:port1,hostname2:port2,hostname3:port3. The server can also have a ZooKeeper chroot path as part of its ZooKeeper connection string which puts its data under some path in the global ZooKeeper namespace. For example to give a chroot path of /chroot/path you would give the connection string as hostname1:port1,hostname2:port2,hostname3:port3/chroot/path.

* **broker.id**: The broker id for this server. If unset, a unique broker id will be generated.To avoid conflicts between zookeeper generated broker id's and user configured broker id's, generated broker ids start from reserved.broker.max.id + 1.

* **log.dirs**: The directories in which the log data is kept. If not set, the value in log.dir is used

**Updating Broker Configs**

From Kafka 1.1 onwards, some of the broker configs can be updated without restarting the broker. This can be seen in the Dynamic Update Mode column in [https://kafka.apache.org/documentation/#brokerconfigs](Broker Configs) for the update mode of each broker config. There are three options:

* ```read-only```: Requires a broker restart of update
* ```per-broker```: May be updated dynamically for each broker
* ```cluster-wide```: May be updated dynamically as a cluster-wide default.

Some examples:

* Altering the current configs for broker id 0 (In this case to alter the number of log cleaner threads)

```
bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 0 --alter --add-config log.cleaner.threads=2
```

* Describing the current dynamic broker configs for broker id 0:

```
bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 0 --describe
```

* Deleting a config override and revert to the statically configured or default value for broker id 0 (for example, the number of log cleaner threads)

```
bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-name 0 --alter --delete-config log.cleaner.threads
```

Some configs may be configured as a **```cluster-wide```** default to **maintain consistent values across the whole cluster**. All brokers in the cluster will process the cluster default update. For example, to update log cleaner threads on all brokers:

```
bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-default --alter --add-config log.cleaner.threads=2
```

To describe the currently configured dynamic cluster-wide default configs:

```
bin/kafka-configs.sh --bootstrap-server localhost:9092 --entity-type brokers --entity-default --describe
```

All configs that are configurable at cluster level may also be configured at per-broker level (e.g. for testing). If a config value is defined at different levels, the following order of precedence is used:

* Dynamic per-broker config stored in ZooKeeper
* Dynamic cluster-wide default config stored in ZooKeeper
* Static broker config from server.properties
* Kafka default, see broker configs

**Updating SSL Keystore of an Existing Listener**

Brokers may be configured with SSL keystores with short validity periods to reduce the risk of compromised certificates. Keystores may be updated dynamically without restarting the broker. 

The config name must be prefixed with the listener prefix ```listener.name.{listenerName}.``` so that only the keystore config of a specific listener is updated. The following configs may be updated in a single alter request at per-broker level:

* ssl.keystore.type
* ssl.keystore.location
* ssl.keystore.password
* ssl.key.password

If the listener is the ```inter-broker listener```, the update is allowed only if the new keystore is trusted by the ```truststore``` configured for that listener. For other listeners, no trust validation is performed on the keystore by the broker. Certificates must be signed by the same certificate authority that signed the old certificate to avoid any client authentication failures.

**Updating SSL Truststore of an Existing Listener**

Broker truststores may be updated dynamically without restarting the broker to add or remove certificates. Updated truststore will be used to authenticate new client connections. The config name must be prefixed with the listener prefix ```listener.name.{listenerName}.``` so that only the truststore config of a specific listener is updated. The following configs may be updated in a single alter request at per-broker level:

* ssl.truststore.type
* ssl.truststore.location
* ssl.truststore.password

If the listener is the ```inter-broker listener```, the update is allowed only if the existing keystore for that listener is trusted by the new ```truststore```. For other listeners, no trust validation is performed by the broker before the update. Removal of CA certificates used to sign client certificates from the new truststore can lead to client authentication failures.

**Updating Default Topic Configuration**

Default topic configuration options used by brokers may be updated without broker restart. The configs are applied to topics without a topic config override for the equivalent per-topic config. One or more of these configs may be overridden at cluster-default level used by all brokers.

* log.segment.bytes
* log.roll.ms
* log.roll.hours
* log.roll.jitter.ms
* log.roll.jitter.hours
* log.index.size.max.bytes
* log.flush.interval.messages
* log.flush.interval.ms
* log.retention.bytes
* log.retention.ms
* log.retention.minutes
* log.retention.hours
* log.index.interval.bytes
* log.cleaner.delete.retention.ms
* log.cleaner.min.compaction.lag.ms
* log.cleaner.max.compaction.lag.ms
* log.cleaner.min.cleanable.ratio
* log.cleanup.policy
* log.segment.delete.delay.ms
* unclean.leader.election.enable
* min.insync.replicas
* max.message.bytes
* compression.type
* log.preallocate
* log.message.timestamp.type
* log.message.timestamp.difference.max.ms

From Kafka version 2.0.0 onwards, unclean leader election is automatically enabled by the controller when the config unclean.leader.election.enable is dynamically updated. In Kafka version 1.1.x, changes to unclean.leader.election.enable take effect only when a new controller is elected. Controller re-election may be forced by running:

```
bin/zookeeper-shell.sh localhost
rmr /controller
```

**Updating Log Cleaner Configs**

Log cleaner configs may be updated dynamically at cluster-default level used by all brokers. The changes take effect on the next iteration of log cleaning. One or more of these configs may be updated:

* log.cleaner.threads
* log.cleaner.io.max.bytes.per.second
* log.cleaner.dedupe.buffer.size
* log.cleaner.io.buffer.size
* log.cleaner.io.buffer.load.factor
* log.cleaner.backoff.ms

**Updating Thread Configs**

The size of various thread pools used by the broker may be updated dynamically at cluster-default level used by all brokers. Updates are restricted to the range currentSize / 2 to currentSize * 2 to ensure that config updates are handled gracefully.

* num.network.threads
* num.io.threads
* num.replica.fetchers
* num.recovery.threads.per.data.dir
* log.cleaner.threads
* background.threads

**Updating ConnectionQuota Configs**

The maximum number of connections allowed for a given IP/host by the broker may be updated dynamically at cluster-default level used by all brokers. The changes will apply for new connection creations and the existing connections count will be taken into account by the new limits.

* max.connections.per.ip
* max.connections.per.ip.overrides

**Adding and Removing Listeners**

Listeners may be added or removed dynamically. When a new listener is added, security configs of the listener must be provided as listener configs with the listener prefix ```listener.name.{listenerName}.```. If the new listener uses SASL, the JAAS configuration of the listener must be provided using the JAAS configuration property ```sasl.jaas.config``` with the listener and mechanism prefix. See JAAS configuration for Kafka brokers for details.

In Kafka version 1.1.x, the listener used by the inter-broker listener may not be updated dynamically. To update the inter-broker listener to a new listener, the new listener may be added on all brokers without restarting the broker. A rolling restart is then required to update ```inter.broker.listener.name```.

In addition to all the security configs of new listeners, the following configs may be updated dynamically at per-broker level:

* listeners
* advertised.listeners
* listener.security.protocol.map

Inter-broker listener must be configured using the static broker configuration ```inter.broker.listener.name``` or ```inter.broker.security.protocol```.

Sources:

* https://kafka.apache.org/documentation/#configuration