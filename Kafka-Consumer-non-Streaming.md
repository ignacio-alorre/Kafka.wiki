In the case the volume of messages received per day is not really high, it may not be required to have a Streaming Consumer running continuously, but instead an application which will be triggered once per day to read all the new messages pushed in the Kafka topic since the last execution. Below is a fully functional Kafka Consumer in Scala:

```scala
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import java.util.concurrent._
import kafka.client.ClientUtils

Class KafkaConsumer {

  val brokers = "11.222.333.44:9092"
  val groupId = "myGroupId"
  val topic = "myTopic"

  val props = createConsumerConfig(brokers, groupId)
  val consumer = new KafkaConsumer[String, String](props)
  var executor: ExecutorService = null


  def shutdown() = {
    if (consumer != null)
      consumer.close();
    if (executor != null)
      executor.shutdown();
  }


  def createConsumerConfig(brokers: String, groupId: String): Properties = {
    val props = new Properties()
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId)
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
    props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000")
    props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000")
    props.put(ConsumerConfig.CLIENT_ID_CONFIG, "12321")
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringDeserializer")
    props
  }

  def run() = {
    consumer.subscribe(Collections.singletonList(this.topic))

    Executors.newSingleThreadExecutor.execute( new Runnable {
      override def run(): Unit = {

        while (true) {
          val records = consumer.poll(100)

          for (record <- records) {
            println("Full Record: "+record)
          }
        }
      }
    })
  }
}

object ScalaConsumerExample extends App {
  val simpleConsumer = new KafkaConsumer()
  simpleConsumer.run()
}
```

Complete list of attributes for ConsumerConfig:

* **GROUP_ID_CONFIG**: The identifier of the group this consumer belongs to. This is required if the consumer uses either the group management functionality by using ```subscribe(topics)```. This is also required if the consumer uses the default Kafka based offset management strategy.

* **SESSION_TIMEOUT_MS**: The timeout after which, if the ```poll(timeout)``` is not invoked, the consumer is marked dead and a rebalance operation is triggered for the group identified by ```GROUP_ID_CONFIG```. Relevant if the consumer uses the group management functionality by invoking ```subscribe(topics)```.

* **BOOTSTRAP_SERVERS_CONFIG**: A list of URLs to use for establishing the initial connection to the cluster. This list should be in the form host1:port1,host2:port2,.... These urls are just used for the initial connection to discover the full cluster membership (which may change dynamically) so this list need not contain the full set of servers (you may want more than one, though, in case a server is down).

* **ENABLE_AUTO_COMMIT_CONFIG**: If true, periodically commit to Kafka the offsets of messages already returned by the consumer. This committed offset will be used when the process fails as the position from which the consumption will begin.

* **AUTO_COMMIT_INTERVAL_MS_CONFIG**: The frequency in milliseconds that the consumer offsets are committed to Kafka. Relevant if ```ENABLE_AUTO_COMMIT_CONFIG``` is turned on.

* **AUTO_OFFSET_RESET_CONFIG**: What to do when there is no initial offset in Kafka or if an offset is out of range:
**The code gives troubles unless we have one of this 3 options: latest, earliest, none**
  * **smallest**: automatically reset the offset to the smallest offset
  * **largest**: automatically reset the offset to the largest offset
  * **disable**: throw exception to the consumer if no previous offset is found for the consumer's group
  * **anything else**: throw exception to the consumer.

* **FETCH_MIN_BYTES_CONFIG**: The minimum amount of data the server should return for a fetch request. If insufficient data is available the request will wait for that much data to accumulate before answering the request.

* **FETCH_MAX_WAIT_MS_CONFIG**: The maximum amount of time the server will block before answering the fetch request if there isn't sufficient data to immediately satisfy ```FETCH_MIN_BYTES_CONFIG```. This should be less than or equal to the timeout used in ```poll(timeout)```

* **METADATA_FETCH_TIMEOUT_CONFIG**: The maximum amount of time to block waiting to fetch metadata about a topic the first time a record is received from that topic. The consumer will throw a ```TimeoutException``` if it could not successfully fetch metadata within this timeout.

* **METADATA_FETCH_BACKOFF_CONFIG**: The minimum amount of time between metadata fetches. This prevents polling for metadata too quickly.

* **TOTAL_BUFFER_MEMORY_CONFIG**: The total memory used by the consumer to buffer records received from the server. This config is meant to control the consumer's memory usage, so it is the size of the global fetch buffer that will be shared across all partitions.

* **FETCH_BUFFER_CONFIG**: The minimum amount of memory that should be used to fetch at least one message for a partition. This puts a lower bound on the consumer's memory utilization when there is at least one message for a partition available on the server. This size must be at least as large as the maximum message size the server allows or else it is possible for the producer to send messages larger than the consumer can fetch. If that happens, the consumer can get stuck trying to fetch a large message on a certain partition.

* **CLIENT_ID_CONFIG**: The id string to pass to the server when making requests. The purpose of this is to be able to track the source of requests beyond just ip/port by allowing a logical application name to be included.

* **SOCKET_RECEIVE_BUFFER_CONFIG**: The size of the TCP send buffer to use when fetching data

* **RECONNECT_BACKOFF_MS_CONFIG**: The amount of time to wait before attempting to reconnect to a given host. This avoids repeatedly connecting to a host in a tight loop. This backoff applies to all requests sent by the consumer to the broker.

* **METRICS_SAMPLE_WINDOW_MS_CONFIG**

* **METRICS_NUM_SAMPLES_CONFIG** 

* **METRIC_REPORTER_CLASSES_CONFIG**

Sources:

* http://people.apache.org/~nehanarkhede/kafka-0.9-producer-javadoc/doc/org/apache/kafka/clients/consumer/ConsumerConfig.html