package com.example.kafkaconsumer;

import com.example.kafkaproducer.OrderDTO;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.KafkaListener;

@SpringBootApplication
public class KafkaConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaConsumerApplication.class, args);
    }


//    public void consume(String message, org.apache.kafka.clients.consumer.ConsumerRecord<String, String> record) {
//        System.out.println("📩 Received: " + message);
//        System.out.println("    Key: " + record.key() + ", Partition: " + record.partition() + ", Offset: " + record.offset());
//        System.out.println("    Value: " + record.value());
//    }
    @KafkaListener(topics = "orders", groupId = "order-service-2")
    public void consume(OrderDTO order, org.apache.kafka.clients.consumer.ConsumerRecord<String, OrderDTO> record) {
        System.out.println("📩 Received: " + order);
        System.out.println("    Key: " + record.key() + ", Partition: " + record.partition() + ", Offset: " + record.offset());
        System.out.println("    Value: " + record.value());
    }
}

/**
 * when consume(String) and use StringDeserializer
 * it convert the JSON back to String like {"id":"Order-20","details":"Order details for Order-20"}
 *
 * when consume(OrderDTO)
 */

/**
 * docker exec -it kafka bash
 *
 * [appuser@dc8d63490881 ~]$ kafka-consumer-groups --bootstrap-server localhost:9092 --reset-offsets --to-earliest --all-groups --all-topics --execute
 *
 * GROUP           TOPIC           PARTITION  NEW-OFFSET
 * order-service   orders          0          0
 * [appuser@dc8d63490881 ~]$ kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-service
 *
 * Consumer group 'order-service' has no active members.
 *
 * GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID     HOST            CLIENT-ID
 * order-service   orders          0          0               42              42              -               -               -
 */