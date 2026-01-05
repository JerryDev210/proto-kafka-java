package com.jerrydev.kafkalearn.kafka;

import com.jerrydev.kafkalearn.dtos.KafkaMessageDto;
import com.jerrydev.kafkalearn.services.EmailConsumerService;
import lombok.AllArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

@Service
@AllArgsConstructor
public class EmailKafkaListener {

    private final EmailConsumerService consumerService;
    private final ObjectMapper objectMapper;
    @KafkaListener(
            topics = "email-high",
            groupId = "email-group",
            containerFactory = "highFactory"
    )
    public void consumeHigh(String batch, Acknowledgment ack) {
        process(batch);
        ack.acknowledge();
    }

    @KafkaListener(
            topics = "email-mid",
            groupId = "email-group",
            containerFactory = "midFactory"
    )
    public void consumeMid(String batch, Acknowledgment ack) {
        process(batch);
        ack.acknowledge();
    }

    @KafkaListener(
            topics = "email-low",
            groupId = "email-group",
            containerFactory = "lowFactory"
    )
    public void consumeLow(String batch, Acknowledgment ack) {
        process(batch);
        ack.acknowledge();
    }
//    @KafkaListener(
//            topicPartitions = @TopicPartition(
//                    topic = "email-low",
//                    partitions = "0"
//            ),
//            groupId = "email-group",
//            containerFactory = "lowFactory"
//    )
//    public void consumeLowSP(String batch, Acknowledgment ack) {
//        System.out.println("Specified Consumer");
//        process(batch);
//        ack.acknowledge();
//    }

    private void process(String msg)  {
//        for (String msg : batch) {
            KafkaMessageDto dto =
                    objectMapper.readValue(msg, KafkaMessageDto.class);
            consumerService.process(dto);
//        }
    }
}