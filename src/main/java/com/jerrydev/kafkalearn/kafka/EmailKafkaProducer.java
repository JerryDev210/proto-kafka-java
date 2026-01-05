package com.jerrydev.kafkalearn.kafka;

import com.jerrydev.kafkalearn.dtos.KafkaMessageDto;
import com.jerrydev.kafkalearn.dtos.RequestDto;
import lombok.AllArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@AllArgsConstructor
public class EmailKafkaProducer {
    private final KafkaTemplate<Object, KafkaMessageDto> kafkaTemplate;
    public void sendToTopic(RequestDto request){
        kafkaTemplate.send(request.getPriority(),toKafkaMessage(request));
    }

    public KafkaMessageDto toKafkaMessage ( RequestDto obj){
        return new KafkaMessageDto(
                obj.getEmail(),
                obj.getSubject(),
                obj.getBody());
    }
}
