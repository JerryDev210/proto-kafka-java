package com.jerrydev.kafkalearn.kafka;

import com.jerrydev.kafkalearn.dtos.KafkaMessageDto;
import com.jerrydev.kafkalearn.dtos.RequestDto;
import lombok.AllArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

@Component
@AllArgsConstructor
public class EmailKafkaProducer {
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public void sendToTopic(RequestDto request){
        String jsonText = objectMapper.writeValueAsString(toKafkaMessage(request));
        kafkaTemplate.send("email-"+request.getPriority(),jsonText);
    }

    public KafkaMessageDto toKafkaMessage ( RequestDto obj){
        return new KafkaMessageDto(
                obj.getEmail(),
                obj.getSubject(),
                obj.getBody());
    }

}
