package com.jerrydev.kafkalearn.controllers;

import com.jerrydev.kafkalearn.dtos.RequestDto;
import com.jerrydev.kafkalearn.kafka.EmailKafkaProducer;
import lombok.AllArgsConstructor;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@AllArgsConstructor
@RestController
@RequestMapping("/email")
public class EmailController {

    private final EmailKafkaProducer kafkaProducer;

    @PostMapping
    public void ProduceEvent(@RequestBody RequestDto req){
        kafkaProducer.sendToTopic(req);
    }
}
