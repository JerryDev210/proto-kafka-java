package com.jerrydev.kafkalearn.services;

import com.jerrydev.kafkalearn.dtos.KafkaMessageDto;
import lombok.AllArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.concurrent.*;

@Service
@AllArgsConstructor
public class EmailConsumerService {

    private final EmailService emailService;

    public void process(KafkaMessageDto req) {
//         emailService.sendEmail(req.email(), req.subject(), req.body());
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        System.out.println(
                Thread.currentThread().getName() +
                        " → Email sent to " + req.email() + " - "+req.subject()
        );
    }
}
