package com.jerrydev.kafkalearn.dtos;

public record KafkaMessageDto(
        String email,
        String subject,
        String body
) {}
