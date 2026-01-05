package com.jerrydev.kafkalearn.dtos;


import lombok.Data;

@Data
public class RequestDto {
    private String email;
    private String subject;
    private String body;
    private String priority;
}
