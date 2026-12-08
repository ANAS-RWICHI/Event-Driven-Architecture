package org.example.kafkaspring.events;

import lombok.Data;

import java.util.Date;

public record PageEvent(String name , String user , Date date , long duration) {
}
