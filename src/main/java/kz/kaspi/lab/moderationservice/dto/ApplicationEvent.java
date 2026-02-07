package kz.kaspi.lab.moderationservice.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ApplicationEvent {
    private String eventId;
    private String clientId;
    private String category;
    private String text;
}