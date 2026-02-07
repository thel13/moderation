package kz.kaspi.lab.moderationservice.dto;

import lombok.Data;

@Data
public class EnrichedData {
    private boolean hasActiveRequest; // Правило №1 из ТЗ
    private String clientStatus;
}