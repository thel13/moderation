package kz.kaspi.lab.moderationservice.listener;

import com.fasterxml.jackson.databind.ObjectMapper;
import kz.kaspi.lab.moderationservice.dto.ApplicationEvent;
import kz.kaspi.lab.moderationservice.dto.EnrichedData;
import kz.kaspi.lab.moderationservice.integration.EnrichmentClient;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.time.LocalTime;

@Service
@Slf4j
public class ModerationListener {

    private final StringRedisTemplate redisTemplate;
    private final EnrichmentClient enrichmentClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry meterRegistry;

    private Counter approvedCounter;
    private Counter rejectedCounter;
    private Counter errorCounter;
    private Counter duplicateCounter;

    public ModerationListener(StringRedisTemplate redisTemplate,
                              EnrichmentClient enrichmentClient,
                              KafkaTemplate<String, Object> kafkaTemplate,
                              ObjectMapper objectMapper,
                              MeterRegistry meterRegistry) {
        this.redisTemplate = redisTemplate;
        this.enrichmentClient = enrichmentClient;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
    }

    @PostConstruct
    public void initMetrics() {
        this.approvedCounter = Counter.builder("moderation_process_total")
                .tag("status", "approved")
                .description("Количество успешно прошедших модерацию")
                .register(meterRegistry);

        this.rejectedCounter = Counter.builder("moderation_process_total")
                .tag("status", "rejected")
                .description("Отклонено по бизнес-правилам")
                .register(meterRegistry);

        this.duplicateCounter = Counter.builder("moderation_process_total")
                .tag("status", "duplicate")
                .description("Пропущено дубликатов")
                .register(meterRegistry);

        this.errorCounter = Counter.builder("moderation_process_total")
                .tag("status", "error")
                .description("Ошибки обработки (ушли в DLT)")
                .register(meterRegistry);
    }

    @KafkaListener(
            topics = "Topic-1",
            groupId = "moderation-group-v1000",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onMessage(String message) {
        try {
            log.info("ПРИШЛО СООБЩЕНИЕ: {}", message);

            ApplicationEvent event = objectMapper.readValue(message, ApplicationEvent.class);
            log.info("Начало обработки события eventId: {}", event.getEventId());

            Boolean isFirstTime = redisTemplate.opsForValue()
                    .setIfAbsent("processed_event:" + event.getEventId(), "OK", Duration.ofHours(24));

            if (Boolean.FALSE.equals(isFirstTime)) {
                log.warn("Событие {} уже обработано. Пропуск.", event.getEventId());
                duplicateCounter.increment();
                return;
            }

            if (!isWithinWorkingHours()) {
                log.info("Вне рабочего времени для события {}.", event.getEventId());
                rejectedCounter.increment();
                return;
            }

            EnrichedData data = enrichmentClient.getEnrichedData(event.getClientId(), event.getCategory());
            if (data != null && data.isHasActiveRequest()) {
                log.info("У клиента {} активная заявка. Стоп.", event.getClientId());
                rejectedCounter.increment();
                return;
            }

            kafkaTemplate.send("Topic-2", event.getEventId(), event);
            log.info("Событие {} успешно улетело в Topic-2", event.getEventId());
            approvedCounter.increment();

        } catch (Exception e) {
            log.error("Критическая ошибка. Отправка в DLT. Ошибка: {}", e.getMessage());
            errorCounter.increment();
            throw new RuntimeException("Ошибка модерации: " + e.getMessage(), e);
        }
    }

    private boolean isWithinWorkingHours() {
        LocalTime now = LocalTime.now();
        return !now.isBefore(LocalTime.of(9, 0)) && !now.isAfter(LocalTime.of(19, 0));
    }
}