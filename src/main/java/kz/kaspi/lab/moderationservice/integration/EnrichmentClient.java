package kz.kaspi.lab.moderationservice.integration;

import kz.kaspi.lab.moderationservice.dto.EnrichedData;
import io.github.resilience4j.retry.annotation.Retry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;

@Component
@Slf4j
@RequiredArgsConstructor
public class EnrichmentClient {

    private final RestTemplate restTemplate;

    @Retry(name = "enrichmentService", fallbackMethod = "enrichmentFallback")
    public EnrichedData getEnrichedData(String clientId, String category) {
        log.info("Запрос данных из Service-2 для клиента: {}", clientId);

        String url = UriComponentsBuilder.fromHttpUrl("http://localhost:8081/api/enrich")
                .queryParam("clientId", clientId)
                .queryParam("category", category)
                .toUriString();

        return restTemplate.getForObject(url, EnrichedData.class);
    }

    public EnrichedData enrichmentFallback(Exception e) {
        log.error("Service-2 недоступен. Ошибка: {}", e.getMessage());
        EnrichedData fallbackData = new EnrichedData();
        fallbackData.setHasActiveRequest(true);
        return fallbackData;
    }
}