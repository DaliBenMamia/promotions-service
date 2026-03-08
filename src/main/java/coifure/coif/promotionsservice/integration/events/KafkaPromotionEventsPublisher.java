package coifure.coif.promotionsservice.integration.events;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.events.enabled", havingValue = "true")
public class KafkaPromotionEventsPublisher implements PromotionEventsPublisher {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String createdTopic;
    private final String statusTopic;

    public KafkaPromotionEventsPublisher(KafkaTemplate<String, Object> kafkaTemplate,
                                         PromotionEventsProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.createdTopic = properties.topics().promotionCreated();
        this.statusTopic = properties.topics().promotionStatusUpdated();
    }

    @Override
    public void promotionCreated(PromotionEventPayload payload) {
        kafkaTemplate.send(createdTopic, payload.promotionId(), payload);
    }

    @Override
    public void promotionStatusUpdated(PromotionEventPayload payload) {
        kafkaTemplate.send(statusTopic, payload.promotionId(), payload);
    }
}
