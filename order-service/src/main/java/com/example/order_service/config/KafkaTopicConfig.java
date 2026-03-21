package com.example.order_service.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

	@Bean
	public NewTopic orderEventsTopic(
		@Value("${app.kafka.order-topic:order-events}") String topicName
	) {
		return TopicBuilder.name(topicName)
			.partitions(3)
			.replicas(1)
			.build();
	}
}

