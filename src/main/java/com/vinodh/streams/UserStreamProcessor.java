package com.vinodh.streams;

import com.vinodh.constant.ApplicationConstant;
import com.vinodh.dto.User;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Configuration
public class UserStreamProcessor {

    private static final Logger log = LoggerFactory.getLogger(UserStreamProcessor.class);

    @Bean
    public Topology createUserStream(StreamsBuilder builder) {
        // Create JSON serde for User
        JsonSerde<User> userSerde = new JsonSerde<>(User.class);

        // Stream as <String, User>
        KStream<String, User> inputStream = builder.stream(
                ApplicationConstant.TOPIC_NAME,
                Consumed.with(Serdes.String(), userSerde)
        );

        // Process the stream
        KStream<String, User> processedStream = inputStream
                .peek((key, value) -> log.info("📥 Incoming User: {}", value))
                .filter((key, user) -> user != null && user.getUsername() != null && user.getUsername().contains("Vinodh"))
                .mapValues(user -> {
                    user.setUsername(user.getUsername().toUpperCase());
                    log.info("🔄 Processed User: {}", user);
                    return user;
                });

        // Output topic as JSON
        processedStream.to(
                ApplicationConstant.OUTPUT_TOPIC,
                Produced.with(Serdes.String(), userSerde)
        );

        log.info("✅ Kafka Streams topology built successfully: {} → {}",
                ApplicationConstant.TOPIC_NAME, ApplicationConstant.OUTPUT_TOPIC);

        return builder.build();
    }
}
