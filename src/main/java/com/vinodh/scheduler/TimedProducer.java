package com.vinodh.scheduler;

import com.vinodh.constant.ApplicationConstant;
import com.vinodh.dto.User;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;


@Service
public class TimedProducer {

    private static final Logger log = LoggerFactory.getLogger(TimedProducer.class);

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    private static final ExecutorService VIRTUAL_EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();

    // Every 1 second (1000 milliseconds)
    @Scheduled(fixedRate = 1000)
    public void sendMessage() {

        User user = new User();
        user.setId(1001L);
        user.setUsername("Vinodh Sangavaram");
        user.setEmail("vinodh.sangavaram@example.com");
        kafkaTemplate.send(ApplicationConstant.TOPIC_NAME, user);
        System.out.println("✅ Sent: " + user);
    }

    /*@Scheduled(fixedRate = 60000) // runs every 1 minute
    public void generateLoad() {
        int messageCount = 100_000;

        System.out.println("🚀 Starting simple Kafka load test...");

        Instant start = Instant.now();

        // Prepare dummy data
        List<User> users = IntStream.rangeClosed(1, messageCount)
                .mapToObj(i -> new User((long) i, "User" + i, "user" + i + "@mail.com", "Dept" + (i % 5)))
                .toList();

        // Send messages in parallel virtual threads
        users.forEach(user ->
                VIRTUAL_EXECUTOR.submit(() ->
                        kafkaTemplate.send(ApplicationConstant.TOPIC_NAME, user.getId().toString(), user))
        );

        Duration time = Duration.between(start, Instant.now());
        double seconds = time.toMillis() / 1000.0;
        log.info("✅ Sent {} messages in {:.2f} sec", messageCount, seconds);
    }*/

}
