package kafka.kafka_stream.events;

public record Transaction(
        String transactionId,
        String userId,
        double amount,
        String timestamp
){
}


