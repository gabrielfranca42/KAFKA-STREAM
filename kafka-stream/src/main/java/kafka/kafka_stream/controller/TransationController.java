package kafka.kafka_stream.controller;


import kafka.kafka_stream.events.Transaction;
import kafka.kafka_stream.events.Transation;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Random;

@RestController
@RequestMapping
public class TransationController {

    private final KafkaTemplate<String,String> kafkaTemplate;
    private final ObjectMapper mapper = new ObjectMapper();

    public TransationController(KafkaTemplate<String,String> kafkaTemplate){
        this.kafkaTemplate = kafkaTemplate;

    }

    @PostMapping
    public String sendTransaction() throws Exception {
        for (int i = 0; i < 50; i++){

            String transactionId = "txn-" + System.currentTimeMillis() + "-" + i;
            double amount = 8000 + new Random().nextDouble() * (11000 - 8000);

            Transaction txn = new Transaction(
                    transactionId,
                    "USER_" + i,
                    amount, LocalDateTime.now().toString());

            String txnJson = mapper.writeValueAsString(txn);

            kafkaTemplate.send("transactions", txnJson);
        }

        return  "transação feita pelo kafka";
    }
}
