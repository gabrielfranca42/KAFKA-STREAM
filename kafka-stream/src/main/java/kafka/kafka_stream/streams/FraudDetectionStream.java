package kafka.kafka_stream.streams;


import kafka.kafka_stream.events.Transaction;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import tools.jackson.databind.ObjectMapper;

@Configuration
@EnableKafkaStreams
@Slf4j
public class FraudDetectionStream {

    // criação de bean
    // leitura de topico
    // process filtro
    // escreve teste

    @Bean
    public KStream<String,String> frauDetectionStream(StreamsBuilder builder){

        KStream<String,String> transactionsStream = builder.stream("transactions");

        KStream<String,String> fraudTransactionsStream = transactionsStream
                .filter((key, value) -> isSuspicious(value))
                .peek((key, value)-> {
                    log.warn("FRAUD ALERT - transactionId={}, value={}",key ,value);
                });
        fraudTransactionsStream.to("fraud-alerts");

        return transactionsStream;
        }


        private boolean isSuspicious(String value) {
        try {
            Transaction transaction = new ObjectMapper()
                    .readValue(value, Transaction.class);
            return transaction.amount() > 10000;
        } catch (Exception E){
            return false;
        }
    }
}

