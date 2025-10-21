package br.com.alura.ecommerce;

import org.apache.kafka.clients.consumer.ConsumerRecord;

public class EmailService {

    public static void main(String[] args){
        var emailService = new EmailService();
        try {
            var service = new KafkaService(EmailService.class.getSimpleName(),
                    "ECOMMERCE_SEND_EMAIL",
                    emailService::parse);
            service.run();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void parse(ConsumerRecord<String, String> record) {
        System.out.println("Consumer executando....");
        System.out.println("key ::: " + record.key());
        System.out.println("topic ::: " + record.topic());
        System.out.println("partition ::: " + record.partition());
        System.out.println("offset ::: " + record.offset());
        System.out.println("mensagem ::: " + record.value());
    }

}

