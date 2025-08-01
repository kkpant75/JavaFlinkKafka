import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.mongodb.sink.MongoSink;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import com.mongodb.client.model.InsertOneModel;
import org.bson.BsonDocument;

public class SimpleKafkaToMongo {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(5000); // Optional for at-least-once delivery

        // Kafka Source
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
            .setBootstrapServers("kafkae2e:9092")
            .setTopics("mysql_server.company.account_transaction")
            .setGroupId("flink-test-consumer")
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();

        DataStreamSource<String> stream = env.fromSource(
            kafkaSource,
            org.apache.flink.api.common.eventtime.WatermarkStrategy.noWatermarks(),
            "KafkaSource"
        );

        // Mongo Sink
        MongoSink<String> mongoSink = MongoSink.<String>builder()
            .setUri("mongodb://mongo:27017")
            .setDatabase("flink_demo")
            .setCollection("test_collection")
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .setSerializationSchema((element, context) -> new InsertOneModel<>(BsonDocument.parse(element)))
            .build();

        // Add Sink
        stream.sinkTo(mongoSink);

        env.execute("Simple Kafka to MongoDB Job");
    }
}
