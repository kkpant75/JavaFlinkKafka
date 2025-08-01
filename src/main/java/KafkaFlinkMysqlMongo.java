/*
########### Create Kafka Sink for Corresponding table#############################

curl --location 'http://localhost:8083/connectors/' \
--header 'Content-Type: application/json' \
--data '{
    "name": "mysql-source",
    "config": {
      "connector.class": "io.debezium.connector.mysql.MySqlConnector",
      "database.hostname": "mysqle2e",
      "database.port": "3306",
      "database.user": "user",
      "database.password": "password",
      "database.server.id": "223344",
      "topic.prefix": "mysql_server",
      "database.include.list": "company",
      "table.include.list": "company.employee,company.account,company.branch,company.customer,company.account_transaction,company.plastic_card",
      "schema.history.internal.kafka.bootstrap.servers": "kafkae2e:9092",
      "schema.history.internal.kafka.topic": "dbhistory.fullfillment",
      "decimal.handling.mode": "double"
    }
  }'
*/

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;

public class KafkaFlinkMysqlMongo {
    public static void main(String[] args) {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        EnvironmentSettings settings = EnvironmentSettings.newInstance().inStreamingMode().build();
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env, settings);

        // Account table
        tableEnv.executeSql(
            "CREATE TABLE account (" +
            " account_id INT," +
            " account_number STRING," +
            " account_type STRING," +
            " holder_id INT," +
            " branch_code STRING," +
            " opened_date STRING," +
            " PRIMARY KEY (account_id) NOT ENFORCED" +
            ") WITH (" +
            " 'connector' = 'kafka'," +
            " 'topic' = 'mysql_server.company.account'," +
            " 'properties.bootstrap.servers' = 'kafkae2e:9092'," +
            " 'scan.startup.mode' = 'latest-offset'," +
            " 'format' = 'debezium-json'" +
            ")"
        );

        // Customer table
        tableEnv.executeSql(
            "CREATE TABLE customer (" +
            " holder_id INT," +
            " name STRING," +
            " dob STRING," +
            " email STRING," +
            " PRIMARY KEY (holder_id) NOT ENFORCED" +
            ") WITH (" +
            " 'connector' = 'kafka'," +
            " 'topic' = 'mysql_server.company.customer'," +
            " 'properties.bootstrap.servers' = 'kafkae2e:9092'," +
            " 'scan.startup.mode' = 'latest-offset'," +
            " 'format' = 'debezium-json'" +
            ")"
        );

        // Branch table
        tableEnv.executeSql(
            "CREATE TABLE branch (" +
            " branch_code STRING," +
            " branch_name STRING," +
            " bic STRING," +
            " PRIMARY KEY (branch_code) NOT ENFORCED" +
            ") WITH (" +
            " 'connector' = 'kafka'," +
            " 'topic' = 'mysql_server.company.branch'," +
            " 'properties.bootstrap.servers' = 'kafkae2e:9092'," +
            " 'scan.startup.mode' = 'latest-offset'," +
            " 'format' = 'debezium-json'" +
            ")"
        );

        // Account Transaction table
        tableEnv.executeSql(
            "CREATE TABLE account_transaction (" +
            " transaction_id INT," +
            " account_id INT," +
            " transaction_date STRING," +
            " amount DECIMAL(12, 2)," +
            " transaction_type STRING," +
            " description STRING," +
            " PRIMARY KEY (transaction_id) NOT ENFORCED" +
            ") WITH (" +
            " 'connector' = 'kafka'," +
            " 'topic' = 'mysql_server.company.account_transaction'," +
            " 'properties.bootstrap.servers' = 'kafkae2e:9092'," +
            " 'scan.startup.mode' = 'latest-offset'," +
            " 'format' = 'debezium-json'" +
            ")"
        );

        // Plastic Card table
        tableEnv.executeSql(
            "CREATE TABLE plastic_card (" +
            " card_id INT," +
            " account_id INT," +
            " card_number STRING," +
            " type STRING," +
            " provider STRING," +
            " expiry STRING," +
            " PRIMARY KEY (card_id) NOT ENFORCED" +
            ") WITH (" +
            " 'connector' = 'kafka'," +
            " 'topic' = 'mysql_server.company.plastic_card'," +
            " 'properties.bootstrap.servers' = 'kafkae2e:9092'," +
            " 'scan.startup.mode' = 'latest-offset'," +
            " 'format' = 'debezium-json'" +
            ")"
        );

        
        
        tableEnv.executeSql(
        	    "CREATE TABLE enriched_account_transaction (" +
        	    " transaction_id INT," +
        	    " account_number STRING," +
        	    " account_type STRING," +
        	    " customer_name STRING," +
        	    " dob STRING," +
        	    " email STRING," +
        	    " branch_name STRING," +
        	    " transaction_type STRING," +
        	    " transaction_date STRING," +
        	    " description STRING," +
        	    " amount STRING," +  // Added amount as STRING
        	    " PRIMARY KEY (transaction_id) NOT ENFORCED" +
        	    ") WITH (" +
        	    " 'connector' = 'mongodb'," +
        	    " 'uri' = 'mongodb://mongoe2e:27017'," +
        	    " 'database' = 'bankdb'," +
        	    " 'collection' = 'enriched_account_transaction_kafka'" +
        	    ")"
        	);

        
        tableEnv.executeSql(
        	    "INSERT INTO enriched_account_transaction " +
        	    "SELECT " +
        	    " t.transaction_id, " +
        	    " a.account_number, " +
        	    " a.account_type, " +
        	    " c.name AS customer_name, " +
        	    " c.dob, " +
        	    " c.email, " +
        	    " b.branch_name, " +
        	    " t.transaction_type, " +
        	    " t.transaction_date, " +
        	    " t.description, " +
        	    " CAST(t.amount AS STRING) " +  // Cast amount to STRING
        	    "FROM account_transaction t " +
        	    "JOIN account a ON t.account_id = a.account_id " +
        	    "JOIN customer c ON a.holder_id = c.holder_id " +
        	    "JOIN branch b ON a.branch_code = b.branch_code"
        	);

        
        
  /* Working ....................................      
        tableEnv.executeSql(
        	    "CREATE TABLE enriched_account_transaction (" +
        	    " transaction_id INT," +
        	    " account_number STRING," +
        	    " customer_name STRING," +
        	    " branch_name STRING," +
        	    " transaction_type STRING," +
        	    " transaction_date STRING," +
        	    " description STRING," +
        	    " PRIMARY KEY (transaction_id) NOT ENFORCED" +
        	    ") WITH (" +
        	    " 'connector' = 'mongodb'," +
        	    " 'uri' = 'mongodb://mongoe2e:27017'," +
        	    " 'database' = 'bankdb'," +
        	    " 'collection' = 'enriched_account_transaction'" +
        	    ")"
        	);

        
        tableEnv.executeSql(
        	    "INSERT INTO enriched_account_transaction " +
        	    "SELECT " +
        	    " t.transaction_id, " +
        	    " a.account_number, " +
        	    " c.name AS customer_name, " +
        	    " b.branch_name, " +
        	    " t.transaction_type, " +
        	    " t.transaction_date, " +
        	    " t.description " +
        	    "FROM account_transaction t " +
        	    "JOIN account a ON t.account_id = a.account_id " +
        	    "JOIN customer c ON a.holder_id = c.holder_id " +
        	    "JOIN branch b ON a.branch_code = b.branch_code"
        	);

        
        */
        /*
        // MongoDB sink for enriched account_transaction (NOTE: primary key required for upsert)
        tableEnv.executeSql(
            "CREATE TABLE enriched_account_transaction (" +
            " transaction_id INT," +
            " account_number STRING," +
            " customer_name STRING," +
            " branch_name STRING," +
            " amount DECIMAL(12, 2)," +
            " transaction_type STRING," +
            " transaction_date STRING," +
            " PRIMARY KEY (transaction_id) NOT ENFORCED" +
            ") WITH (" +
            " 'connector' = 'mongodb'," +
            " 'uri' = 'mongodb://mongoe2e:27017'," +
            " 'database' = 'bankdb'," +
            " 'collection' = 'enriched_account_via_kafka'" +
            ")"
        );

        // Insert enriched data into MongoDB
        tableEnv.executeSql(
            "INSERT INTO enriched_account_transaction " +
            "SELECT " +
            " t.transaction_id, " +
            " a.account_number, " +
            " c.name AS customer_name, " +
            " b.branch_name, " +
            " t.amount, " +
            " t.transaction_type, " +
            " t.transaction_date " +
            "FROM account_transaction t " +
            "JOIN account a ON t.account_id = a.account_id " +
            "JOIN customer c ON a.holder_id = c.holder_id " +
            "JOIN branch b ON a.branch_code = b.branch_code"
        );
       
// //////////////////////////////////Various Tests/////////////////////////////////

/*
        /////////////////////////////////Kafka Sink
    
        tableEnv.executeSql(
        	    "CREATE TABLE enriched_account_transaction_kafka (" +
        	    " transaction_id INT," +
        	    " account_number STRING," +
        	    " customer_name STRING," +
        	    " branch_name STRING," +
        	    " amount DECIMAL(12, 2)," +
        	    " transaction_type STRING," +
        	    " transaction_date STRING," +
        	    " PRIMARY KEY (transaction_id) NOT ENFORCED" +
        	    ") WITH (" +
        	    " 'connector' = 'upsert-kafka'," +
        	    " 'topic' = 'enriched_account_transaction'," +
        	    " 'properties.bootstrap.servers' = 'kafkae2e:9092'," +
        	    " 'key.format' = 'json'," +
        	    " 'value.format' = 'json'" +
        	    ")"
        	);


        
        tableEnv.executeSql(
        	    "INSERT INTO enriched_account_transaction_kafka " +
        	    "SELECT " +
        	    " t.transaction_id, " +
        	    " a.account_number, " +
        	    " c.name AS customer_name, " +
        	    " b.branch_name, " +
        	    " t.amount, " +
        	    " t.transaction_type, " +
        	    " t.transaction_date " +
        	    "FROM account_transaction t " +
        	    "JOIN account a ON t.account_id = a.account_id " +
        	    "JOIN customer c ON a.holder_id = c.holder_id " +
        	    "JOIN branch b ON a.branch_code = b.branch_code"
        	);


        
        
        tableEnv.executeSql(
        	    "CREATE TABLE plastic_card_out (" +
        	    " card_id INT," +
        	    " account_id INT," +
        	    " card_number STRING," +
        	    " type STRING," +
        	    " provider STRING," +
        	    " expiry STRING," +
        	    " PRIMARY KEY (card_id) NOT ENFORCED" +
        	    ") WITH (" +
        	    " 'connector' = 'upsert-kafka'," +
        	    " 'topic' = 'plastic_card_cleaned'," +
        	    " 'properties.bootstrap.servers' = 'kafkae2e:9092'," +
        	    " 'key.format' = 'json'," +
        	    " 'value.format' = 'json'" +
        	    ")"
        	);


        
        tableEnv.executeSql(
        	    "CREATE TABLE plastic_card_out (" +
        	    " card_id INT," +
        	    " account_id INT," +
        	    " card_number STRING," +
        	    " type STRING," +
        	    " provider STRING," +
        	    " expiry STRING," +
        	    " PRIMARY KEY (card_id) NOT ENFORCED" +  // MongoDB requires a PK for upsert behavior
        	    ") WITH (" +
        	    " 'connector' = 'mongodb'," +
        	    " 'uri' = 'mongodb://mongoe2e:27017'," +
        	    " 'database' = 'bankdb'," +
        	    " 'collection' = 'plastic_card_cleaned'" +
        	    ")"
        	);

        tableEnv.executeSql("INSERT INTO plastic_card_out SELECT * FROM plastic_card;");

     // MongoDB sink for account_transaction (INSERT-only mode)
     // MongoDB sink for account_transaction (simplified for testing, no DECIMAL field)
        tableEnv.executeSql(
            "CREATE TABLE account_transaction_sink (" +
            " transaction_id INT," +
            " account_id INT," +
            " transaction_date STRING," +
            " transaction_type STRING," +
            " description STRING," +
            " PRIMARY KEY (transaction_id) NOT ENFORCED" +  // Upsert sink
            ") WITH (" +
            " 'connector' = 'mongodb'," +
            " 'uri' = 'mongodb://mongoe2e:27017'," +
            " 'database' = 'bankdb'," +
            " 'collection' = 'account_transaction_dump'" +
            ")"
        );



        // Insert data into MongoDB sink
     // Insert data into MongoDB sink (no amount column)
        tableEnv.executeSql(
            "INSERT INTO account_transaction_sink " +
            "SELECT " +
            " transaction_id, " +
            " account_id, " +
            " transaction_date, " +
            " transaction_type, " +
            " description " +
            "FROM account_transaction"
        );

  
        
        
     // MongoDB sink for the account table (with upsert support)
        tableEnv.executeSql(
            "CREATE TABLE account_sink (" +
            " account_id INT," +
            " account_number STRING," +
            " account_type STRING," +
            " holder_id INT," +
            " branch_code STRING," +
            " opened_date STRING," +
            " PRIMARY KEY (account_id) NOT ENFORCED" +  // Enables upsert
            ") WITH (" +
            " 'connector' = 'mongodb'," +
            " 'uri' = 'mongodb://mongoe2e:27017'," +
            " 'database' = 'bankdb'," +
            " 'collection' = 'account_dump'" +
            ")"
        );
     // Insert data from Kafka source into MongoDB sink
        tableEnv.executeSql(
            "INSERT INTO account_sink " +
            "SELECT " +
            " account_id, " +
            " account_number, " +
            " account_type, " +
            " holder_id, " +
            " branch_code, " +
            " opened_date " +
            "FROM account"
        );
*/

        
        
    }
}

        
        
        
