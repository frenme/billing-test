Three Go services around an account ledger. The account service opens accounts and changes balances, the billing service creates transactions and completes or cancels them, and the query service answers read requests such as a balance chart and an audit trail. Changes are stored as events in Postgres and passed between services through Kafka.

Run go mod tidy once, then make build puts the three binaries in bin. docker compose up starts Postgres, Zookeeper and Kafka, and the SQL files in migrations are applied on the first start. config.env.example lists the settings.
