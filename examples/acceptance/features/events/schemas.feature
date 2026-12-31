@lab @stormbreaker-group/delivery
Feature: Events in Protobuf and with a JSON Schema
  Streams through real topics and the Schema Registry, as Protobuf and as JSON with a JSON Schema:
  stormbreaker-kafka registers each schema and writes the Confluent wire format, and axx's kafka pack
  reads the events back through the registry.

  Scenario: Collections booked, in Protobuf
    Given the events kafka service with the following properties:
      | brokers | ${sys:kafka.brokers} |
    And a collections-booked kafka topic client with the following properties:
      | producer.value.serializer    | io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer   |
      | producer.schema.registry.url | ${sys:schema-registry.url}                                        |
      | consumer.value.deserializer  | io.confluent.kafka.serializers.protobuf.KafkaProtobufDeserializer |
      | consumer.schema.registry.url | ${sys:schema-registry.url}                                        |
    And the collections-booked stream of collections-booked kafka events
    And the collections-booked stream kafka event keys are the key metadata
    When the collections-booked stream is published at 200 events per second
    Then the publish completes with no failed events
    And the collections-booked kafka event named afternoon payload properties are:
      | $.slot        | AFTERNOON |
      | $.depot       | DE-HAM-2  |
      | $.weightGrams | 650       |

  Scenario: Delivery notices, with a JSON Schema
    Given the events kafka service with the following properties:
      | brokers | ${sys:kafka.brokers} |
    And a delivery-notices kafka topic client with the following properties:
      | producer.value.serializer    | io.confluent.kafka.serializers.json.KafkaJsonSchemaSerializer   |
      | producer.schema.registry.url | ${sys:schema-registry.url}                                      |
      | consumer.value.deserializer  | io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer |
      | consumer.schema.registry.url | ${sys:schema-registry.url}                                      |
    And the delivery-notices stream of delivery-notices kafka events
    And the delivery-notices stream kafka event keys are the key metadata
    When the delivery-notices stream is published at 200 events per second
    Then the publish completes with no failed events
    And the delivery-notices kafka event named email payload properties are:
      | $.channel     | EMAIL |
      | $.minutesAway | 60    |
