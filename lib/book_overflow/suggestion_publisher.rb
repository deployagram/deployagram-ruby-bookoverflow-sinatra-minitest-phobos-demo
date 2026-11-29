require "avro_turf/messaging"
require "fileutils"
require "logger"
require "phobos"

module BookOverflow
  # Publishes suggestions to Kafka as Avro messages, with Phobos's producer. The schema is registered under the topic's
  # value subject, and each message is encoded with the schema's id.
  class SuggestionPublisher
    DEFAULT_TOPIC = "SuppliedSuggestionsTopic".freeze
    SCHEMAS_PATH = File.expand_path("../../schemas", __dir__).freeze
    LOG_PATH = File.expand_path("../../log/phobos.log", __dir__).freeze

    # A class that includes Phobos::Producer publishes to the brokers in Phobos's configuration.
    class SuggestionWriter
      include Phobos::Producer
    end

    # on_acknowledged: called with the topic once Phobos has delivered the record. The application does not use it. A
    # test can set it to observe each record.
    def initialize(brokers:, registry_url:, topic: DEFAULT_TOPIC, on_acknowledged: nil)
      @registry_url = registry_url
      @topic = topic
      @on_acknowledged = on_acknowledged
      configure_phobos(brokers)
    end

    def publish(email:, suggestion:)
      value = messaging.encode(
        { "email" => email, "suggestion" => suggestion },
        schema_name: "DontForgetMessage",
        namespace: "com.deployagram.demo.quarkus.avro",
        subject: "#{@topic}-value",
      )
      SuggestionWriter.producer.publish(topic: @topic, payload: value)
      @on_acknowledged&.call(@topic)
    end

    def close
      nil
    end

    private

    def messaging
      @messaging ||= AvroTurf::Messaging.new(registry_url: @registry_url, schemas_path: SCHEMAS_PATH,
                                             logger: Logger.new(nil))
    end

    # Phobos reads its Kafka settings from its configuration. Its log goes to a file, which the demo keeps in log/.
    def configure_phobos(brokers)
      FileUtils.mkdir_p(File.dirname(LOG_PATH))
      Phobos.configure(
        "logger" => { "file" => LOG_PATH, "level" => "warn" },
        "kafka" => { "seed_brokers" => brokers, "client_id" => "book-overflow" },
        "producer" => {},
      )
    end
  end
end
