#include <climits>
#include <shared_mutex>
#include <mutex>
#include <algorithm>
#include <sstream>
#include <thread>
#include <cstddef>
#include <zmq.h>

#include <pjtelemetry/datatamer_sink.hpp>


namespace pjtelemetry {

static inline std::string serialize_schema(const DataTamer::Schema& schema) {
  std::ostringstream os;
  os << schema;
  return std::move(os).str();
}

template <typename Integer>
static inline std::byte* little_endian_serialize(std::byte* buffer, Integer value) {
  static_assert(std::is_integral_v<Integer> and not std::is_signed_v<Integer>);

  auto end = buffer + sizeof(Integer);
  auto shift = 0;
  constexpr Integer LAST_BYTE_MASK = static_cast<Integer>(static_cast<std::byte>(-1));

  for (; buffer != end; ++buffer) {
    *buffer = static_cast<std::byte>((value >> shift) & LAST_BYTE_MASK);
    shift += CHAR_BIT;
  }

  return buffer;
}

template <typename Integer>
static inline const std::byte* little_endian_deserialize(const std::byte* buffer, Integer& value) {
  static_assert(std::is_integral_v<Integer> and not std::is_signed_v<Integer>);

  auto end = buffer + sizeof(Integer) / sizeof(std::byte);
  auto shift = 0;

  value = 0;
  for (; buffer != end; ++buffer) {
    value |= std::to_integer<Integer>(*buffer) << shift;
    shift += CHAR_BIT;
  }

  return buffer;
}

class DataTamerSink::Impl {
  using schema_hash_t = decltype(DataTamer::Schema::hash);

  void* m_context = 0;
  void* m_data_publisher = 0;
  void* m_schema_server = 0;

  struct SchemaMapEntry {

    schema_hash_t hash;
    std::string serialized;

    SchemaMapEntry(const DataTamer::Schema& schema) :
        hash(schema.hash),
        serialized(serialize_schema(schema)) {}

    bool operator<(schema_hash_t hash) const {
      return this->hash < hash;
    }

    bool operator==(schema_hash_t hash) const {
      return this->hash == hash;
    }
  };

  std::vector<SchemaMapEntry> m_schema_map;
  std::shared_mutex m_schema_map_mtx;

  std::thread m_schema_server_thread;

public:
  Impl(const std::string& publisher_endpoint, const std::string& schema_server_endpoint) {
    m_context = zmq_ctx_new();
    m_schema_server = zmq_socket(m_context, ZMQ_REP);
    m_data_publisher = zmq_socket(m_context, ZMQ_PUB);

    zmq_bind(m_data_publisher, publisher_endpoint.c_str());
    zmq_bind(m_schema_server, schema_server_endpoint.c_str());

    m_schema_server_thread = std::thread([&]() { run_schema_server(); });
  }

  void run_schema_server() {
    zmq_msg_t rx_msg, tx_msg;
    while (true) {
      zmq_msg_init(&rx_msg);
      zmq_msg_recv(&rx_msg, m_schema_server, 0);

      size_t num_schemas = zmq_msg_size(&rx_msg) / sizeof(schema_hash_t);
      if (num_schemas > 0) {
        std::shared_lock lock(m_schema_map_mtx);
        const std::byte* r_ptr = reinterpret_cast<std::byte*>(zmq_msg_data(&rx_msg));
        for (size_t i = 0; i < num_schemas; ++i) {
          schema_hash_t hash;
          r_ptr = little_endian_deserialize(r_ptr, hash);

          auto schema = lookup_serialized_schema(hash);
          zmq_msg_init_buffer(&tx_msg, schema.data(), schema.size());

          bool is_last = i >= num_schemas - 1;
          zmq_msg_send(&tx_msg, m_schema_server, is_last? 0 : ZMQ_SNDMORE);
        }
      }

      zmq_msg_close(&rx_msg);
    }
  }

  void publish(const DataTamer::Snapshot& snapshot) {
    {
      zmq_msg_t header_msg;
      zmq_msg_init_size(&header_msg,
        sizeof(snapshot.schema_hash) + sizeof(snapshot.timestamp)
      );
      auto w_ptr = reinterpret_cast<std::byte*>(zmq_msg_data(&header_msg));
      w_ptr = little_endian_serialize(w_ptr, snapshot.schema_hash);
      w_ptr = little_endian_serialize(w_ptr, static_cast<uint64_t>(snapshot.timestamp.count()));

      zmq_msg_send(&header_msg, m_data_publisher, ZMQ_SNDMORE);
    }

    zmq_send(m_data_publisher, snapshot.channel_name.data(), snapshot.channel_name.size(), ZMQ_SNDMORE);
    zmq_send(m_data_publisher, snapshot.active_mask.data(), snapshot.active_mask.size(), ZMQ_SNDMORE);
    zmq_send(m_data_publisher, snapshot.payload.data(), snapshot.payload.size(), 0);
  }

  void register_schema(const DataTamer::Schema& schema) {
    std::unique_lock lock(m_schema_map_mtx);

    // Find where we should insert the schema
    auto begin = m_schema_map.begin();
    auto end = m_schema_map.end();
    auto position = std::lower_bound(begin, end, schema.hash);

    // If we already know this schema, do nothing
    if (position != end && position->hash == schema.hash) {
      return;
    }

    // Insert the schema
    m_schema_map.emplace(position, schema);
  }

  ~Impl() {
    if (m_schema_server) { zmq_close(m_schema_server); }
    if (m_data_publisher) { zmq_close(m_data_publisher); }
    if (m_context) { zmq_ctx_destroy(m_context); }
  }

private:
  std::string_view lookup_serialized_schema(uint64_t hash) {
    // Find the schema
    auto end = m_schema_map.end();
    auto position = std::find(m_schema_map.begin(), end, hash);
    if (position == end) {
      return std::string_view {};
    }
    return position->serialized;
  }
};

DataTamerSink::DataTamerSink(const std::string& publisher_endpoint, const std::string& schema_provider_endpoint) {
  m_pimpl = std::make_unique<DataTamerSink::Impl>(publisher_endpoint.c_str(), schema_provider_endpoint.c_str());
}

void DataTamerSink::addChannel(const std::string&, const DataTamer::Schema& schema) {
  m_pimpl->register_schema(schema);
}

bool DataTamerSink::storeSnapshot(const DataTamer::Snapshot& snapshot) {
  m_pimpl->publish(snapshot);
  return true; // Why does this even need to return something?
}

} // namespace pjtelemetry