#include <data_tamer/data_sink.hpp>

namespace pjtelemetry {

class DataTamerSink : public DataTamer::DataSinkBase {
  DataTamerSink(const std::string& publisher_endpoint, const std::string& schema_provider_endpoint);

  virtual void addChannel(const std::string& name, const DataTamer::Schema& schema) override;
protected:
  virtual bool storeSnapshot(const DataTamer::Snapshot& snapshot) override;

private:
  class Impl;
  std::unique_ptr<Impl> m_pimpl;
  Impl& impl() const;
};

} // namespace pjtelemetry