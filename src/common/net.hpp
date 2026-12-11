#pragma once

#include <cstdint>
#include <memory>
#include <string>

namespace grpc {
  class Channel;
  class ServerBuilder;
}

namespace pgaslite {
  // Returns "host:port", or "[host]:port" when host is a bare IPv6 address.
  std::string endpoint_for(const std::string& host, std::uint16_t port);

  std::shared_ptr<grpc::Channel> make_channel(const std::string& endpoint);

  void apply_message_limits(grpc::ServerBuilder& builder);
}
