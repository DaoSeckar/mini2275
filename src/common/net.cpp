#include "common/net.hpp"
#include "common/limits.hpp"

#include <grpcpp/grpcpp.h>

namespace pgaslite {
  std::string endpoint_for(const std::string& host, std::uint16_t port) {
    if (host.find(':') != std::string::npos && host.front() != '[') {
      return "[" + host + "]:" + std::to_string(port);
    }
    return host + ":" + std::to_string(port);
  }

  std::shared_ptr<grpc::Channel> make_channel(const std::string& endpoint) {
    grpc::ChannelArguments arguments;
    arguments.SetMaxReceiveMessageSize(max_rpc_message_size);
    arguments.SetMaxSendMessageSize(max_rpc_message_size);
    return grpc::CreateCustomChannel(endpoint, grpc::InsecureChannelCredentials(), arguments);
  }

  void apply_message_limits(grpc::ServerBuilder& builder) {
    builder.SetMaxReceiveMessageSize(max_rpc_message_size);
    builder.SetMaxSendMessageSize(max_rpc_message_size);
  }
}
