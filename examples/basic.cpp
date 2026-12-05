#include "pgaslite/pgas.hpp"

#include <cstdint>
#include <iostream>
#include <vector>

int main() {
    pgaslite::Node client("127.0.0.1", 0);
    pgaslite::Node owner("127.0.0.1", 0);

    owner.create_region("accounting", 1024);
    owner.start();
    client.start();

    const pgaslite::Peer remote{"127.0.0.1", owner.port()};
    const std::vector<std::uint8_t> update{0, 0, 0, 42};
    client.put(remote, "accounting", 16, update);

    const auto result = client.get(remote, "accounting", 16, update.size());
    std::cout << "Read " << result.size() << " bytes from the remote region\n";

    client.stop();
    owner.stop();
    return 0;
}
