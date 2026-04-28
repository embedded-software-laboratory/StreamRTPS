#ifndef RTPS_MOCKNETWORKROUTER_H
#define RTPS_MOCKNETWORKROUTER_H

#include "rtps/communication/PacketInfo.h"
#include "rtps/utils/udpUtils.h"

#include <functional>
#include <mutex>
#include <random>
#include <vector>

namespace rtps {

class MockNetworkDriver;

class MockNetworkRouter {
public:
  static MockNetworkRouter &instance();

  void registerDriver(MockNetworkDriver *driver);
  void unregisterDriver(MockNetworkDriver *driver);

  bool isPortBound(Ip4Port_t port, const MockNetworkDriver *excludeDriver) const;

  using DropFilter = std::function<bool(const PacketInfo &info)>;
  void setDropFilter(DropFilter filter);
  void setDropRate(double rate);
  void clearDropPolicy();

  void routePacket(MockNetworkDriver *sender, PacketInfo &info);

  void reset();

private:
  MockNetworkRouter() = default;
  mutable std::recursive_mutex m_mutex;
  std::vector<MockNetworkDriver *> m_drivers;
  DropFilter m_dropFilter;
  double m_dropRate = 0.0;
  std::mt19937 m_rng{42};

  bool shouldDrop(const PacketInfo &info);
};

} // namespace rtps

#endif // RTPS_MOCKNETWORKROUTER_H
