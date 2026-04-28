#include "rtps/communication/MockNetworkRouter.h"
#include "rtps/communication/MockNetworkDriver.h"

#include <algorithm>

using rtps::MockNetworkRouter;

MockNetworkRouter &MockNetworkRouter::instance() {
  static MockNetworkRouter router;
  return router;
}

void MockNetworkRouter::registerDriver(MockNetworkDriver *driver) {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);
  m_drivers.push_back(driver);
}

void MockNetworkRouter::unregisterDriver(MockNetworkDriver *driver) {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);
  m_drivers.erase(
      std::remove(m_drivers.begin(), m_drivers.end(), driver),
      m_drivers.end());
}

bool MockNetworkRouter::isPortBound(Ip4Port_t port,
                                     const MockNetworkDriver *excludeDriver) const {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);
  if (isMultiCastPort(port)) {
    return false;
  }
  for (const auto *driver : m_drivers) {
    if (driver == excludeDriver) {
      continue;
    }
    if (driver->hasConnection(port)) {
      return true;
    }
  }
  return false;
}

void MockNetworkRouter::setDropFilter(DropFilter filter) {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);
  m_dropFilter = std::move(filter);
}

void MockNetworkRouter::setDropRate(double rate) {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);
  m_dropRate = rate;
}

void MockNetworkRouter::clearDropPolicy() {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);
  m_dropFilter = nullptr;
  m_dropRate = 0.0;
}

void MockNetworkRouter::reset() {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);
  m_drivers.clear();
  m_dropFilter = nullptr;
  m_dropRate = 0.0;
  m_rng.seed(42);
}

bool MockNetworkRouter::shouldDrop(const PacketInfo &info) {
  if (m_dropFilter && m_dropFilter(info)) {
    return true;
  }
  if (m_dropRate > 0.0) {
    std::uniform_real_distribution<double> dist(0.0, 1.0);
    return dist(m_rng) < m_dropRate;
  }
  return false;
}

void MockNetworkRouter::routePacket(MockNetworkDriver *sender,
                                     PacketInfo &info) {
  std::lock_guard<std::recursive_mutex> lock(m_mutex);

  if (shouldDrop(info)) {
    return;
  }

  bool isMulticast = isMultiCastPort(info.destPort);

  // Serialize the buffer data for delivery
  const uint8_t *data = info.buffer.m_buf.data();
  size_t len = info.buffer.m_buf.size();

  for (auto *driver : m_drivers) {
    if (!isMulticast && driver == sender) {
      continue;
    }
    if (driver->hasConnection(info.destPort)) {
      driver->deliverPacket(info.destPort, data, len,
                            info.destAddr, info.srcPort);
    }
  }
}
