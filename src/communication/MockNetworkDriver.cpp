#include "rtps/communication/MockNetworkDriver.h"
#include "rtps/communication/MockNetworkRouter.h"
#include "rtps/utils/udpUtils.h"

using rtps::MockNetworkDriver;

std::array<uint8_t, 4> MockNetworkDriver::m_ip = {10, 0, 0, 1};

MockNetworkDriver::MockNetworkDriver(udpRxFunc_fp callback, void *args)
    : m_rxCallback(callback), m_callbackArgs(args) {
  MockNetworkRouter::instance().registerDriver(this);
}

MockNetworkDriver::~MockNetworkDriver() {
  MockNetworkRouter::instance().unregisterDriver(this);
}

const rtps::MockConnection *
MockNetworkDriver::createUdpConnection(Ip4Port_t receivePort) {
  for (auto &conn : m_conns) {
    if (conn.port == receivePort) {
      return &conn;
    }
  }

  m_conns.emplace_back(receivePort);
  return &m_conns.back();
}

bool MockNetworkDriver::canBindPort(Ip4Port_t port) const {
  // Check if any other driver already has this port bound
  return !MockNetworkRouter::instance().isPortBound(port, this);
}

bool MockNetworkDriver::joinMultiCastGroup(ip4_struct_t /*addr*/) const {
  return true;
}

void MockNetworkDriver::sendPacket(PacketInfo &info) {
  MockNetworkRouter::instance().routePacket(this, info);
}

bool MockNetworkDriver::isSameSubnet(ip4_struct_t addr) {
  ip4_struct_t dev_ip_addr =
      transformIP4ToU32(m_ip[0], m_ip[1], m_ip[2], m_ip[3]);
  return (addr.addr & 0x00FFFFFF) == (dev_ip_addr.addr & 0x00FFFFFF);
}

void MockNetworkDriver::updateIP() {
  // Static mock IP, nothing to update
}

bool MockNetworkDriver::hasConnection(Ip4Port_t port) const {
  for (const auto &conn : m_conns) {
    if (conn.port == port) {
      return true;
    }
  }
  return false;
}

void MockNetworkDriver::deliverPacket(Ip4Port_t destPort, const uint8_t *data,
                                       size_t len, ip4_struct_t srcAddr,
                                       Ip4Port_t srcPort) {
  if (m_rxCallback == nullptr) {
    return;
  }

  std::vector<uint8_t> buf(data, data + len);
  ip_struct_t addr{};
  addr.u_addr.ip4 = srcAddr;
  addr.type = ip_addr_type_enum::IPADDR_TYPE_V4;

  m_rxCallback(m_callbackArgs, destPort, std::move(buf), &addr, srcPort);
}
