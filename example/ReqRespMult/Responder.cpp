/*
 * Node B - Message Exchange Peer
 *
 * This node:
 * - Sends periodic messages to Node A (topic Exchange_B2A)
 * - Receives periodic messages from Node A (topic Exchange_A2B)
 */

#include "ChainMessage.h"
#include "rtps/config/FeatureQOS.h"
#include "rtps/entities/Domain.h"
#include "rtps/rtps.h"

#include <atomic>
#include <array>
#include <chrono>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>

using namespace rtps::example;

class NodeB {
 public:
  static constexpr std::size_t kNumChannels = 4;

  NodeB() : m_sent(0), m_received(0) { prepareRTPS(); }

  void run() {
    std::cout << "=== Node B - Message Exchange Peer ===" << std::endl;
    std::cout << "Waiting 5 seconds for discovery..." << std::endl;
    std::this_thread::sleep_for(std::chrono::seconds(5));
    std::cout << "Starting periodic message exchange with Node A..." << std::endl;

    while (true) {
      const uint32_t seq = ++m_sent;
      for (std::size_t i = 0; i < kNumChannels; ++i) {
        sendMessage(seq, i);
      }
      std::this_thread::sleep_for(std::chrono::seconds(1));

      if (seq % 10 == 0) {
        std::cout << "Stats - sent: " << m_sent.load() << ", received: " << m_received.load() << std::endl;
      }
    }
  }

 private:
  rtps::Domain m_domain{rtps::FeatureQOS(
      true, true, false, rtps::HeartbeatPolicyMode::AdaptiveFrequency)};
  std::array<rtps::Writer *, kNumChannels> m_writersToA{};
  std::array<rtps::Reader *, kNumChannels> m_readersFromA{};
  std::array<std::string, kNumChannels> m_topicA2B{};
  std::array<std::string, kNumChannels> m_topicB2A{};

  std::atomic<uint32_t> m_sent;
  std::atomic<uint32_t> m_received;

  void prepareRTPS() {
    auto* part = m_domain.createParticipant();
    if (part == nullptr) {
      std::cerr << "Node B: failed to create participant" << std::endl;
      return;
    }

    m_domain.completeInit();

    for (std::size_t i = 0; i < kNumChannels; ++i) {
      m_topicA2B[i] = "Exchange_A2B_" + std::to_string(i);
      m_topicB2A[i] = "Exchange_B2A_" + std::to_string(i);

      m_readersFromA[i] = m_domain.createReader(*part, m_topicA2B[i].c_str(),
                                                "ChainMessageType", false);
      m_writersToA[i] = m_domain.createWriter(*part, m_topicB2A[i].c_str(),
                                              "ChainMessageType", false, true);
      if (m_readersFromA[i] == nullptr || m_writersToA[i] == nullptr) {
        std::cerr << "Node B: failed to create endpoints for channel " << i << std::endl;
        return;
      }
      m_readersFromA[i]->registerCallback(readerCallback, this);
    }
    std::cout << "Node B initialized" << std::endl;
  }

  void sendMessage(uint32_t sequence, std::size_t channel) {
    if (channel >= kNumChannels || m_writersToA[channel] == nullptr) {
      return;
    }

    ChainMessage msg;
    msg.sequenceNum = sequence;
    msg.timestamp = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                              std::chrono::steady_clock::now().time_since_epoch())
                                              .count());
    std::memset(msg.data, 0, sizeof(msg.data));
    msg.data[0] = 'B';

    uint8_t buffer[ChainMessage::SIZE];
    msg.serialize(buffer);

    auto *change = m_writersToA[channel]->newChange(rtps::ChangeKind_t::ALIVE,
                                                    buffer, ChainMessage::SIZE);
    if (change == nullptr) {
      std::cerr << "Node B: failed to send message #" << sequence
                << " on channel " << channel << std::endl;
      return;
    }

    std::cout << "Node B -> A[" << channel << "]: seq=" << sequence << std::endl;
  }

  static void readerCallback(void* callee, const rtps::ReaderCacheChange& cacheChange) {
    static_cast<NodeB*>(callee)->handleMessage(cacheChange);
  }

  void handleMessage(const rtps::ReaderCacheChange& cacheChange) {
    uint8_t buffer[ChainMessage::SIZE];
    if (!cacheChange.copyInto(buffer, ChainMessage::SIZE)) {
      std::cerr << "Node B: failed to copy received message" << std::endl;
      return;
    }

    ChainMessage msg;
    msg.deserialize(buffer);
    ++m_received;

    std::cout << "Node B <- A: seq=" << msg.sequenceNum << std::endl;
  }
};

int main() {
  rtps::init();
  NodeB nodeB;
  nodeB.run();
  return 0;
}
