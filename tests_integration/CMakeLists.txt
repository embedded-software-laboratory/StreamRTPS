# Build a mock-driver variant of embeddedrtps
add_library(embeddedrtps_mock STATIC "")

target_include_directories(embeddedrtps_mock PUBLIC
    ${PROJECT_SOURCE_DIR}/include
    ${microcdr_embeddedrtps_SOURCE_DIR}/include
    ${PROJECT_SOURCE_DIR}/tracepoint
)

target_sources(embeddedrtps_mock PRIVATE
    ${PROJECT_SOURCE_DIR}/src/rtps.cpp
    ${PROJECT_SOURCE_DIR}/src/ThreadPool.cpp
    ${PROJECT_SOURCE_DIR}/src/communication/UdpDriver.cpp
    ${PROJECT_SOURCE_DIR}/src/communication/MockNetworkDriver.cpp
    ${PROJECT_SOURCE_DIR}/src/communication/MockNetworkRouter.cpp
    ${PROJECT_SOURCE_DIR}/src/discovery/ParticipantProxyData.cpp
    ${PROJECT_SOURCE_DIR}/src/discovery/SPDPAgent.cpp
    ${PROJECT_SOURCE_DIR}/src/discovery/SEDPAgent.cpp
    ${PROJECT_SOURCE_DIR}/src/discovery/STNEAgent.cpp
    ${PROJECT_SOURCE_DIR}/src/discovery/StreamHandshake.cpp
    ${PROJECT_SOURCE_DIR}/src/discovery/TopicData.cpp
    ${PROJECT_SOURCE_DIR}/src/entities/Domain.cpp
    ${PROJECT_SOURCE_DIR}/src/entities/Participant.cpp
    ${PROJECT_SOURCE_DIR}/src/entities/StatelessReader.cpp
    ${PROJECT_SOURCE_DIR}/src/messages/MessageReceiver.cpp
    ${PROJECT_SOURCE_DIR}/src/messages/MessageTypes.cpp
    ${PROJECT_SOURCE_DIR}/src/storages/UnorderedHistoryCache.cpp
    ${PROJECT_SOURCE_DIR}/src/storages/OrderedHistoryCache.cpp
    ${PROJECT_SOURCE_DIR}/src/storages/PBufWrapper.cpp
    ${PROJECT_SOURCE_DIR}/src/entities/transient/HeartbeatPolicy.cpp
)

target_compile_definitions(embeddedrtps_mock PUBLIC
    EMBRTPS_USE_MOCK_DRIVER
)

target_link_libraries(embeddedrtps_mock PUBLIC microcdr_embeddedrtps)
if(EMBRTPS_ENABLE_TRACING)
    target_link_libraries(embeddedrtps_mock PUBLIC tracepoint_providers)
endif()
target_compile_options(embeddedrtps_mock PUBLIC -fexceptions)

# Integration tests
add_executable(test_mock_reliable test_mock_reliable.cpp)
target_link_libraries(test_mock_reliable PRIVATE embeddedrtps_mock)
configure_static_example(test_mock_reliable)

enable_testing()
add_test(NAME test_mock_reliable COMMAND test_mock_reliable)
