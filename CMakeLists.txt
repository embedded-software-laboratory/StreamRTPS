cmake_minimum_required(VERSION 3.10)
project(embeddedRTPS-Desktop)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_BUILD_TYPE RelWithDebInfo)

set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR})
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR})
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR})

option(EMBRTPS_STATIC_EXAMPLES "Link example executables as static binaries where supported" ON)
option(EMBRTPS_FULLY_STATIC_EXAMPLES "Force fully static example binaries (-static); requires static system/LTTng libraries" OFF)
option(EMBRTPS_ENABLE_TRACING "Enable LTTng-based tracing support" ON)

function(configure_static_example target_name)
    if(EMBRTPS_STATIC_EXAMPLES AND UNIX AND NOT APPLE)
        # Keep C++ runtime static by default while allowing dynamic system/LTTng libs.
        target_link_options(${target_name} PRIVATE -static-libgcc -static-libstdc++)
        if(EMBRTPS_FULLY_STATIC_EXAMPLES)
            target_link_options(${target_name} PRIVATE -static)
        endif()
    endif()
endfunction()

# Add micro-CDR
add_subdirectory(thirdparty/Micro-CDR)

# Tracepoint providers (require LTTng-UST for probe registration symbols)
find_package(LTTngUST REQUIRED)

add_library(tracepoint_providers STATIC
    "tracepoint/embeddedrtps_trace.cpp"
    "tracepoint/sft_trace.cpp"
)
target_include_directories(tracepoint_providers PUBLIC tracepoint)
target_link_libraries(tracepoint_providers PUBLIC LTTng::UST)

# embeddedRTPS
add_library(embeddedrtps STATIC "")

include_directories(${microcdr_embeddedrtps_SOURCE_DIR}/include)
include_directories(${PROJECT_SOURCE_DIR}/tracepoint)

target_include_directories(embeddedrtps PUBLIC include ${microcdr_embeddedrtps_SOURCE_DIR}/include tracepoint)

target_sources(embeddedrtps
        PRIVATE
        "src/rtps.cpp"
        "src/ThreadPool.cpp"
        "src/communication/UdpDriver.cpp"
        "src/discovery/ParticipantProxyData.cpp"
        "src/discovery/SPDPAgent.cpp"
        "src/discovery/SEDPAgent.cpp"
        "src/discovery/STNEAgent.cpp"
        "src/discovery/StreamHandshake.cpp"
        "src/discovery/TopicData.cpp"
        "src/entities/Domain.cpp"
        "src/entities/Participant.cpp"
        "src/entities/StatelessReader.cpp"
        "src/messages/MessageReceiver.cpp"
        "src/messages/MessageTypes.cpp"
        "src/storages/UnorderedHistoryCache.cpp"
        "src/storages/OrderedHistoryCache.cpp"
        "src/storages/PBufWrapper.cpp"
        "src/entities/transient/HeartbeatPolicy.cpp"
)


if(EMBRTPS_ENABLE_TRACING)
    target_link_libraries(embeddedrtps PUBLIC microcdr_embeddedrtps tracepoint_providers)
else()
    target_compile_definitions(embeddedrtps PUBLIC EMBRTPS_DISABLE_TRACING)
    target_link_libraries(embeddedrtps PUBLIC microcdr_embeddedrtps)
endif()
target_compile_options(embeddedrtps PUBLIC -fexceptions)

# Chain test example
add_subdirectory(example/MessageChain)
add_subdirectory(example/ReqResp)
add_subdirectory(example/ReqRespRel)
add_subdirectory(example/ReqRespMult)
add_subdirectory(tracer)
add_subdirectory(tests_unit)
add_subdirectory(tests_integration)
