cmake_minimum_required(VERSION 3.22 FATAL_ERROR)

project(apache-io)

# find_package(Arrow REQUIRED)
#
# find_package(Parquet REQUIRED)
# # set(ARROW_PARQUET ON)
# # Prefer shared linkage but use static if shared build is deactivated
# if(ARROW_BUILD_SHARED)
#   set(PARQUET_LINK_LIBS parquet_shared)
# else()
#   set(PARQUET_LINK_LIBS parquet_static)
# endif()
# # find_package(ArrowDataset REQUIRED)

# include_directories(include/arrow)
# include_directories(include/arrow_generated)
# # include_directories(include/grpc)
# # include_directories(include/absl)
# # include_directories(include/protobuf)
#
# include_directories(graph)
# # message(STATUS "cmake before: ${CMAKE_BUILD_TYPE}\n")
#
# set(CMAKE_BUILD_TYPE Debug)
# # message(STATUS "cmake after: ${CMAKE_BUILD_TYPE}\n")
#
# if (CMAKE_BUILD_TYPE STREQUAL "Debug")
#     link_directories(lib/debug)
# endif()
# if (CMAKE_BUILD_TYPE STREQUAL "Release")
#     link_directories(lib/release)
# endif()
#
# set(ARROW_LINK_LIBS)
#
# list(APPEND ARROW_LINK_LIBS libarrow.so)

set(CMAKE_CXX_FLAGS -std=c++17)
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -O2")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17 -O2")

# find_package(Protobuf REQUIRED)
# find_package(gRPC REQUIRED)
# Adding a standalone gRPC for cache channel
include(FetchContent)
FetchContent_Declare(
  gRPC
  GIT_REPOSITORY https://github.com/grpc/grpc
  GIT_TAG        v1.49.4 # v1.47.5  # e.g v1.28.0
)
set(FETCHCONTENT_QUIET OFF)
FetchContent_MakeAvailable(gRPC)

# Proto file
get_filename_component(hw_proto "protos/tf_grpc_cache.proto" ABSOLUTE)

get_filename_component(hw_proto_path "${hw_proto}" PATH)

# Generated sources
set(hw_proto_srcs "${CMAKE_CURRENT_BINARY_DIR}/tf_grpc_cache.pb.cc")
set(hw_proto_hdrs "${CMAKE_CURRENT_BINARY_DIR}/tf_grpc_cache.pb.h")
set(hw_grpc_srcs "${CMAKE_CURRENT_BINARY_DIR}/tf_grpc_cache.grpc.pb.cc")
set(hw_grpc_hdrs "${CMAKE_CURRENT_BINARY_DIR}/tf_grpc_cache.grpc.pb.h")

add_custom_command(
      OUTPUT "${hw_proto_srcs}" "${hw_proto_hdrs}" "${hw_grpc_srcs}" "${hw_grpc_hdrs}"
      COMMAND $<TARGET_FILE:protoc>
      # COMMAND protobuf::protoc
      ARGS --grpc_out "${CMAKE_CURRENT_BINARY_DIR}"
        --cpp_out "${CMAKE_CURRENT_BINARY_DIR}"
        -I "${hw_proto_path}"
        --plugin=protoc-gen-grpc="$<TARGET_FILE:grpc_cpp_plugin>"
        "${hw_proto}"
      DEPENDS "${hw_proto}")

# Include generated *.pb.h files
include_directories("${CMAKE_CURRENT_BINARY_DIR}")

# rg_grpc_proto
add_library(hw_grpc_proto
  ${hw_proto_srcs}
  ${hw_proto_hdrs}
  ${hw_grpc_srcs}
  ${hw_grpc_hdrs})

# target_include_directories(hw_grpc_proto
#     PUBLIC
#         ${CMAKE_CURRENT_BINARY_DIR}/_deps/grpc-src/include
#         ${CMAKE_CURRENT_BINARY_DIR}/_deps/grpc-build
#         # ${CMAKE_CURRENT_SOURCE_DIR}/include/protobuf
# )
# message(${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(hw_grpc_proto
  grpc++_reflection
  grpc++
  libprotobuf
  )

include_directories(include/arrow)
include_directories(include/arrow_generated)
# include_directories(include/grpc)
# include_directories(include/absl)
include_directories(include/protobuf)

include_directories(graph)
message(STATUS "cmake before: ${CMAKE_BUILD_TYPE}\n")

set(CMAKE_BUILD_TYPE Debug)
message(STATUS "cmake after: ${CMAKE_BUILD_TYPE}\n")

if (CMAKE_BUILD_TYPE STREQUAL "Debug")
    link_directories(lib/debug)
endif()
if (CMAKE_BUILD_TYPE STREQUAL "Release")
    link_directories(lib/release)
endif()

set(ARROW_LINK_LIBS)

list(APPEND ARROW_LINK_LIBS libarrow.so)

find_package(OpenMP REQUIRED)
add_executable(main main.cc
    # tf_grpc_cache.pb.cc
    # tf_grpc_cache.pb.h
    # tf_grpc_cache.grpc.pb.cc
    # tf_grpc_cache.grpc.pb.h
    graph/GraphManager.cpp
    graph/GraphManager.h
    graph/graph_helper.cpp
    graph/graph_helper.h
    graph/graph_helper_arrow.cpp
    graph/graph_helper_arrow.h
    graph/custom_cache.cpp
    graph/custom_cache.h
    # "${CMAKE_CURRENT_BINARY_DIR}/tf_grpc_cache.pb.cc"
    # "${CMAKE_CURRENT_BINARY_DIR}/tf_grpc_cache.grpc.pb.cc"

    # tests.h
    )
# target_link_libraries(main PRIVATE Arrow::arrow_shared ${PARQUET_LINK_LIBS})

add_executable(main1 main_server.cc
    graph/GraphManager.cpp
    graph/GraphManager.h
    graph/graph_helper.cpp
    graph/graph_helper.h
    graph/graph_helper_arrow.cpp
    graph/graph_helper_arrow.h
    graph/custom_cache.cpp
    graph/custom_cache.h
    )

target_link_libraries(main
    hw_grpc_proto
    ${ARROW_LINK_LIBS}
    OpenMP::OpenMP_CXX

    # grpc++_reflection
    # grpc++
    # protobuf::libprotobuf
    )

target_link_libraries(main1
    hw_grpc_proto
    ${ARROW_LINK_LIBS}
    OpenMP::OpenMP_CXX
    )
# SET(CMAKE_CXX_FLAGS  "${CMAKE_CXX_FLAGS} -ggdb")
