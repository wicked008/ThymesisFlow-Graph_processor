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

include_directories(include/arrow)
include_directories(include/arrow_generated)
include_directories(include/grpc)
include_directories(include/absl)
include_directories(include/protobuf)

# message(STATUS "cmake before: ${CMAKE_BUILD_TYPE}\n")

set(CMAKE_BUILD_TYPE Debug)
# message(STATUS "cmake after: ${CMAKE_BUILD_TYPE}\n")

if (CMAKE_BUILD_TYPE STREQUAL "Debug")
    link_directories(lib/debug)
endif()
if (CMAKE_BUILD_TYPE STREQUAL "Release")
    link_directories(lib/release)
endif()

set(ARROW_LINK_LIBS)

list(APPEND ARROW_LINK_LIBS libarrow.so)

set(CMAKE_CXX_FLAGS -std=c++17)

add_executable(main main.cc)
# target_link_libraries(main PRIVATE Arrow::arrow_shared ${PARQUET_LINK_LIBS})

target_link_libraries(main ${ARROW_LINK_LIBS})

# SET(CMAKE_CXX_FLAGS  "${CMAKE_CXX_FLAGS} -ggdb")
