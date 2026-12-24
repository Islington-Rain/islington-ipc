cmake_minimum_required(VERSION 3.14)
project(islington_ipc VERSION 1.0.0 LANGUAGES CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
  message(WARNING "islington-ipc targets Linux/POSIX (shm_open, sem_open, process-shared "
                  "robust mutex); building on ${CMAKE_SYSTEM_NAME} may fail.")
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

include(GNUInstallDirs)

option(IPC_BUILD_EXAMPLES "Build producer/consumer example processes" ON)
option(IPC_BUILD_BENCHMARKS "Build shm_bench" ON)
option(IPC_BUILD_TESTS "Build unit tests" ON)

find_package(Threads REQUIRED)

add_library(ipc STATIC
  src/SharedMemoryChannel.cpp
)
add_library(ipc::ipc ALIAS ipc)

target_include_directories(ipc PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_include_directories(ipc PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
# shm_open / sem_open live in librt on older glibc; harmless on new glibc.
target_link_libraries(ipc PUBLIC Threads::Threads rt)
target_compile_options(ipc PRIVATE -Wall -Wextra -Wpedantic)

if(IPC_BUILD_EXAMPLES)
  foreach(example shm_producer shm_consumer)
    add_executable(${example} examples/${example}.cpp)
    target_link_libraries(${example} PRIVATE ipc::ipc)
    target_compile_options(${example} PRIVATE -Wall -Wextra -Wpedantic)
  endforeach()
endif()

if(IPC_BUILD_BENCHMARKS)
  add_executable(shm_bench benchmarks/shm_bench.cpp)
  target_link_libraries(shm_bench PRIVATE ipc::ipc)
  target_compile_options(shm_bench PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(IPC_BUILD_TESTS)
  enable_testing()
  add_executable(test_shm_channel tests/test_shm_channel.cpp)
  target_link_libraries(test_shm_channel PRIVATE ipc::ipc)
  target_compile_options(test_shm_channel PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME test_shm_channel COMMAND test_shm_channel)
endif()

# ---- install rules -----------------------------------------------------------
install(TARGETS ipc EXPORT ipcTargets
  ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
)
install(DIRECTORY include/ipc DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT ipcTargets
  FILE ipcTargets.cmake
  NAMESPACE ipc::
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/ipc
)

include(CMakePackageConfigHelpers)
write_basic_package_version_file(
  "${CMAKE_CURRENT_BINARY_DIR}/ipcConfigVersion.cmake"
  VERSION ${PROJECT_VERSION}
  COMPATIBILITY SameMajorVersion
)
file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/ipcConfig.cmake"
  "include(\"\${CMAKE_CURRENT_LIST_DIR}/ipcTargets.cmake\")\n")
install(FILES
  "${CMAKE_CURRENT_BINARY_DIR}/ipcConfig.cmake"
  "${CMAKE_CURRENT_BINARY_DIR}/ipcConfigVersion.cmake"
  DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/ipc
)
