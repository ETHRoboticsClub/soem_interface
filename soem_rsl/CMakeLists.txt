cmake_minimum_required(VERSION 3.5)
project(soem_rsl C)

find_package(ament_cmake REQUIRED)

set(OS "linux")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wall -Wextra -Werror")
set(OS_LIBS pthread rt)

message("OS is ${OS}")

set(INCLUDE_DIRS ./soem_rsl
    ./soem_rsl/soem_rsl
    ./soem_rsl/osal
    ./soem_rsl/osal/${OS}
    ./soem_rsl/oshw/${OS})

set(soem_rsl_INCLUDE_INSTALL_DIR include/soem_rsl)
set(soem_rsl_LIB_INSTALL_DIR lib)
set(BUILD_TESTS TRUE)



file(GLOB soem_rsl_SOURCES soem_rsl/soem_rsl/*.c)
file(GLOB OSAL_SOURCES soem_rsl/osal/${OS}/*.c)
file(GLOB OSHW_SOURCES soem_rsl/oshw/${OS}/*.c)

file(GLOB soem_rsl_HEADERS soem_rsl/soem_rsl/*.h)
file(GLOB OSAL_HEADERS soem_rsl/osal/osal.h soem_rsl/osal/${OS}/*.h)
file(GLOB OSHW_HEADERS soem_rsl/oshw/${OS}/*.h)

message(${OSAL_HEADERS})

add_library(soem_rsl STATIC
  ${soem_rsl_SOURCES}
  ${OSAL_SOURCES}
  ${OSHW_SOURCES})
target_link_libraries(soem_rsl ${OS_LIBS})
set_target_properties (soem_rsl PROPERTIES POSITION_INDEPENDENT_CODE ON)
ament_export_libraries(soem_rsl)


target_include_directories(soem_rsl PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/soem_rsl/soem_rsl>
  $<INSTALL_INTERFACE:include/soem_rsl/soem_rsl>)

target_include_directories(soem_rsl PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/soem_rsl/osal>
  $<INSTALL_INTERFACE:include/soem_rsl/soem_rsl>)

target_include_directories(soem_rsl PUBLIC
  $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/soem_rsl/osal/${OS}>
  $<INSTALL_INTERFACE:include/soem_rsl/soem_rsl>)

target_include_directories(soem_rsl
  PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_LIST_DIR}/soem_rsl/oshw/${OS}>
  $<INSTALL_INTERFACE:include/soem_rsl/soem_rsl>)

message("LIB_DIR: ${soem_rsl_LIB_INSTALL_DIR}")

install(TARGETS soem_rsl  DESTINATION lib)


install(FILES
  ${soem_rsl_HEADERS}
  ${OSAL_HEADERS}
  ${OSHW_HEADERS}
  DESTINATION ${soem_rsl_INCLUDE_INSTALL_DIR}
)

install(FILES
  ./soem_rsl/soem_rsl/ethercattype.h
  DESTINATION ${CMAKE_INSTALL_PREFIX}/include
)

# Install core SOEM headers
install(DIRECTORY soem_rsl/soem_rsl/
  DESTINATION include/soem_rsl
  FILES_MATCHING PATTERN "*.h")



ament_export_include_directories(include)
ament_export_libraries(
  soem_rsl
)
#message(${CMAKE_INSTALL_PREFIX})
#add_custom_target(link_target ALL
 #                 COMMAND ${CMAKE_COMMAND} -E create_symlink ${CMAKE_INSTALL_PREFIX}/include/soem_rsl/ethercattype.h ${CMAKE_INSTALL_PREFIX}/include/ethercattype.h
 #                 VERBATIM)

if(BUILD_TESTS) 
  add_subdirectory(soem_rsl/test/linux/slaveinfo)
  add_subdirectory(soem_rsl/test/linux/eepromtool)
  add_subdirectory(soem_rsl/test/linux/simple_test)
endif()

ament_package()