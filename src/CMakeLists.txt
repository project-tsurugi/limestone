file(GLOB SOURCES
        "limestone/*.cpp"
        "limestone/log_entry/*.cpp"
        "limestone/sort/*.cpp"
        "limestone/locator/*.cpp"
        "limestone/replication/*.cpp"
        "limestone/rdma/*.cpp"
        "limestone/remote_recovery/*.cpp"
)

if(ENABLE_RDMA)
    file(GLOB RDMA_SOURCES "limestone/rdma/rdma_comm/*.cpp" "limestone/remote_recovery/rdma_comm/*.cpp")
else()
    file(GLOB RDMA_SOURCES "limestone/rdma/null/*.cpp" "limestone/remote_recovery/null/*.cpp")
endif()
list(APPEND SOURCES ${RDMA_SOURCES})

add_library(${package_name}
        ${SOURCES}
)

set_target_properties(${package_name}
        PROPERTIES
                INSTALL_RPATH "\$ORIGIN"
                OUTPUT_NAME ${export_name}
)
target_include_directories(${package_name}
        PRIVATE ./limestone
)

target_link_libraries(${package_name}
        PUBLIC limestone-api
        PRIVATE Boost::boost
        PRIVATE Boost::filesystem
        PRIVATE glog::glog
        PRIVATE nlohmann_json::nlohmann_json
        PRIVATE OpenSSL::SSL
        PRIVATE OpenSSL::Crypto
)

if(ENABLE_RDMA)
    target_compile_definitions(${package_name} PRIVATE LIMESTONE_ENABLE_RDMA)
    target_link_libraries(${package_name} PRIVATE rdma_comm rdma_handshake rdma_file_transfer)
endif()

if (ENABLE_ALTIMETER)
    target_link_libraries(${package_name}
        PRIVATE altimeter
    )
endif()

set_compile_options(${package_name})

install_custom(${package_name} ${export_name})

if(ENABLE_RDMA)
    if(NOT DEFINED rdma_comm_RUNTIME_LIBRARIES)
        message(FATAL_ERROR "rdma_comm_RUNTIME_LIBRARIES is not defined")
    endif()
    if(NOT rdma_comm_RUNTIME_LIBRARIES)
        message(FATAL_ERROR "rdma_comm_RUNTIME_LIBRARIES is empty")
    endif()
    if(NOT DEFINED rdma_file_transfer_RUNTIME_LIBRARIES)
        message(FATAL_ERROR "rdma_file_transfer_RUNTIME_LIBRARIES is not defined")
    endif()
    if(NOT rdma_file_transfer_RUNTIME_LIBRARIES)
        message(FATAL_ERROR "rdma_file_transfer_RUNTIME_LIBRARIES is empty")
    endif()
    if(NOT DEFINED rdma_comm_VENDOR_RUNTIME_LIBRARIES)
        message(FATAL_ERROR "rdma_comm_VENDOR_RUNTIME_LIBRARIES is not defined")
    endif()
    if(NOT rdma_comm_VENDOR_RUNTIME_LIBRARIES)
        message(FATAL_ERROR "rdma_comm_VENDOR_RUNTIME_LIBRARIES is empty")
    endif()

    install(
        FILES ${rdma_comm_RUNTIME_LIBRARIES} ${rdma_file_transfer_RUNTIME_LIBRARIES}
        DESTINATION "${CMAKE_INSTALL_LIBDIR}"
        COMPONENT Runtime
    )
    install(
        FILES ${rdma_comm_VENDOR_RUNTIME_LIBRARIES}
        DESTINATION "${CMAKE_INSTALL_LIBDIR}/rdma_comm"
        COMPONENT Runtime
    )
endif()

# for tests
add_library(limestone-impl INTERFACE)

target_include_directories(limestone-impl
        INTERFACE .
        )

target_link_libraries(limestone-impl
        INTERFACE ${package_name}
        INTERFACE Boost::boost
        INTERFACE Boost::filesystem
        INTERFACE glog::glog
        INTERFACE nlohmann_json::nlohmann_json
        INTERFACE OpenSSL::SSL
        INTERFACE OpenSSL::Crypto
)

if(ENABLE_RDMA)
    target_compile_definitions(limestone-impl INTERFACE LIMESTONE_ENABLE_RDMA)
    target_link_libraries(limestone-impl INTERFACE rdma_comm rdma_handshake rdma_file_transfer)
endif()

# utils
file(GLOB DBLOGUTIL_SOURCES
        "limestone/dblogutil/*.cpp"
)

add_executable(dblogutil ${DBLOGUTIL_SOURCES})
target_include_directories(dblogutil
        PRIVATE ./limestone
        )
target_link_libraries(dblogutil PRIVATE limestone-impl PRIVATE glog::glog gflags::gflags)
set_target_properties(dblogutil
        PROPERTIES
                INSTALL_RPATH "\$ORIGIN/../${CMAKE_INSTALL_LIBDIR}"
                RUNTIME_OUTPUT_NAME "tglogutil"
)
install_custom(dblogutil dblogutil)

# replica command
file(GLOB REPLICA_SOURCES
        "limestone/replica/*.cpp"
)

add_executable(replica ${REPLICA_SOURCES})
target_include_directories(replica
        PRIVATE ./limestone
)
target_link_libraries(replica PRIVATE limestone-impl PRIVATE glog::glog)
set_target_properties(replica
        PROPERTIES
                INSTALL_RPATH "\$ORIGIN/../${CMAKE_INSTALL_LIBDIR}"
                RUNTIME_OUTPUT_NAME "tgreplica"
)
if (INSTALL_EXPERIMENTAL_TOOLS)
    install_custom(replica replica)
endif()

# log sender command (the source side of the remote recovery). It has only the rdma mode
if(ENABLE_RDMA)
    file(GLOB LOGSENDER_SOURCES
            "limestone/logsender/*.cpp"
    )

    add_executable(logsender ${LOGSENDER_SOURCES})
    target_include_directories(logsender
            PRIVATE ./limestone
    )
    target_link_libraries(logsender PRIVATE limestone-impl PRIVATE glog::glog)
    set_target_properties(logsender
            PROPERTIES
                    INSTALL_RPATH "\$ORIGIN/../${CMAKE_INSTALL_LIBDIR}"
                    RUNTIME_OUTPUT_NAME "tglogsender"
    )
    if (INSTALL_EXPERIMENTAL_TOOLS)
        install_custom(logsender logsender)
    endif()
endif()
