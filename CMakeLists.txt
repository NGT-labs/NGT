cmake_minimum_required(VERSION 3.5...3.31)

project(ngt)

if(CMAKE_VERSION VERSION_GREATER "3.8")
    # Enable Link Time Optimization (LTO)
    cmake_policy(SET CMP0069 NEW)
    include(CheckIPOSupported)
    check_ipo_supported(RESULT LTO_SUPPORTED OUTPUT LTO_ERROR)
endif()         
if(LTO_SUPPORTED)
    message(STATUS "LTO enabled")
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION TRUE)
else()
    message(STATUS "LTO not supported: ${LTO_ERROR}")
endif()
file(STRINGS "VERSION" ngt_VERSION)
message(STATUS "VERSION: ngt ${ngt_VERSION}")
string(REGEX MATCH "^[0-9]+" ngt_VERSION_MAJOR ${ngt_VERSION})

set(ngt_VERSION ${ngt_VERSION})
set(ngt_SOVERSION ${ngt_VERSION_MAJOR})

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE "Release")
endif(NOT CMAKE_BUILD_TYPE)
string(TOLOWER ${CMAKE_BUILD_TYPE} CMAKE_BUILD_TYPE_LOWER)
message(STATUS "CMAKE_BUILD_TYPE: ${CMAKE_BUILD_TYPE}")
message(STATUS "CMAKE_BUILD_TYPE_LOWER: ${CMAKE_BUILD_TYPE_LOWER}")

if(DEFINED QBG_DISTANCE_SHIFT)
    add_compile_definitions(QBG_DISTANCE_SHIFT=${QBG_DISTANCE_SHIFT})
    message(STATUS "QBG_DISTANCE_SHIFT: ${QBG_DISTANCE_SHIFT}")
endif()

if(${NGT_SHARED_MEMORY_ALLOCATOR})
    set(NGT_QBG_DISABLED TRUE)
endif(${NGT_SHARED_MEMORY_ALLOCATOR})

# The flat object repository is enabled by default. Pass
# -DNGT_FLAT_OBJECT_REPOSITORY=OFF to keep the legacy pointer array.
option(NGT_FLAT_OBJECT_REPOSITORY "Use the flat object repository instead of the pointer array" ON)

# Link the ngt/qbg CLI executables against the static library so they need
# no libngt.so at run time; BLAS/LAPACK/OpenMP are linked explicitly. Used
# by the self-contained CLI binaries bundled in the Python wheels.
option(NGT_CLI_STATIC "Build self-contained CLI binaries linked against the static library" OFF)

# The flat object repository keeps objects in a process-local mapped region,
# therefore it is incompatible with the shared memory allocator, which manages
# persistent objects in its own mapped file. Disable the flat repository when
# the shared memory allocator is enabled.
if(${NGT_SHARED_MEMORY_ALLOCATOR})
    if(${NGT_FLAT_OBJECT_REPOSITORY})
        message(STATUS "NGT_FLAT_OBJECT_REPOSITORY is disabled because NGT_SHARED_MEMORY_ALLOCATOR is enabled.")
    endif()
    set(NGT_FLAT_OBJECT_REPOSITORY FALSE)
endif(${NGT_SHARED_MEMORY_ALLOCATOR})

# The flat object repository relies on the POSIX anonymous mmap, which is not
# available on Windows. Keep the legacy repository there.
if(WIN32)
    if(${NGT_FLAT_OBJECT_REPOSITORY})
        message(STATUS "NGT_FLAT_OBJECT_REPOSITORY is disabled because the flat object repository does not support Windows.")
    endif()
    set(NGT_FLAT_OBJECT_REPOSITORY FALSE)
endif(WIN32)

# The flat object repository is implemented on Linux and macOS only. Keep the
# legacy repository on the other platforms.
if(NOT CMAKE_SYSTEM_NAME MATCHES "^(Linux|Darwin)$")
    if(${NGT_FLAT_OBJECT_REPOSITORY})
        message(STATUS "NGT_FLAT_OBJECT_REPOSITORY is disabled because the flat object repository does not support this platform.")
    endif()
    set(NGT_FLAT_OBJECT_REPOSITORY FALSE)
endif()

if(${UNIX})
    set(CMAKE_BUILD_WITH_INSTALL_RPATH TRUE)

    if(CMAKE_VERSION VERSION_LESS 3.1)
        set(BASE_OPTIONS "-Wall -std=gnu++0x -lrt")
        set(NGT_FOREST OFF)
        message(STATUS "NGT_FOREST is disabled (requires CMake >= 3.1 and C++17)")

        if(${NGT_AVX_DISABLED})
            message(STATUS "AVX will not be used to compute distances.")
        endif()

        if(${NGT_OPENMP_DISABLED})
            message(STATUS "OpenMP is disabled.")
        else()
            set(BASE_OPTIONS "${BASE_OPTIONS} -fopenmp")
        endif()

        if(${NGT_ASSERT_DISABLED})
            message(STATUS "assert() is disabled.")
            set(BASE_OPTIONS "${BASE_OPTIONS} -DNDEBUG")
        endif()

        set(CMAKE_CXX_FLAGS_DEBUG "-g ${BASE_OPTIONS}")

        if(${NGT_MARCH_NATIVE_DISABLED})
            message(STATUS "Compile option -march=native is disabled.")
            set(CMAKE_CXX_FLAGS_RELEASE "-O2 ${BASE_OPTIONS}")
        else()
            set(CMAKE_CXX_FLAGS_RELEASE "-O3 -march=native ${BASE_OPTIONS}")
        endif()
    else()
        set(NGT_FOREST ON)
        if (CMAKE_BUILD_TYPE_LOWER STREQUAL "release")
            set(CMAKE_CXX_FLAGS_RELEASE "")
            if(${NGT_MARCH_NATIVE_DISABLED})
                message(STATUS "Compile option -march=native is disabled.")
                add_compile_options(-O2 -DNDEBUG)
            elseif(${NGT_AVX2})
                add_compile_options(-O3 -ffast-math -march=haswell -DNDEBUG)
            elseif(NGT_AVX_DISABLED OR NGT_SIMD_DISABLED)
                if(CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64|i.86)$")
                    message(STATUS "AVX will not be used to compute distances.")
                    add_compile_options(-O3 -ffast-math -march=x86-64 -DNDEBUG)
		else()
                    if(CMAKE_SYSTEM_PROCESSOR STREQUAL "aarch64" OR
                       CMAKE_SYSTEM_PROCESSOR STREQUAL "arm64")
                        message(STATUS "ARM64 detected: NEON is mandatory, disable SIMD logically")
                        add_compile_options(-O3 -ffast-math -DNDEBUG)
		    else()
                        message(STATUS "NEON will not be used to compute distances.")
                        add_compile_options(-O3 -ffast-math -mno-neon -DNDEBUG)
                    endif()
                endif()
            else()
                if(${NGT_SANITIZE})
                    add_compile_options(-march=native -fsanitize=address -g -O1)
                    add_link_options(-fsanitize=address)
                else()
		    add_compile_options(-O3 -ffast-math -march=native -DNDEBUG)
                endif()
            endif()
        endif()
        add_compile_options(-Wall)
        if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
            add_compile_options(-Wno-deprecated-literal-operator)
            add_compile_options(-Wno-vla-cxx-extension)
        endif()
        add_compile_options(-Wno-overloaded-virtual)
        if(${NGT_OPENMP_DISABLED})
            message(STATUS "OpenMP is disabled.")
        else()
            if(CMAKE_CXX_COMPILER_ID STREQUAL "AppleClang")
                if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS "8.1.0")
                    message(FATAL_ERROR "Insufficient AppleClang version")
                endif()
                cmake_minimum_required(VERSION 3.16)
            endif()
            find_package(OpenMP REQUIRED)
            set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${OpenMP_CXX_FLAGS}")
        endif()
        set(CMAKE_CXX_STANDARD 17) # for forest
        set(CMAKE_CXX_STANDARD_REQUIRED ON)
	find_package(Threads REQUIRED)
        if(${NGT_QBG_DISABLED})
            message(STATUS "QBG is disabled.")
        else()
            find_package(BLAS REQUIRED)
            find_package(LAPACK REQUIRED)
        endif()
    endif()

    if(${NGT_BFLOAT_DISABLED})
        message(STATUS "bfloat is disabled.")
    endif()

    add_subdirectory("${PROJECT_SOURCE_DIR}/lib")
    add_subdirectory("${PROJECT_SOURCE_DIR}/bin")
    add_subdirectory("${PROJECT_SOURCE_DIR}/samples")
endif(${UNIX})

# --- Windows build support (MinGW-w64 / MSYS2 UCRT64) ---
if(WIN32)
    set(CMAKE_BUILD_WITH_INSTALL_RPATH TRUE)
    set(NGT_FOREST OFF)
    set(CMAKE_CXX_STANDARD 17)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)

    if (CMAKE_BUILD_TYPE_LOWER STREQUAL "release")
        set(CMAKE_CXX_FLAGS_RELEASE "")
        if(${NGT_MARCH_NATIVE_DISABLED})
            message(STATUS "Compile option -march=native is disabled.")
            add_compile_options(-O2 -DNDEBUG)
        else()
            add_compile_options(-O3 -ffast-math -march=native -DNDEBUG)
        endif()
    endif()
    add_compile_options(-Wall -Wno-overloaded-virtual)

    if(${NGT_OPENMP_DISABLED})
        message(STATUS "OpenMP is disabled.")
    else()
        find_package(OpenMP REQUIRED)
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${OpenMP_CXX_FLAGS}")
    endif()

    find_package(Threads REQUIRED)

    if(${NGT_BFLOAT_DISABLED})
        message(STATUS "bfloat is disabled.")
    endif()

    add_subdirectory("${PROJECT_SOURCE_DIR}/lib")
    add_subdirectory("${PROJECT_SOURCE_DIR}/bin")
endif()
