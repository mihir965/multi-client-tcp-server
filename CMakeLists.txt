cmake_minimum_required(VERSION 3.15)

project(server C)
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

# Nice to have for tools like clangd
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

add_executable(server server.c)
add_executable(epoll server_epoll.c)

# --- Warnings (applied to all build types) ---
include(CheckCCompilerFlag)

function(add_c_flag_if_supported FLAG)
  string(REPLACE "-" "_" FLAG_VAR ${FLAG})
  string(REPLACE "=" "_" FLAG_VAR ${FLAG_VAR})
  check_c_compiler_flag(${FLAG} HAVE_${FLAG_VAR})
  if(HAVE_${FLAG_VAR})
    target_compile_options(server PRIVATE ${FLAG})
  endif()
endfunction()

# Core warnings
add_c_flag_if_supported(-Wall)
add_c_flag_if_supported(-Wextra)
add_c_flag_if_supported(-Wpedantic)
add_c_flag_if_supported(-Wconversion)
add_c_flag_if_supported(-Wshadow)
add_c_flag_if_supported(-Wdouble-promotion) # if supported by your AppleClang

# Optional: uncomment once clean
# add_c_flag_if_supported(-Werror)

# --- Build-type specific options ---
# If the user did not specify, default to Debug for development
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()

message(STATUS "Build type: ${CMAKE_BUILD_TYPE}")

if(CMAKE_BUILD_TYPE STREQUAL "Debug")
  add_c_flag_if_supported(-O0)
  add_c_flag_if_supported(-g)
  add_c_flag_if_supported(-fno-omit-frame-pointer)

  # Sanitizers (compile + link)
  check_c_compiler_flag(-fsanitize=address HAVE_ASAN)
  if(HAVE_ASAN)
    target_compile_options(server PRIVATE -fsanitize=address -fsanitize=undefined)
    target_link_options(server PRIVATE   -fsanitize=address -fsanitize=undefined)
  endif()
elseif(CMAKE_BUILD_TYPE STREQUAL "Release")
  add_c_flag_if_supported(-O2)
  # Keep frame pointer in Release too for better profiling (optional)
  add_c_flag_if_supported(-fno-omit-frame-pointer)
endif()
