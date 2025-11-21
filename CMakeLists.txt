cmake_minimum_required(VERSION 4.0)
project(prac12 C)

set(CMAKE_C_STANDARD 11)

add_executable(prac12
        task_proc.c
        thread_pool_server.c)
