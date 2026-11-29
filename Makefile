CXX ?= clang++
CXXFLAGS := -std=c++20 -O2 -Wall -Wextra -Werror -pedantic -Iinclude
UBSAN_FLAGS := -std=c++20 -O1 -g -Wall -Wextra -Werror -pedantic -fsanitize=undefined -fno-omit-frame-pointer -Iinclude
ASAN_FLAGS := -std=c++20 -O1 -g -Wall -Wextra -Werror -pedantic -fsanitize=address,undefined -fno-omit-frame-pointer -Iinclude

CORE_SRCS := \
	src/state_machine.cpp \
	src/node.cpp \
	src/simulator.cpp \
	src/svg_trace.cpp

CORE_OBJS := $(patsubst src/%.cpp,build/%.o,$(CORE_SRCS))
UNAME_S := $(shell uname -s)

.PHONY: all test test-ubsan test-asan test-san bench cli clean

all: build/raft_sim build/raft_test build/raft_bench

build:
	mkdir -p build

build/%.o: src/%.cpp | build
	$(CXX) $(CXXFLAGS) -c $< -o $@

build/raft_sim: $(CORE_OBJS) src/main_sim.cpp | build
	$(CXX) $(CXXFLAGS) $(CORE_OBJS) src/main_sim.cpp -o $@

build/raft_test: $(CORE_OBJS) tests/test_raft.cpp | build
	$(CXX) $(CXXFLAGS) $(CORE_OBJS) tests/test_raft.cpp -o $@

build/raft_test_ubsan: $(CORE_SRCS) tests/test_raft.cpp | build
	$(CXX) $(UBSAN_FLAGS) $(CORE_SRCS) tests/test_raft.cpp -o $@

build/raft_test_asan: $(CORE_SRCS) tests/test_raft.cpp | build
	$(CXX) $(ASAN_FLAGS) $(CORE_SRCS) tests/test_raft.cpp -o $@

build/raft_bench: $(CORE_OBJS) bench/benchmark.cpp | build
	$(CXX) $(CXXFLAGS) $(CORE_OBJS) bench/benchmark.cpp -o $@

cli: build/raft_sim

test: build/raft_test
	./build/raft_test

test-ubsan: build/raft_test_ubsan
	./build/raft_test_ubsan

test-asan: build/raft_test_asan
	./build/raft_test_asan

test-san:
ifeq ($(UNAME_S),Darwin)
	$(MAKE) test-ubsan
else
	$(MAKE) test-asan
endif

bench: build/raft_bench
	./build/raft_bench

clean:
	rm -rf build

