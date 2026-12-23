# Skip Lists

[![Ubuntu 26.04](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/ubuntu_26.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/ubuntu_26.yaml) [![Ubuntu 24.04](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/ubuntu_24.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/ubuntu_24.yaml) [![Ubuntu 22.04](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/ubuntu_22.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/ubuntu_22.yaml) [![macOS](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/mac.yaml/badge.svg?branch=main)](https://github.com/dbgroup-nagoya-u/skip-list/actions/workflows/mac.yaml)

This repository contains an open source implementation of a lock-free skip list for research use.

- [Build](#build)
    - [Prerequisites](#prerequisites)
    - [Build Options](#build-options)
    - [Build and Run Unit Tests](#build-and-run-unit-tests)
- [Usage](#usage)
    - [Linking by CMake](#linking-by-cmake)
    - [Construction](#construction)
    - [Read/Write APIs](#readwrite-apis)
    - [Inlining Payloads](#inlining-payloads)
- [Acknowledgments](#acknowledgments)

## Build

### Prerequisites

```bash
sudo apt update && sudo apt install -y \
  build-essential \
  cmake
```

### Build Options

#### Tuning Parameters

- `SKIP_LIST_MAX_VARLEN_KEY_SIZE`: The expected maximum size of a variable-length key (default `256`).
- `SKIP_LIST_MAX_VARLEN_PAYLOAD_SIZE`: The expected maximum size of a variable-length payload (default `256`).

#### Build Options for Unit Testing

Please refer to [index-fixtures](https://github.com/dbgroup-nagoya-u/index-fixtures?tab=readme-ov-file#build-options) for more build options.

- `SKIP_LIST_BUILD_TESTS`: Build unit tests for this library if `ON` (default `OFF`).

### Build and Run Unit Tests

```bash
cmake -S . -B build/release \
  -DCMAKE_BUILD_TYPE=Release \
  -DSKIP_LIST_BUILD_TESTS=ON
cmake --build build/release --parallel
ctest --test-dir build/release
```

Note that GoogleTest reports many tests as skipped because this library does not support backward scans. Most of them skip only the verification of backward scans performed at the end of each test, and the tests dedicated to backward scans (i.e., `ScanBackwardWith...`) are skipped entirely.

## Usage

### Linking by CMake

Add this library to your build in `CMakeLists.txt`.

```cmake
FetchContent_Declare(
    skip-list
    GIT_REPOSITORY "https://github.com/dbgroup-nagoya-u/skip-list.git"
    GIT_TAG "<commit_tag_you_want_to_use>"
)
FetchContent_MakeAvailable(skip-list)

add_executable(
    <target_bin_name>
    [<source> ...]
)
target_link_libraries(
    <target_bin_name> PRIVATE
    dbgroup::skip_list
)
```

### Construction

Use `SkipList::Builder` to construct a skip list with non-default parameters. Parameters that are not set use their default values.

```cpp
using SkipList_t = ::dbgroup::index::skip_list::SkipList<uint64_t, uint64_t>;

auto list = SkipList_t::Builder{}
                .SetMaxLevel(20)
                .SetProbability(0.5)
                .SetGCInterval(10)
                .SetGCThreadNum(1)
                .Build();  // std::unique_ptr<SkipList_t>
```

`SkipListFixLen::Builder` provides the same setters, and its `Build` returns `std::unique_ptr<SkipListFixLen>`.

- `SetMaxLevel`: The maximum height of nodes (default: `20`). This must be in [1, 64].
- `SetProbability`: The probability to determine node heights (default: `1/e`). This must be in (0, 1).
- `SetGCInterval`: The interval of garbage collection in milliseconds (default: `100`).
- `SetGCThreadNum`: The number of worker threads for garbage collection (default: `1`).
- `SetGC`: A garbage collector shared with other indexes. If it is set, the skip list shares it, and so the parameters of garbage collection are ignored.

If any parameter is invalid, `Build` throws `std::invalid_argument`.

### Read/Write APIs

We provide the same read/write APIs for the implemented indexes. See [here](https://github.com/dbgroup-nagoya-u/index-benchmark/wiki/Common-APIs-for-Index-Implementations) for common APIs and usage examples.

This library does not provide `ScanBackward` because nodes in skip lists do not have links to their previous nodes.

### Inlining Payloads

By default, pointers and fixed-length payloads shorter than eight bytes are embedded into nodes, and the other payloads are allocated separately. Since the most significant bit of each word represents deleted records, specialize `::dbgroup::index::skip_list::IsInlinable` to embed other payloads (e.g., `uint64_t`) only if they never set the most significant bit.

```cpp
namespace dbgroup::index::skip_list
{
template <>
constexpr auto
IsInlinable<uint64_t>() noexcept  //
    -> bool
{
  return true;
}

}  // namespace dbgroup::index::skip_list
```

## Acknowledgments

We used Claude, a generative AI model developed by Anthropic, to assist with development tasks such as debugging.
