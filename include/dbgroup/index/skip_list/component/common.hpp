/*
 * Copyright 2023 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_COMMON_HPP_
#define SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_COMMON_HPP_

// C++ standard libraries
#include <cstddef>
#include <cstdint>

namespace dbgroup::index::skip_list::component
{
/*############################################################################*
 * Internal constants
 *############################################################################*/

/// @brief The most significant bit for representing deleted records and links.
constexpr uint64_t kDelBit = uint64_t{1} << 63U;

/*############################################################################*
 * Types for GC
 *############################################################################*/

/**
 * @brief A dummy class for releasing nodes.
 *
 * The sizes of nodes depend on their heights (and keys), so nodes are released
 * without reuse. This class only conveys the alignment of nodes to release them
 * correctly, and so skip lists with different keys can share this target.
 *
 * @tparam kAlign The alignment of nodes.
 */
template <size_t kAlign>
struct alignas(kAlign) NodePage {
  /// @brief Use the void type to avoid calling a destructor.
  using T = void;

  /// @brief Do not reuse nodes after GC (release immediately).
  static constexpr bool kReusePages = false;

  /// @brief The size of reused pages to be filled with zeros (zero for no
  /// filling).
  static constexpr size_t kZeroFillSize = 0;
};

/**
 * @brief A dummy class for maintaining a fixed-length payload space.
 *
 * Variable-length payloads are released without reuse (i.e., they are passed
 * to `::dbgroup::memory::DefaultTarget`), and only fixed-length payloads that
 * cannot be inlined are reused via this class.
 *
 * @tparam Payload A target payload class.
 */
template <class Payload>
struct alignas(alignof(Payload)) Block {
  /// @brief Use the void type to avoid calling a destructor.
  using T = void;

  /// @brief Reuse blocks after GC.
  static constexpr bool kReusePages = true;

  /// @brief The size of reused pages to be filled with zeros (zero for no
  /// filling).
  static constexpr size_t kZeroFillSize = 0;

  /// @brief A dummy data buffer.
  std::byte buffer[sizeof(Payload)];
};

}  // namespace dbgroup::index::skip_list::component

#endif  // SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_COMMON_HPP_
