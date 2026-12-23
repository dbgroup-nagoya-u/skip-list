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

#ifndef SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_UTILITY_HPP_
#define SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_UTILITY_HPP_

// C++ standard libraries
#include <cstddef>
#include <numbers>
#include <type_traits>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>

namespace dbgroup::index::skip_list
{
/*############################################################################*
 * Global constants
 *############################################################################*/

/// @brief The upper limit of the maximum height of nodes.
constexpr size_t kMaxHeightLimit = 64;

/// @brief The default maximum height of nodes in a skip list.
constexpr size_t kDefaultMaxHeight = 20;

/// @brief The default probability to determine node heights.
constexpr double kDefaultProb = 1.0 / std::numbers::e;

/// @brief The default time interval for garbage collection [ms].
constexpr size_t kDefaultGCTime = 100;

/// @brief The default number of worker threads for garbage collection.
constexpr size_t kDefaultGCThreadNum = 1;

/*############################################################################*
 * Tuning parameters for skip lists
 *############################################################################*/

/// @brief The maximum size of variable-length keys.
constexpr size_t kMaxVarKeySize = (SKIP_LIST_MAX_VARLEN_KEY_SIZE);

/// @brief The maximum size of variable-length payloads.
constexpr size_t kMaxVarPaySize = (SKIP_LIST_MAX_VARLEN_PAYLOAD_SIZE);

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief Check whether a given class can be inlined into a word.
 *
 * Skip lists use the MSB of a word to represent deleted records, so inlined
 * payloads must not use the MSB. By default, this function accepts pointers and
 * classes shorter than a word. To inline other classes (e.g., `uint64_t`),
 * specialize this function and ensure that no payload sets the MSB (i.e., the
 * most significant bit of the word loaded in little-endian).
 *
 * @tparam T A target class.
 * @retval true if a given class is inlinable into a word region.
 * @retval false otherwise.
 * @note Variable-length data are never inlined.
 */
template <class T>
constexpr auto
IsInlinable() noexcept  //
    -> bool
{
  return !IsVarLenData<T>()                                  //
         && (std::is_pointer_v<T> || sizeof(T) < kWordSize)  //
         && std::is_trivially_copyable_v<T>;
}

}  // namespace dbgroup::index::skip_list

#endif  // SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_UTILITY_HPP_
