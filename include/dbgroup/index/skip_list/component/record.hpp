/*
 * Copyright 2026 Database Group, Nagoya University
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

#ifndef SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_RECORD_HPP_
#define SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_RECORD_HPP_

// C++ standard libraries
#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/memory/utility.hpp>

// local sources
#include "dbgroup/index/skip_list/component/common.hpp"
#include "dbgroup/index/skip_list/utility.hpp"

namespace dbgroup::index::skip_list::component
{
/**
 * @brief A class for accessing payloads via words in nodes.
 *
 * A word has an inlined payload or the address of a separately allocated block.
 * Blocks are never modified after they are published, so threads can read them
 * without locks while they are protected from GC. Note that the blocks of
 * variable-length payloads have the lengths of payloads in their headers.
 *
 * @tparam Payload A class of stored payloads.
 */
template <class Payload>
class Record
{
 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief A flag for indicating variable-length payloads.
  static constexpr bool kIsVarLen = IsVarLenData<Payload>();

  /// @brief A flag for indicating payloads embedded in words.
  static constexpr bool kIsInlined = IsInlinable<Payload>();

  /// @brief A flag for indicating blocks to be reused.
  static constexpr bool kReuseBlock = !kIsVarLen && !kIsInlined;

  /*##########################################################################*
   * Public APIs
   *##########################################################################*/

  /**
   * @brief Create a word for a given payload.
   *
   * @param src The address of a source payload.
   * @param len The length of the payload.
   * @param page A page to be reused as a block if it is not nullptr (only for
   * fixed-length payloads).
   * @return A word with an inlined payload or the address of a block.
   */
  [[nodiscard]]
  static auto
  Create(  //
      const void* const src,
      [[maybe_unused]] const size_t len,
      [[maybe_unused]] void* page = nullptr)  //
      -> uint64_t
  {
    if constexpr (kIsInlined) {
      uint64_t word{};
      std::memcpy(&word, src, sizeof(Payload));
      assert((word & kDelBit) == 0);
      return word;
    } else if constexpr (kIsVarLen) {
      auto* const block = ::dbgroup::memory::Allocate<std::byte>(kHeaderSize + len);
      const uint64_t header = len;
      std::memcpy(block, &header, sizeof(uint64_t));
      if (len > 0) {  // an empty payload may be null
        std::memcpy(block + kHeaderSize, src, len);
      }
      return reinterpret_cast<uint64_t>(block);
    } else {
      if (!page) {
        page = ::dbgroup::memory::Allocate<Block<Payload>>();
      }
      std::memcpy(page, src, sizeof(Payload));
      return reinterpret_cast<uint64_t>(page);
    }
  }

  /**
   * @brief Release the block of a given word immediately.
   *
   * @param word A word (its delete bit is ignored).
   * @note Use this function only for words that other threads cannot access.
   */
  static void
  Release(  //
      [[maybe_unused]] const uint64_t word) noexcept
  {
    if constexpr (kIsVarLen) {
      ::dbgroup::memory::Release<std::byte>(GetBlock(word));
    } else if constexpr (!kIsInlined) {
      ::dbgroup::memory::Release<Block<Payload>>(GetBlock(word));
    }
  }

  /**
   * @param word A word (its delete bit is ignored).
   * @return The address of a separately allocated block.
   */
  [[nodiscard]]
  static auto
  GetBlock(                          //
      const uint64_t word) noexcept  //
      -> const std::byte*
  {
    static_assert(!kIsInlined, "Inlined payloads do not have blocks.");
    return reinterpret_cast<const std::byte*>(word & ~kDelBit);
  }

  /**
   * @param word A word (its delete bit is ignored).
   * @return The payload of a given word.
   * @note For variable-length payloads, this function returns the pointer to
   * the payload in a block.
   */
  [[nodiscard]]
  static auto
  Get(                               //
      const uint64_t word) noexcept  //
      -> ReadOnly<Payload>
  {
    if constexpr (kIsInlined) {
      Payload payload{};
      const auto raw = word & ~kDelBit;
      std::memcpy(&payload, &raw, sizeof(Payload));
      return payload;
    } else if constexpr (kIsVarLen) {
      return reinterpret_cast<ReadOnly<Payload>>(GetBlock(word) + kHeaderSize);
    } else {
      return *reinterpret_cast<const Payload*>(GetBlock(word));
    }
  }

  /**
   * @param word A word (its delete bit is ignored).
   * @return The length of the payload.
   */
  [[nodiscard]]
  static constexpr auto
  GetLength(                                          //
      [[maybe_unused]] const uint64_t word) noexcept  //
      -> size_t
  {
    if constexpr (kIsVarLen) {
      uint64_t len{};
      std::memcpy(&len, GetBlock(word), sizeof(uint64_t));
      return len;
    } else {
      return sizeof(Payload);
    }
  }

  /**
   * @param word A word (its delete bit is ignored).
   * @return The size of a separately allocated block (zero if inlined).
   */
  [[nodiscard]]
  static constexpr auto
  GetBlockSize(                                       //
      [[maybe_unused]] const uint64_t word) noexcept  //
      -> size_t
  {
    if constexpr (kIsInlined) {
      return 0;
    } else if constexpr (kIsVarLen) {
      return kHeaderSize + GetLength(word);
    } else {
      return sizeof(Block<Payload>);
    }
  }

  /**
   * @brief Copy a payload to a given buffer.
   *
   * @tparam Buf A class of payload buffers.
   * @param[in] word A word (its delete bit is ignored).
   * @param[out] out A buffer for storing a payload (ignored if nullptr).
   */
  template <class Buf>
  static void
  CopyTo(  //
      const uint64_t word,
      Buf* const out) noexcept
  {
    if (!out) return;

    const auto len = GetLength(word);
    if constexpr (kIsInlined) {
      const auto raw = word & ~kDelBit;
      std::memcpy(&(out->data[0]), &raw, sizeof(Payload));
    } else if constexpr (kIsVarLen) {
      std::memcpy(&(out->data[0]), Get(word), len);
    } else {
      std::memcpy(&(out->data[0]), GetBlock(word), sizeof(Payload));
    }
    out->len = static_cast<uint32_t>(len);
  }

 private:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The size of headers in the blocks of variable-length payloads.
  static constexpr size_t kHeaderSize = std::max(kWordSize, alignof(WOPtr<Payload>));

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      !kIsInlined || sizeof(Payload) <= kWordSize,
      "Inlined payloads must fit into a word.");

  static_assert(  //
      !kIsVarLen || alignof(WOPtr<Payload>) <= ::dbgroup::memory::kDefaultAlignment,
      "Variable-length payloads must not be over-aligned.");
};

}  // namespace dbgroup::index::skip_list::component

#endif  // SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_RECORD_HPP_
