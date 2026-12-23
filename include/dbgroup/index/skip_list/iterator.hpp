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

#ifndef SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_ITERATOR_HPP_
#define SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_ITERATOR_HPP_

// C++ standard libraries
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>
#include <utility>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/thread/epoch_guard.hpp>

// local sources
#include "dbgroup/index/skip_list/component/common.hpp"
#include "dbgroup/index/skip_list/component/node.hpp"
#include "dbgroup/index/skip_list/component/record.hpp"
#include "dbgroup/index/skip_list/utility.hpp"

namespace dbgroup::index::skip_list
{
/**
 * @brief A class for iterating through scan results of skip lists.
 *
 * This class follows the links at the bottom level and reads each record
 * atomically when it reaches the record. If the current node has been deleted,
 * this class searches the next node from the head to read the latest records.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 * @note Use `SkipList::Scan` to create this class instead of calling its
 * constructors directly.
 * @note The APIs of this class are not thread-safe.
 */
template <class Key, class Payload, class Comp>
class Iterator
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using EpochGuard = ::dbgroup::thread::EpochGuard;
  using Node = component::Node<Key, Comp>;
  using Record = component::Record<Payload>;
  using KeyBuf =
      std::conditional_t<IsVarLenData<Key>(), std::array<std::byte, kMaxVarKeySize>, Key>;

 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct an empty iterator.
   *
   */
  constexpr Iterator() = default;

  /**
   * @brief Construct a new iterator object.
   *
   * @param begin_key A tuple of a begin key, its length, and its openness
   * (true=closed).
   * @param end_key A tuple of an end key, its length, and its openness
   * (true=closed).
   * @param head The head node of a skip list.
   * @param guard A guard for protecting nodes and payloads from GC.
   */
  Iterator(  //
      const ScanKey<Key>& begin_key,
      const ScanKey<Key>& end_key,
      const Node* const head,
      EpochGuard&& guard)
      : guard_{std::move(guard)}
      , head_{head}
  {
    if (end_key) {
      const auto& [key, key_len, closed] = *end_key;
      if constexpr (IsVarLenData<Key>()) {
        std::memcpy(end_key_.data(), key, key_len);
      } else {
        end_key_ = key;
      }
      has_end_key_ = true;
      end_is_closed_ = closed;
    }
    if (!begin_key) {
      MoveToLiveRecord(head_->GetNext(0));
    } else {
      const auto& [key, key_len, closed] = *begin_key;
      MoveToLiveRecord(closed ? head_->template Search<kClosed>(key)
                              : head_->template Search<kOpen>(key));
    }
  }

  Iterator(  //
      Iterator&& obj) noexcept
      : guard_{std::move(obj.guard_)}
      , head_{obj.head_}
      , node_{std::exchange(obj.node_, nullptr)}
      , record_{obj.record_}
      , end_key_{obj.end_key_}
      , has_end_key_{obj.has_end_key_}
      , end_is_closed_{obj.end_is_closed_}
  {
  }

  auto
  operator=(                    //
      Iterator&& rhs) noexcept  //
      -> Iterator&
  {
    if (this == &rhs) return *this;

    guard_ = std::move(rhs.guard_);
    head_ = rhs.head_;
    node_ = std::exchange(rhs.node_, nullptr);
    record_ = rhs.record_;
    end_key_ = rhs.end_key_;
    has_end_key_ = rhs.has_end_key_;
    end_is_closed_ = rhs.end_is_closed_;
    return *this;
  }

  // forbid copying
  Iterator(const Iterator&) = delete;
  auto operator=(const Iterator&) -> Iterator& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~Iterator() = default;

  /*##########################################################################*
   * Public operators for iterators
   *##########################################################################*/

  /**
   * @retval true if this iterator indicates a live record.
   * @retval false otherwise.
   */
  [[nodiscard]]
  constexpr explicit
  operator bool() const noexcept
  {
    return node_;
  }

  /**
   * @retval 1st: A key indicated by the iterator.
   * @retval 2nd: A payload indicated by the iterator.
   */
  [[nodiscard]]
  auto
  operator*() const noexcept  //
      -> std::pair<ReadOnly<Key>, ReadOnly<Payload>>
  {
    return {GetKey(), GetPayload()};
  }

  /**
   * @brief Forward the iterator to the next live record.
   *
   */
  void
  operator++()
  {
    MoveToLiveRecord(GetNextNode(node_));
  }

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return A key indicated by the iterator.
   * @note For variable-length keys, this function returns the pointer to the
   * key in a node, which is invalidated by destructing this iterator.
   */
  [[nodiscard]]
  constexpr auto
  GetKey() const noexcept  //
      -> ReadOnly<Key>
  {
    return node_->GetKey();
  }

  /**
   * @return A payload indicated by the iterator.
   * @note For variable-length payloads, this function returns the pointer to
   * a stored payload, which is invalidated by destructing this iterator.
   */
  [[nodiscard]]
  auto
  GetPayload() const noexcept  //
      -> ReadOnly<Payload>
  {
    return Record::Get(record_);
  }

  /**
   * @return The length of a key indicated by the iterator.
   */
  [[nodiscard]]
  constexpr auto
  GetKeyLength() const noexcept  //
      -> size_t
  {
    return node_->GetKeyLength();
  }

  /**
   * @return The length of a payload indicated by the iterator.
   */
  [[nodiscard]]
  constexpr auto
  GetPayloadLength() const noexcept  //
      -> size_t
  {
    return Record::GetLength(record_);
  }

 private:
  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param node A current node.
   * @return The next node at the bottom level.
   */
  [[nodiscard]]
  auto
  GetNextNode(                       //
      const Node* const node) const  //
      -> const Node*
  {
    const auto link = node->LoadLink(0);
    if (!Node::IsDeleted(link)) return Node::ToNode(link);

    // the link may be old, so search the next node again
    return head_->template Search<kOpen>(node->GetKey());
  }

  /**
   * @return The end key of a scan range.
   * @note For variable-length keys, this function returns the pointer to an
   * internal buffer.
   */
  [[nodiscard]]
  auto
  GetEndKey() const noexcept  //
      -> Key
  {
    if constexpr (IsVarLenData<Key>()) {
      return reinterpret_cast<Key>(const_cast<std::byte*>(end_key_.data()));
    } else {
      return end_key_;
    }
  }

  /**
   * @param node A target node.
   * @retval true if the node is in the scan range.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  IsInRange(                         //
      const Node* const node) const  //
      -> bool
  {
    if (!has_end_key_) return true;
    return end_is_closed_ ? !node->GT(GetEndKey()) : node->LT(GetEndKey());
  }

  /**
   * @brief Move to the first live record from a given node.
   *
   * @param node A node to start with.
   */
  void
  MoveToLiveRecord(  //
      const Node* node)
  {
    for (; node && IsInRange(node); node = GetNextNode(node)) {
      const auto record = node->LoadRecord();
      if ((record & component::kDelBit) == 0) {
        node_ = node;
        record_ = record;
        return;
      }
    }
    node_ = nullptr;
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief A guard for protecting nodes and payloads from GC.
  EpochGuard guard_{};

  /// @brief The head node of a skip list.
  const Node* head_{};

  /// @brief The current node (nullptr if this iterator reaches the end).
  const Node* node_{};

  /// @brief The current record.
  uint64_t record_{};

  /// @brief The end key of a scan range (if it exists).
  /// @note Variable-length keys are copied so that callers can release them.
  alignas(kWordSize) alignas(KeyBuf) KeyBuf end_key_{};

  /// @brief A flag for indicating that a scan range has an end key.
  bool has_end_key_{};

  /// @brief A flag for indicating that a scan range includes the end key.
  bool end_is_closed_{};
};

}  // namespace dbgroup::index::skip_list

#endif  // SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_ITERATOR_HPP_
