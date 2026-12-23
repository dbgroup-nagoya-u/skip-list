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

#ifndef SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_NODE_HPP_
#define SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_NODE_HPP_

// C++ standard libraries
#include <atomic>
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

namespace dbgroup::index::skip_list::component
{
/**
 * @brief A class for representing nodes in skip lists.
 *
 * Each node is followed by its links (i.e., the pointers to the next nodes at
 * each level) and its key if the key has variable-length data.
 *
 * A node is deleted in the following steps.
 *
 * 1. Set the delete bit of its record (i.e., the linearization point).
 * 2. Set the delete bits of its links from the top level to the bottom one. The
 *    links are never modified after that.
 * 3. Unlink the node from every level.
 *
 * @tparam Key A class of stored keys.
 * @tparam Comp A class for ordering keys.
 */
template <class Key, class Comp>
class Node
{
 public:
  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  Node(const Node&) = delete;
  Node(Node&&) = delete;

  auto operator=(const Node&) -> Node& = delete;
  auto operator=(Node&&) -> Node& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  ~Node() = default;

  /*##########################################################################*
   * Public APIs for memory management
   *##########################################################################*/

  /**
   * @brief Create a dummy head node.
   *
   * @param level The number of levels.
   * @return A head node without next nodes.
   */
  [[nodiscard]]
  static auto
  CreateHead(              //
      const size_t level)  //
      -> Node*
  {
    return new (Allocate(level, 0)) Node{level};
  }

  /**
   * @brief Create a node that has neither a record nor next nodes.
   *
   * @param level The number of levels.
   * @param key A target key.
   * @param key_len The length of the key.
   * @return A created node.
   */
  [[nodiscard]]
  static auto
  Create(  //
      const size_t level,
      const Key& key,
      const size_t key_len)  //
      -> Node*
  {
    auto* const node = new (Allocate(level, key_len)) Node{level};
    node->key_len_ = static_cast<uint32_t>(key_len);
    if constexpr (IsVarLenData<Key>()) {
      auto* const addr = reinterpret_cast<std::byte*>(&(node->next_[level]));
      std::memcpy(addr, key, key_len);
      node->key_ = reinterpret_cast<Key>(addr);
    } else {
      node->key_ = key;
    }
    return node;
  }

  /**
   * @brief Release a given node immediately.
   *
   * @param node A target node.
   * @note This function does not release the block of a payload.
   */
  static void
  Release(  //
      const Node* const node) noexcept
  {
    ::dbgroup::memory::Release<NodePage<alignof(Node)>>(node);
  }

  /*##########################################################################*
   * Public getters
   *##########################################################################*/

  /**
   * @return The number of levels.
   */
  [[nodiscard]]
  constexpr auto
  GetLevel() const noexcept  //
      -> size_t
  {
    return level_;
  }

  /**
   * @return The key of this node.
   */
  [[nodiscard]]
  constexpr auto
  GetKey() const noexcept  //
      -> const Key&
  {
    return key_;
  }

  /**
   * @return The length of the key.
   */
  [[nodiscard]]
  constexpr auto
  GetKeyLength() const noexcept  //
      -> size_t
  {
    return key_len_;
  }

  /**
   * @return The size of this node except for its links.
   */
  [[nodiscard]]
  constexpr auto
  GetSizeWithoutLinks() const noexcept  //
      -> size_t
  {
    return sizeof(Node) + (IsVarLenData<Key>() ? key_len_ : 0);
  }

  /**
   * @param key A target key.
   * @retval true if the key of this node is less than the given key.
   * @retval false otherwise.
   */
  [[nodiscard]]
  constexpr auto
  LT(                        //
      const Key& key) const  //
      -> bool
  {
    return Comp{}(key_, key);
  }

  /**
   * @param key A target key.
   * @retval true if the key of this node is greater than the given key.
   * @retval false otherwise.
   */
  [[nodiscard]]
  constexpr auto
  GT(                        //
      const Key& key) const  //
      -> bool
  {
    return Comp{}(key, key_);
  }

  /*##########################################################################*
   * Public APIs for records
   *##########################################################################*/

  /**
   * @return The word of a record (its delete bit is set if deleted).
   */
  [[nodiscard]]
  auto
  LoadRecord() const noexcept  //
      -> uint64_t
  {
    return record_.load(kAcquire);
  }

  /**
   * @brief Set a record in this node before it is linked.
   *
   * @param word The word of a record.
   */
  void
  StoreRecord(  //
      const uint64_t word) noexcept
  {
    record_.store(word, kRelaxed);
  }

  /**
   * @brief Replace a record.
   *
   * @param[in,out] expected An expected word, which is updated on failure.
   * @param[in] desired A desired word.
   * @retval true if the record is replaced.
   * @retval false otherwise.
   */
  auto
  CASRecord(  //
      uint64_t& expected,
      const uint64_t desired) noexcept  //
      -> bool
  {
    return record_.compare_exchange_strong(expected, desired, std::memory_order_acq_rel, kAcquire);
  }

  /*##########################################################################*
   * Public APIs for links
   *##########################################################################*/

  /**
   * @param link The word of a link.
   * @retval true if the owner of the link is deleted.
   * @retval false otherwise.
   */
  [[nodiscard]]
  static constexpr auto
  IsDeleted(                         //
      const uint64_t link) noexcept  //
      -> bool
  {
    return (link & kDelBit) != 0;
  }

  /**
   * @param link The word of a link (its delete bit is ignored).
   * @return The node indicated by the link.
   */
  [[nodiscard]]
  static auto
  ToNode(                            //
      const uint64_t link) noexcept  //
      -> Node*
  {
    return reinterpret_cast<Node*>(link & ~kDelBit);
  }

  /**
   * @param pos A target level.
   * @return The word of the link at the level.
   */
  [[nodiscard]]
  auto
  LoadLink(                             //
      const size_t pos) const noexcept  //
      -> uint64_t
  {
    return next_[pos].load(kAcquire);
  }

  /**
   * @param pos A target level.
   * @return The next node at the level even if this node is deleted.
   */
  [[nodiscard]]
  auto
  GetNext(                              //
      const size_t pos) const noexcept  //
      -> Node*
  {
    return ToNode(LoadLink(pos));
  }

  /**
   * @brief Set a next node without considering concurrent modifications.
   *
   * @param pos A target level.
   * @param next A next node.
   */
  void
  StoreNext(  //
      const size_t pos,
      const Node* const next) noexcept
  {
    next_[pos].store(reinterpret_cast<uint64_t>(next), kRelease);
  }

  /**
   * @brief Replace a next node if this node is not deleted.
   *
   * @param pos A target level.
   * @param expected An expected next node.
   * @param desired A desired next node.
   * @retval true if the next node is replaced.
   * @retval false otherwise.
   */
  auto
  CASNext(  //
      const size_t pos,
      const Node* const expected,
      const Node* const desired) noexcept  //
      -> bool
  {
    auto link = reinterpret_cast<uint64_t>(expected);
    return next_[pos].compare_exchange_strong(link, reinterpret_cast<uint64_t>(desired),  //
                                              kRelease, kRelaxed);
  }

  /**
   * @brief Set the delete bits of all the links.
   *
   * @note Searches assume that if the link at a certain level is not deleted,
   * neither are those at the lower levels. Thus, this function sets the delete
   * bits from the top level to the bottom one.
   */
  void
  DeleteLinks() noexcept
  {
    for (auto pos = GetLevel(); pos-- > 0;) {
      next_[pos].fetch_or(kDelBit, std::memory_order_acq_rel);
    }
  }

  /*##########################################################################*
   * Public APIs for ownership
   *##########################################################################*/

  /**
   * @brief Add an owner for linking this node at the upper levels.
   *
   * @note This function must be called only once before this node is linked.
   */
  void
  AddOwner() noexcept
  {
    owner_num_.store(2, kRelaxed);
  }

  /**
   * @brief Remove an owner.
   *
   * A node has an owner that deletes it, and it also has another one while a
   * thread is linking it at the upper levels. The last owner must unlink and
   * retire the node because the node is never linked again after that.
   *
   * @retval true if the caller was the last owner.
   * @retval false otherwise.
   */
  [[nodiscard]]
  auto
  RemoveOwner() noexcept  //
      -> bool
  {
    // owners never increase after linking, so the sole owner is the last one
    return owner_num_.load(kAcquire) == 1
           || owner_num_.fetch_sub(1, std::memory_order_acq_rel) == 1;
  }

  /*##########################################################################*
   * Public APIs for searching
   *##########################################################################*/

  /**
   * @brief Search the first node in a given range from this head node.
   *
   * @tparam kIsClosed A flag for including the given key in the range.
   * @param key A search key.
   * @return The first node whose key is greater than (or equal to if closed)
   * the search key if it exists, or nullptr otherwise.
   * @note This function does not modify nodes. The record of a returned node
   * may have been deleted, and then the key was absent at a certain time during
   * this search if the node has the search key.
   */
  template <bool kIsClosed>
  [[nodiscard]]
  auto
  Search(                    //
      const Key& key) const  //
      -> Node*
  {
    const Node* pred = this;
    Node* cur{};
    for (auto pos = GetLevel(); pos-- > 0;) {
      cur = pred->GetNext(pos);
      while (cur) {
        const auto link = cur->LoadLink(pos);
        // deleted nodes cannot be predecessors since their links may be old
        if (!IsDeleted(link)) {
          const auto in_range = kIsClosed ? !cur->LT(key) : cur->GT(key);
          if (in_range) break;
          pred = cur;
        }
        cur = ToNode(link);
      }
    }
    return cur;
  }

 private:
  /*##########################################################################*
   * Internal constructors
   *##########################################################################*/

  /**
   * @param level The number of levels.
   */
  explicit Node(  //
      const size_t level) noexcept
      : level_{static_cast<uint16_t>(level)}
  {
    for (size_t i = 0; i < level; ++i) {
      new (&(next_[i])) std::atomic_uint64_t{};
    }
  }

  /*##########################################################################*
   * Internal utilities
   *##########################################################################*/

  /**
   * @param level The number of levels.
   * @param key_len The length of a key.
   * @return A memory region for a node.
   */
  [[nodiscard]]
  static auto
  Allocate(  //
      const size_t level,
      [[maybe_unused]] const size_t key_len)  //
      -> void*
  {
    const auto size = sizeof(Node) + (level * kWordSize) + (IsVarLenData<Key>() ? key_len : 0);
    return ::dbgroup::memory::Allocate<NodePage<alignof(Node)>>(size);
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      !IsVarLenData<Key>() || alignof(WOPtr<Key>) <= kWordSize,
      "Variable-length keys must not be over-aligned.");

  static_assert(sizeof(std::atomic_uint64_t) == kWordSize);

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The length of a key.
  uint32_t key_len_{};

  /// @brief The number of levels.
  uint16_t level_{};

  /// @brief The number of owners (see `RemoveOwner`).
  std::atomic_uint16_t owner_num_{1};

  /// @brief A record (i.e., an inlined payload or the address of a block).
  std::atomic_uint64_t record_{};

  /// @brief A key (or the address of a variable-length key in this node).
  Key key_{};

  /// @brief The links to the next nodes at each level.
  alignas(kWordSize) std::atomic_uint64_t next_[0];
};

}  // namespace dbgroup::index::skip_list::component

#endif  // SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_COMPONENT_NODE_HPP_
