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

#ifndef SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_SKIP_LIST_HPP_
#define SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_SKIP_LIST_HPP_

// C++ standard libraries
#include <array>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/bulkload.hpp>
#include <dbgroup/index/fix_len_wrapper.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/memory/epoch_based_gc.hpp>
#include <dbgroup/random/splitmix64.hpp>

// local sources
#include "dbgroup/index/skip_list/component/common.hpp"
#include "dbgroup/index/skip_list/component/node.hpp"
#include "dbgroup/index/skip_list/component/record.hpp"
#include "dbgroup/index/skip_list/iterator.hpp"
#include "dbgroup/index/skip_list/utility.hpp"

namespace dbgroup::index::skip_list
{
/*############################################################################*
 * Type aliases for garbage collectors
 *############################################################################*/

/**
 * @brief The default class of garbage collectors for skip lists.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 */
template <class Key, class Payload, class Comp>
using DefaultGC_t = std::conditional_t<
    component::Record<Payload>::kReuseBlock,
    ::dbgroup::memory::EpochBasedGC<component::NodePage<alignof(component::Node<Key, Comp>)>,
                                    component::Block<Payload>>,
    ::dbgroup::memory::EpochBasedGC<component::NodePage<alignof(component::Node<Key, Comp>)>>>;

/*############################################################################*
 * Skip lists
 *############################################################################*/

/**
 * @brief A class for representing skip lists.
 *
 * This class provides the standard APIs, which output payloads via
 * `PayloadBuf`. See `SkipListFixLen` for APIs returning `std::optional`.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 * @tparam GC A garbage collector for releasing nodes and payloads (see
 * `DefaultGC_t`).
 * @tparam Delta A class for representing delta updates.
 * @note By default, only `std::byte *` keys and payloads are treated as
 * variable-length data (specialize `::dbgroup::index::IsVarLenData` for other
 * types). Payloads accepted by `IsInlinable` (by default, pointers and
 * fixed-length payloads shorter than eight bytes) are embedded into nodes, and
 * the other payloads are allocated separately.
 * @note All the APIs except bulkload are thread-safe and lock-free (except for
 * memory allocation). Scans read each record atomically, but modifications
 * during a scan may not be returned. Bulkload must not be called concurrently
 * with other APIs.
 * @note Backward scans are not supported because nodes do not have links to
 * their previous nodes.
 */
template <class Key,
          class Payload,
          class Comp = ::std::less<Key>,
          class GC = DefaultGC_t<Key, Payload, Comp>,
          class Delta = Payload>
class SkipList
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Node = component::Node<Key, Comp>;
  using Record = component::Record<Payload>;
  using NodePage = component::NodePage<alignof(Node)>;
  using BlockPage = component::Block<Payload>;

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /// @brief A class of keys.
  using KeyType = Key;

  /// @brief A class of payloads.
  using PayloadType = Payload;

  /// @brief A buffer for receiving payloads from this index.
  using PayloadBuf = ::dbgroup::index::PayloadBuf<Payload, kMaxVarPaySize>;

  /// @brief A class for iterating through scan results.
  using Iterator = ::dbgroup::index::skip_list::Iterator<Key, Payload, Comp>;

  /**
   * @brief A class for constructing skip lists with given parameters.
   *
   * If a garbage collector is given, the built skip list shares it, and so the
   * parameters of garbage collection are ignored.
   *
   * @tparam T A class to be constructed (this class or a class whose
   * constructors receive the same arguments, such as `SkipListFixLen`).
   */
  template <class T>
  class BuilderFor;

  /// @brief A class for constructing skip lists with given parameters.
  using Builder = BuilderFor<SkipList>;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  /**
   * @brief Construct a new skip list.
   *
   * @param max_level The maximum height of nodes (default:
   * `kDefaultMaxHeight`).
   * @param prob The probability to determine node heights (default:
   * `kDefaultProb`).
   * @param gc_interval_ms The interval of garbage collection in milliseconds
   * (default: `kDefaultGCTime`).
   * @param gc_thread_num The number of worker threads for garbage collection
   * (default: `kDefaultGCThreadNum`).
   * @throws std::invalid_argument if a given parameter is invalid.
   */
  explicit SkipList(  //
      const size_t max_level = kDefaultMaxHeight,
      const double prob = kDefaultProb,
      const size_t gc_interval_ms = kDefaultGCTime,
      const size_t gc_thread_num = kDefaultGCThreadNum)
      : max_level_{VerifyMaxLevel(max_level)}
      , prob_{VerifyProbability(prob)}
      , gc_{std::make_shared<GC>(gc_interval_ms, gc_thread_num)}
      , head_{Node::CreateHead(max_level_)}
  {
  }

  /**
   * @brief Construct a new skip list with a shared garbage collector.
   *
   * @param gc A garbage collector shared with other indexes.
   * @param max_level The maximum height of nodes (default:
   * `kDefaultMaxHeight`).
   * @param prob The probability to determine node heights (default:
   * `kDefaultProb`).
   * @throws std::invalid_argument if the garbage collector is `nullptr` or a
   * given parameter is invalid.
   */
  explicit SkipList(  //
      std::shared_ptr<GC> gc,
      const size_t max_level = kDefaultMaxHeight,
      const double prob = kDefaultProb)
      : max_level_{VerifyMaxLevel(max_level)}
      , prob_{VerifyProbability(prob)}
      , gc_{VerifyGC(std::move(gc))}
      , head_{Node::CreateHead(max_level_)}
  {
  }

  SkipList(const SkipList&) = delete;
  SkipList(SkipList&&) = delete;

  auto operator=(const SkipList&) -> SkipList& = delete;
  auto operator=(SkipList&&) -> SkipList& = delete;

  /*##########################################################################*
   * Public destructors
   *##########################################################################*/

  /**
   * @brief Destroy the object.
   *
   */
  ~SkipList()
  {
    ReleaseNodes(head_->GetNext(0));
    Node::Release(head_);
  }

  /*##########################################################################*
   * Public read APIs
   *##########################################################################*/

  /**
   * @brief Read the payload corresponding to a given key if it exists.
   *
   * @param[in] key A search key.
   * @param[in] key_len The length of a target key.
   * @param[out] out A buffer for storing a read payload (ignored if nullptr).
   * @retval true if the key exists.
   * @retval false otherwise.
   * @throws std::invalid_argument if the key length is invalid.
   * @note If this function returns false, the contents of `out` are
   * unspecified.
   */
  auto
  Read(  //
      const Key& key,
      const size_t key_len,
      PayloadBuf* const out)  //
      -> bool
  {
    VerifyKeyLength<Key, kMaxVarKeySize>(key_len);
    const auto guard = gc_->CreateEpochGuard();

    const auto* const node = SearchKey(key);
    if (!node) return false;
    const auto record = node->LoadRecord();
    if (IsDeleted(record)) return false;
    Record::CopyTo(record, out);
    return true;
  }

  /**
   * @brief Perform a range scan in forward order with given keys.
   *
   * @param begin_key A tuple of a begin key, its length, and its openness
   * (true=closed).
   * @param end_key A tuple of an end key, its length, and its openness
   * (true=closed).
   * @return An iterator for accessing the records in forward order.
   * @throws std::invalid_argument if the length of a given key is invalid.
   * @note The iterator holds a guard for GC, so it must be destroyed before
   * this index (long-lived iterators delay the release of garbage). Since GC
   * guards cannot be nested, a thread holding the iterator must not call the
   * other APIs.
   * @note The iterator copies the end key, so callers can release the given keys
   * after this function returns.
   */
  [[nodiscard]]
  auto
  Scan(  //
      const ScanKey<Key>& begin_key = std::nullopt,
      const ScanKey<Key>& end_key = std::nullopt)  //
      -> Iterator
  {
    VerifyScanKeys<Key, kMaxVarKeySize>(begin_key, end_key);
    return Iterator{begin_key, end_key, head_, gc_->CreateEpochGuard()};
  }

  /*##########################################################################*
   * Public write APIs
   *##########################################################################*/

  /**
   * @brief Write (i.e., put) a given key/payload pair.
   *
   * @param key A target key.
   * @param key_len The length of a target key.
   * @param payload A target payload.
   * @param pay_len The length of a target payload.
   * @param merger A function for merging payloads when the key exists (ignored
   * if nullptr).
   * @throws std::invalid_argument if the key or payload length is invalid.
   * @note This function is the alias of `Upsert`.
   */
  void
  Write(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      Merger<Payload, Payload> merger = nullptr)
  {
    Put<kUpsert>(key, key_len, payload, pay_len, nullptr, merger);
  }

  /**
   * @brief Upsert (update or insert) a given key/payload pair.
   *
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[in] payload A target payload.
   * @param[in] pay_len The length of a target payload.
   * @param[out] old A buffer for storing a previous payload (ignored if
   * nullptr).
   * @param[in] merger A function for merging payloads when the key exists
   * (ignored if nullptr).
   * @retval true if an existing record is updated.
   * @retval false if a new record is inserted.
   * @throws std::invalid_argument if the key or payload length is invalid.
   * @note `merger` may be called multiple times due to retries, so it must not
   * have side effects.
   */
  auto
  Upsert(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      PayloadBuf* const old = nullptr,
      Merger<Payload, Payload> merger = nullptr)  //
      -> bool
  {
    return Put<kUpsert>(key, key_len, payload, pay_len, old, merger);
  }

  /**
   * @brief Insert a given key/payload pair.
   *
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[in] payload A target payload.
   * @param[in] pay_len The length of a target payload.
   * @param[out] old A buffer for storing an existing payload (ignored if
   * nullptr).
   * @retval true if a new record is inserted.
   * @retval false if the key exists.
   * @throws std::invalid_argument if the key or payload length is invalid.
   */
  auto
  Insert(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    return !Put<!kUpsert>(key, key_len, payload, pay_len, old, nullptr);
  }

  /**
   * @brief Update a record using a given key/payload pair.
   *
   * @tparam T A class of a given payload or delta (`Payload` or `Delta`).
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[in] payload A target payload or delta.
   * @param[in] pay_len The length of a target payload or delta.
   * @param[out] old A buffer for storing a previous payload (ignored if
   * nullptr).
   * @param[in] merger A function for merging payloads (ignored if nullptr).
   * @retval true if the key exists (i.e., succeeded).
   * @retval false otherwise.
   * @throws std::invalid_argument if the key or payload length is invalid, or a
   * delta is given without a merger.
   * @note A delta (i.e., `T` is not `Payload`) requires `merger`. `merger` may
   * be called multiple times due to retries, so it must not have side effects.
   */
  template <class T = Payload>
  auto
  Update(  //
      const Key& key,
      const size_t key_len,
      const std::type_identity_t<T>& payload,
      const size_t pay_len,
      PayloadBuf* const old = nullptr,
      Merger<Payload, T> merger = nullptr)  //
      -> bool
  {
    static_assert(                                               //
        std::is_same_v<T, Payload> || std::is_same_v<T, Delta>,  //
        "The update API requires the pre-defined Payload or Delta types.");
    VerifyKeyLength<Key, kMaxVarKeySize>(key_len);
    VerifyPayloadLength<T, kMaxVarPaySize>(pay_len);
    if constexpr (!std::is_same_v<T, Payload>) {
      if (!merger) [[unlikely]] {
        ThrowInvalidArgument("A delta requires a merger.");
      }
    }
    const auto guard = gc_->CreateEpochGuard();

    auto* const node = SearchKey(key);
    if (!node) return false;

    std::optional<uint64_t> new_rec{};
    const auto updated = Overwrite<T>(node, GetSrcAddr(payload), pay_len, new_rec, old, merger);
    if (new_rec) {
      Record::Release(*new_rec);
    }
    return updated;
  }

  /**
   * @brief Delete a record using a given key.
   *
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[out] old A buffer for storing a deleted payload (ignored if
   * nullptr).
   * @retval true if the key exists (i.e., succeeded).
   * @retval false otherwise.
   * @throws std::invalid_argument if the key length is invalid.
   */
  auto
  Delete(  //
      const Key& key,
      const size_t key_len,
      PayloadBuf* const old = nullptr)  //
      -> bool
  {
    VerifyKeyLength<Key, kMaxVarKeySize>(key_len);
    const auto guard = gc_->CreateEpochGuard();

    auto* const node = SearchKey(key);
    if (!node) return false;

    auto record = node->LoadRecord();
    do {
      if (IsDeleted(record)) return false;
    } while (!node->CASRecord(record, record | component::kDelBit));
    Record::CopyTo(record, old);

    node->DeleteLinks();
    if (node->RemoveOwner()) {
      Retire(node);
    }
    return true;
  }

  /*##########################################################################*
   * Public utilities
   *##########################################################################*/

  /**
   * @brief Bulkload specified key/payload pairs.
   *
   * This function constructs partial lists from sorted entries in parallel and
   * then concatenates them, so the entries must be unique and sorted in
   * ascending order. This function uses only the threads needed to assign at
   * most `entries_per_thread` entries to each thread.
   *
   * @tparam Entry A container of a key/payload pair.
   * @param entries All entries for bulkload.
   * @param thread_num The maximum number of threads used for bulkload.
   * @param leaf_fill Ignored (only for compatibility with other indexes).
   * @param inner_fill Ignored (only for compatibility with other indexes).
   * @param entries_per_thread The maximum number of entries assigned to each
   * thread.
   * @throws std::invalid_argument if `entries_per_thread` is zero or the
   * entries have invalid key/payload lengths or are not sorted without
   * duplicates.
   * @throws std::logic_error if this index is not empty.
   * @note This function must not be called concurrently with other APIs. For
   * variable-length payloads, each entry must be a tuple of a key, a payload,
   * the length of the key, and the length of the payload. If an exception is
   * thrown, this index remains empty and the nodes constructed so far are
   * released.
   */
  template <class Entry>
  void
  Bulkload(  //
      const std::vector<Entry>& entries,
      const size_t thread_num = 1,
      [[maybe_unused]] const double leaf_fill = 1.0,
      [[maybe_unused]] const double inner_fill = 1.0,
      const size_t entries_per_thread = bulkload::kDefaultEntriesPerThread)
  {
    static_assert(  //
        !IsVarLenData<Payload>() || std::tuple_size_v<Entry> == 4,
        "Bulkload entries for variable-length payloads must include their "
        "lengths.");
    bulkload::VerifyEntriesPerThread(entries_per_thread);
    if (entries.empty()) return;
    if (head_->GetNext(0)) [[unlikely]] {
      throw std::logic_error{"Bulkloading requires an empty index."};
    }

    // construct partial lists, which are released if an exception is thrown
    const auto rec_num = entries.size();
    const auto th_num = bulkload::GetThreadNum(rec_num, thread_num, entries_per_thread);
    std::vector<Node*> tails(max_level_, head_);
    std::vector<PartialList> lists(th_num);
    bulkload::RunTasksInParallel(th_num, [&](const size_t id) {
      ConstructPartialList(entries, rec_num * id / th_num, rec_num * (id + 1) / th_num, lists[id]);
    });

    // concatenate the partial lists
    for (auto& list : lists) {
      for (size_t pos = 0; pos < max_level_; ++pos) {
        const auto& [first, last] = list.ends[pos];
        if (!first) break;
        tails[pos]->StoreNext(pos, first);
        tails[pos] = last;
      }
      list.ends.clear();  // the nodes are now linked to this index
    }
  }

  /**
   * @retval 1st: The actual usage of this index.
   * @retval 2nd: The allocated memory amount for this index.
   */
  [[nodiscard]]
  auto
  MemoryUsage() const  //
      -> std::pair<size_t, size_t>
  {
    size_t total_used{};
    size_t total_alloc{};
    const auto usage = MemoryUsageDetailed();
    for (const auto& [used, allocated] : usage) {
      total_used += used;
      total_alloc += allocated;
    }
    return {total_used, total_alloc};
  }

  /**
   * @return The memory usage of each level (i.e., the bottom is at zero).
   * @retval 1st: The actual usage of nodes and payload blocks.
   * @retval 2nd: The allocated memory amount for nodes and payload blocks.
   * @note The bottom level includes the whole nodes and payload blocks except
   * for the links at the upper levels. The actual usage does not include
   * deleted nodes that are not unlinked yet.
   */
  [[nodiscard]]
  auto
  MemoryUsageDetailed() const  //
      -> std::vector<std::pair<size_t, size_t>>
  {
    const auto guard = gc_->CreateEpochGuard();

    // the head node has links at all the levels
    std::vector<std::pair<size_t, size_t>> usage(max_level_, {kWordSize, kWordSize});
    usage[0].first += head_->GetSizeWithoutLinks();
    usage[0].second += head_->GetSizeWithoutLinks();

    for (const auto* node = head_->GetNext(0); node; node = node->GetNext(0)) {
      const auto record = node->LoadRecord();
      const auto is_live = !IsDeleted(record);
      const auto size = node->GetSizeWithoutLinks() + Record::GetBlockSize(record);
      usage[0].first += is_live ? size : 0;
      usage[0].second += size;
      for (size_t pos = 0; pos < node->GetLevel(); ++pos) {
        usage[pos].first += is_live ? kWordSize : 0;
        usage[pos].second += kWordSize;
      }
    }
    return usage;
  }

  /*##########################################################################*
   * Public type definitions
   *##########################################################################*/

  template <class T>
  class BuilderFor
  {
   public:
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    BuilderFor() = default;

    BuilderFor(const BuilderFor&) = default;
    BuilderFor(BuilderFor&&) noexcept = default;

    auto operator=(const BuilderFor&) -> BuilderFor& = default;
    auto operator=(BuilderFor&&) noexcept -> BuilderFor& = default;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~BuilderFor() = default;

    /*########################################################################*
     * Public utilities
     *########################################################################*/

    /**
     * @brief Construct a skip list with the set parameters.
     *
     * @return A constructed skip list.
     * @throws std::invalid_argument if the set parameters are invalid.
     * @note If a garbage collector is set, the skip list uses it instead of
     * creating a new one with the set parameters.
     */
    [[nodiscard]]
    auto
    Build() const  //
        -> std::unique_ptr<T>
    {
      if (gc_) return std::make_unique<T>(gc_, max_level_, prob_);
      return std::make_unique<T>(max_level_, prob_, gc_interval_, gc_thread_num_);
    }

    /*########################################################################*
     * Public setters
     *########################################################################*/

    /**
     * @param max_level The maximum height of nodes.
     * @return Oneself.
     */
    auto
    SetMaxLevel(                          //
        const size_t max_level) noexcept  //
        -> BuilderFor&
    {
      max_level_ = max_level;
      return *this;
    }

    /**
     * @param prob The probability to determine node heights.
     * @return Oneself.
     */
    auto
    SetProbability(                  //
        const double prob) noexcept  //
        -> BuilderFor&
    {
      prob_ = prob;
      return *this;
    }

    /**
     * @param gc_interval_ms The interval of garbage collection [ms].
     * @return Oneself.
     * @note This value is ignored if a garbage collector is set.
     */
    auto
    SetGCInterval(                             //
        const size_t gc_interval_ms) noexcept  //
        -> BuilderFor&
    {
      gc_interval_ = gc_interval_ms;
      return *this;
    }

    /**
     * @param gc_thread_num The number of threads for garbage collection.
     * @return Oneself.
     * @note This value is ignored if a garbage collector is set.
     */
    auto
    SetGCThreadNum(                           //
        const size_t gc_thread_num) noexcept  //
        -> BuilderFor&
    {
      gc_thread_num_ = gc_thread_num;
      return *this;
    }

    /**
     * @param gc A garbage collector shared with other indexes.
     * @return Oneself.
     * @note A set garbage collector takes priority over the parameters of
     * garbage collection.
     */
    auto
    SetGC(                                //
        std::shared_ptr<GC> gc) noexcept  //
        -> BuilderFor&
    {
      gc_ = std::move(gc);
      return *this;
    }

   private:
    /*########################################################################*
     * Internal member variables
     *########################################################################*/

    /// @brief The maximum height of nodes.
    size_t max_level_{kDefaultMaxHeight};

    /// @brief The probability to determine node heights.
    double prob_{kDefaultProb};

    /// @brief The interval of garbage collection [ms].
    size_t gc_interval_{kDefaultGCTime};

    /// @brief The number of threads for garbage collection.
    size_t gc_thread_num_{kDefaultGCThreadNum};

    /// @brief A garbage collector shared with other indexes (if set).
    std::shared_ptr<GC> gc_{};
  };

 private:
  /*##########################################################################*
   * Internal types
   *##########################################################################*/

  /**
   * @brief A struct for retaining the nodes around a search key.
   *
   */
  struct Path {
    /// @brief The last active nodes whose keys are less than a search key.
    /// @note Only the levels of a skip list are initialized by searches.
    std::array<Node*, kMaxHeightLimit> preds;

    /// @brief The nodes indicated by the links of `preds`.
    /// @note If `nexts[i]` differs from `succs[i]`, all the nodes in
    /// `[nexts[i], succs[i])` have been deleted. Since the links of deleted
    /// nodes are never modified, replacing the link of `preds[i]` from
    /// `nexts[i]` unlinks exactly these nodes.
    /// @note Only the levels of a skip list are initialized by searches.
    std::array<Node*, kMaxHeightLimit> nexts;

    /// @brief The first active nodes whose keys are not less than a search key.
    /// @note Only the levels of a skip list are initialized by searches.
    std::array<Node*, kMaxHeightLimit> succs;
  };

  /**
   * @brief A struct for owning a list constructed by bulkloading.
   *
   * The owned nodes are released when an instance is destroyed (e.g., by an
   * exception) unless `ends` is cleared before destruction.
   */
  struct PartialList {
    /*########################################################################*
     * Public constructors and assignment operators
     *########################################################################*/

    PartialList() = default;

    PartialList(const PartialList&) = delete;
    PartialList(PartialList&&) = delete;

    auto operator=(const PartialList&) -> PartialList& = delete;
    auto operator=(PartialList&&) -> PartialList& = delete;

    /*########################################################################*
     * Public destructors
     *########################################################################*/

    ~PartialList()
    {
      if (!ends.empty()) {
        ReleaseNodes(ends[0].first);
      }
    }

    /*########################################################################*
     * Public member variables
     *########################################################################*/

    /// @brief The first and last nodes at each level.
    std::vector<std::pair<Node*, Node*>> ends{};
  };

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief A flag for overwriting existing records in `Put`.
  static constexpr bool kUpsert = true;

  /*##########################################################################*
   * Internal utilities for records
   *##########################################################################*/

  /**
   * @param record The word of a record.
   * @retval true if the record is deleted.
   * @retval false otherwise.
   */
  [[nodiscard]]
  static constexpr auto
  IsDeleted(                           //
      const uint64_t record) noexcept  //
      -> bool
  {
    return (record & component::kDelBit) != 0;
  }

  /**
   * @brief Create a record, reusing a released block if possible.
   *
   * @param src The address of a source payload.
   * @param len The length of the payload.
   * @return The word of a record.
   */
  [[nodiscard]]
  auto
  CreateRecord(  //
      const void* const src,
      const size_t len)  //
      -> uint64_t
  {
    if constexpr (Record::kReuseBlock) {
      return Record::Create(src, len, gc_->template GetPageIfPossible<BlockPage>());
    } else {
      return Record::Create(src, len);
    }
  }

  /**
   * @brief Add the block of a replaced or deleted record to GC.
   *
   * @param record The word of a record.
   */
  void
  RetireRecord(  //
      [[maybe_unused]] const uint64_t record)
  {
    if constexpr (Record::kReuseBlock) {
      gc_->template AddGarbage<BlockPage>(Record::GetBlock(record));
    } else if constexpr (Record::kIsVarLen) {
      gc_->AddGarbage(Record::GetBlock(record));
    }
  }

  /**
   * @brief Overwrite the record of a given node if it is not deleted.
   *
   * @tparam T A class of a given payload or delta.
   * @param[in] node A target node.
   * @param[in] src The address of a given payload or delta.
   * @param[in] len The length of the payload or delta.
   * @param[in,out] new_rec An unpublished record of the given payload. This
   * function creates it if needed and resets it if published.
   * @param[out] old A buffer for storing a previous payload (ignored if
   * nullptr).
   * @param[in] merger A function for merging payloads (ignored if nullptr).
   * @retval true if the record is overwritten.
   * @retval false if the record has been deleted.
   */
  template <class T>
  auto
  Overwrite(  //
      Node* const node,
      const WOPtr<T>* const src,
      const size_t len,
      std::optional<uint64_t>& new_rec,
      PayloadBuf* const old,
      Merger<Payload, T> merger)  //
      -> bool
  {
    auto record = node->LoadRecord();
    if (!merger) {
      while (!IsDeleted(record)) {
        if (!new_rec) {
          new_rec = CreateRecord(src, len);
        }
        if (node->CASRecord(record, *new_rec)) {
          new_rec.reset();
          Record::CopyTo(record, old);
          RetireRecord(record);
          return true;
        }
      }
      return false;
    }

    PayloadBuf buf;
    auto* const cur = old ? old : &buf;
    while (!IsDeleted(record)) {
      PayloadBuf merged;
      Record::CopyTo(record, cur);
      const auto merged_len =
          merger(reinterpret_cast<const WOPtr<Payload>*>(&(cur->data[0])), cur->len, src, len,  //
                 reinterpret_cast<WOPtr<Payload>*>(&(merged.data[0])));
      assert(merged_len <= (MaxSize<Payload, kMaxVarPaySize>()));
      const auto merged_rec = CreateRecord(&(merged.data[0]), merged_len);
      if (node->CASRecord(record, merged_rec)) {
        RetireRecord(record);
        return true;
      }
      Record::Release(merged_rec);
    }
    return false;
  }

  /*##########################################################################*
   * Internal utilities for nodes
   *##########################################################################*/

  /**
   * @brief Release given and subsequent nodes with their payloads immediately.
   *
   * @param node The first node at the bottom level.
   */
  static void
  ReleaseNodes(  //
      const Node* node) noexcept
  {
    while (node) {
      const auto* const next = node->GetNext(0);
      Record::Release(node->LoadRecord());
      Node::Release(node);
      node = next;
    }
  }

  /**
   * @return A random height of a new node.
   */
  [[nodiscard]]
  auto
  GetRandomLevel() const  //
      -> size_t
  {
    thread_local ::dbgroup::random::SplitMix64 rand_engine{std::random_device{}()};

    // use the upper 53 bits as a real number in [0, 1) because standard
    // distributions are much slower than the random engine
    constexpr size_t kUnusedBits = 11;
    constexpr double kUnit = 0x1p-53;
    size_t level = 1;
    while (level < max_level_
           && static_cast<double>(rand_engine() >> kUnusedBits) * kUnit < prob_) {
      ++level;
    }
    return level;
  }

  /**
   * @param key A search key.
   * @return The node with the search key if it exists, or nullptr otherwise.
   * @note The record of a returned node may have been deleted.
   */
  [[nodiscard]]
  auto
  SearchKey(                 //
      const Key& key) const  //
      -> Node*
  {
    auto* const node = head_->template Search<kClosed>(key);
    return (node && !node->GT(key)) ? node : nullptr;
  }

  /**
   * @brief Search the nodes around a given key at each level.
   *
   * This function only skips deleted nodes without unlinking them.
   *
   * @param[in] key A search key.
   * @param[out] path The nodes around the search key.
   */
  void
  SearchPath(  //
      const Key& key,
      Path& path) const
  {
    while (!TrySearchPath(key, path)) {
      // retry from the head node
    }
  }

  /**
   * @brief Try to search the nodes around a given key at each level.
   *
   * @param[in] key A search key.
   * @param[out] path The nodes around the search key.
   * @retval true if the search succeeds.
   * @retval false if a predecessor has been deleted during the search.
   */
  auto
  TrySearchPath(  //
      const Key& key,
      Path& path) const  //
      -> bool
  {
    auto* pred = head_;
    for (auto pos = max_level_; pos-- > 0;) {
      const auto pred_link = pred->LoadLink(pos);
      if (Node::IsDeleted(pred_link)) return false;  // the link may be old

      auto* next = Node::ToNode(pred_link);
      auto* cur = next;
      while (cur) {
        const auto link = cur->LoadLink(pos);
        if (!Node::IsDeleted(link)) {
          if (!cur->LT(key)) break;
          pred = cur;
          next = Node::ToNode(link);
        }
        cur = Node::ToNode(link);
      }
      path.preds[pos] = pred;
      path.nexts[pos] = next;
      path.succs[pos] = cur;
    }
    return true;
  }

  /**
   * @brief Link a new node at all the levels except the bottom one.
   *
   * @param node A new node that has already been linked at the bottom level.
   * @param path The nodes around the key of the new node.
   */
  void
  LinkUpperLevels(  //
      Node* const node,
      Path& path)
  {
    const auto& key = node->GetKey();
    for (size_t pos = 1; pos < node->GetLevel(); ++pos) {
      while (true) {
        const auto link = node->LoadLink(pos);
        if (Node::IsDeleted(link)) return;  // the new node has been deleted

        // if the next node has the same key, it is an old node to be unlinked
        auto* const succ = path.succs[pos];
        if (!succ || succ->GT(key)) {
          if (!node->CASNext(pos, Node::ToNode(link), succ)) return;
          if (path.preds[pos]->CASNext(pos, path.nexts[pos], node)) break;
        }
        SearchPath(key, path);
      }
    }
  }

  /**
   * @param node A deleted node.
   * @param pos A target level.
   * @param path The nodes around the key of the deleted node.
   * @retval true if the deleted node is linked at the level.
   * @retval false otherwise.
   */
  [[nodiscard]]
  static auto
  IsLinked(  //
      const Node* const node,
      const size_t pos,
      const Path& path) noexcept  //
      -> bool
  {
    const auto* cur = path.nexts[pos];
    while (cur != path.succs[pos] && cur != node) {
      cur = cur->GetNext(pos);
    }
    return cur == node;
  }

  /**
   * @brief Unlink a deleted node and add it to GC.
   *
   * @param node A deleted node without owners.
   */
  void
  Retire(  //
      const Node* const node)
  {
    const auto& key = node->GetKey();
    Path path;
    SearchPath(key, path);
    for (auto pos = node->GetLevel(); pos-- > 0;) {
      // other threads may have already unlinked the node by insertion/deletion
      while (IsLinked(node, pos, path)
             && !path.preds[pos]->CASNext(pos, path.nexts[pos], path.succs[pos])) {
        SearchPath(key, path);
      }
    }
    RetireRecord(node->LoadRecord());
    gc_->template AddGarbage<NodePage>(node);
  }

  /**
   * @brief Insert a record or overwrite it if required.
   *
   * @tparam kOverwrite A flag for overwriting an existing record.
   * @param[in] key A target key.
   * @param[in] key_len The length of a target key.
   * @param[in] payload A target payload.
   * @param[in] pay_len The length of a target payload.
   * @param[out] old A buffer for storing an existing payload (ignored if
   * nullptr).
   * @param[in] merger A function for merging payloads (ignored if nullptr).
   * @retval true if the key exists.
   * @retval false if a new record is inserted.
   * @throws std::invalid_argument if the key or payload length is invalid.
   */
  template <bool kOverwrite>
  auto
  Put(  //
      const Key& key,
      const size_t key_len,
      const Payload& payload,
      const size_t pay_len,
      PayloadBuf* const old,
      [[maybe_unused]] Merger<Payload, Payload> merger)  //
      -> bool
  {
    VerifyKeyLength<Key, kMaxVarKeySize>(key_len);
    VerifyPayloadLength<Payload, kMaxVarPaySize>(pay_len);
    const auto guard = gc_->CreateEpochGuard();
    const auto* const src = GetSrcAddr(payload);

    Path path;
    Node* new_node{};
    std::optional<uint64_t> new_rec{};
    while (true) {
      SearchPath(key, path);
      auto* const succ = path.succs[0];
      if (succ && !succ->GT(key)) {
        // the key exists unless the record has been deleted
        bool exists{};
        if constexpr (kOverwrite) {
          exists = Overwrite<Payload>(succ, src, pay_len, new_rec, old, merger);
        } else {
          const auto record = succ->LoadRecord();
          exists = !IsDeleted(record);
          if (exists) {
            Record::CopyTo(record, old);
          }
        }
        if (exists) {
          if (new_node) {
            Node::Release(new_node);
          }
          if (new_rec) {
            Record::Release(*new_rec);
          }
          return true;
        }

        // the deleting thread may stop before deleting the links, so help it to
        // skip the deleted node in the next search
        succ->DeleteLinks();
        continue;
      }

      if (!new_rec) {
        new_rec = CreateRecord(src, pay_len);
      }
      if (!new_node) {
        new_node = Node::Create(GetRandomLevel(), key, key_len);
        if (new_node->GetLevel() > 1) {
          new_node->AddOwner();  // this thread owns the node until linking it
        }
      }
      new_node->StoreRecord(*new_rec);
      new_node->StoreNext(0, succ);
      if (path.preds[0]->CASNext(0, path.nexts[0], new_node)) {  // also unlink deleted nodes
        if (new_node->GetLevel() > 1) {
          LinkUpperLevels(new_node, path);
          if (new_node->RemoveOwner()) {
            Retire(new_node);  // the node was deleted during linking
          }
        }
        return false;
      }
    }
  }

  /*##########################################################################*
   * Internal utilities for bulkloading
   *##########################################################################*/

  /**
   * @brief Construct a list from a part of entries.
   *
   * @tparam Entry A container of a key/payload pair.
   * @param[in] entries All entries for bulkload.
   * @param[in] begin The begin position of target entries.
   * @param[in] end The end position of target entries.
   * @param[out] list A constructed list.
   * @throws std::invalid_argument if the entries have invalid key/payload
   * lengths or are not sorted without duplicates.
   */
  template <class Entry>
  void
  ConstructPartialList(  //
      const std::vector<Entry>& entries,
      const size_t begin,
      const size_t end,
      PartialList& list) const
  {
    list.ends.resize(max_level_);
    for (auto i = begin; i < end; ++i) {
      const auto& [key, payload, key_len, pay_len] = ParseEntry(entries[i]);
      VerifyKeyLength<Key, kMaxVarKeySize>(key_len);
      VerifyPayloadLength<Payload, kMaxVarPaySize>(pay_len);
      if (i > 0 && !Comp{}(ParseKey(entries[i - 1]).first, key)) [[unlikely]] {
        ThrowInvalidArgument("Bulkload entries must be sorted without duplicates.");
      }

      // link the node before creating its record so that the list owns the node
      auto* const node = Node::Create(GetRandomLevel(), key, key_len);
      for (size_t pos = 0; pos < node->GetLevel(); ++pos) {
        auto& [first, last] = list.ends[pos];
        if (last) {
          last->StoreNext(pos, node);
        } else {
          first = node;
        }
        last = node;
      }
      node->StoreRecord(Record::Create(GetSrcAddr(payload), pay_len));
    }
  }

  /*##########################################################################*
   * Internal verifiers
   *##########################################################################*/

  /**
   * @param max_level The maximum height of nodes.
   * @return The verified height.
   * @throws std::invalid_argument if the height is invalid.
   */
  [[nodiscard]]
  static auto
  VerifyMaxLevel(              //
      const size_t max_level)  //
      -> size_t
  {
    if (max_level == 0 || max_level > kMaxHeightLimit) [[unlikely]] {
      ThrowInvalidArgument("The maximum height must be in [1, kMaxHeightLimit].");
    }
    return max_level;
  }

  /**
   * @param prob The probability to determine node heights.
   * @return The verified probability.
   * @throws std::invalid_argument if the probability is invalid.
   */
  [[nodiscard]]
  static auto
  VerifyProbability(      //
      const double prob)  //
      -> double
  {
    if (std::isnan(prob) || prob <= 0.0 || prob >= 1.0) [[unlikely]] {
      ThrowInvalidArgument("The probability to determine node heights must be in (0, 1).");
    }
    return prob;
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      IsTriviallyCopyable<Key>(),
      "A key type must be trivially copyable "
      "(i.e., copyable with std::memcpy).");

  static_assert(  //
      IsTriviallyCopyable<Payload>(),
      "A payload type must be trivially copyable (i.e., copyable with "
      "std::memcpy).");

  static_assert(  //
      IsTriviallyCopyable<Delta>(),
      "A delta type must be trivially copyable "
      "(i.e., copyable with std::memcpy).");

  static_assert(  //
      GC::template HasTarget<NodePage>(),
      "A garbage collector must have `NodePage` for nodes.");

  static_assert(  //
      !Record::kReuseBlock || GC::template HasTarget<BlockPage>(),
      "A garbage collector must have `Block<Payload>` for fixed-length "
      "payloads.");

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief The maximum height of nodes.
  size_t max_level_{kDefaultMaxHeight};

  /// @brief The probability to determine node heights.
  double prob_{kDefaultProb};

  /// @brief A garbage collector.
  std::shared_ptr<GC> gc_{};

  /// @brief A dummy head node.
  Node* head_{};
};

/**
 * @brief Skip lists for fixed-length payloads with APIs returning
 * `std::optional`.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 * @tparam GC A garbage collector for releasing nodes and payloads.
 * @tparam Delta A class for representing delta updates.
 * @note This class is defined by inheritance instead of an alias template so
 * that it can receive pack expansions as its template arguments.
 */
template <class Key,
          class Payload,
          class Comp = ::std::less<Key>,
          class GC = DefaultGC_t<Key, Payload, Comp>,
          class Delta = Payload>
class SkipListFixLen : public FixLenWrapper<SkipList<Key, Payload, Comp, GC, Delta>>
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Index = SkipList<Key, Payload, Comp, GC, Delta>;
  using Wrapper = FixLenWrapper<Index>;

 public:
  /*##########################################################################*
   * Public type declarations
   *##########################################################################*/

  /// @brief A class for constructing skip lists with given parameters.
  using Builder = typename Index::template BuilderFor<SkipListFixLen>;

  /*##########################################################################*
   * Public constructors and assignment operators
   *##########################################################################*/

  using Wrapper::Wrapper;
};

}  // namespace dbgroup::index::skip_list

#endif  // SKIP_LIST_DBGROUP_INDEX_SKIP_LIST_SKIP_LIST_HPP_
