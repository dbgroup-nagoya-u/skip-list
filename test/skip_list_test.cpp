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

// the corresponding header
#include "dbgroup/index/skip_list/skip_list.hpp"

// C++ standard libraries
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/concepts.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/thread/id_manager.hpp>

// local sources
#include "dbgroup/index/skip_list/utility.hpp"

namespace dbgroup::index
{
/**
 * @brief Treat C strings as variable-length data in this test.
 *
 * @retval true always.
 */
template <>
constexpr auto
IsVarLenData<char*>() noexcept  //
    -> bool
{
  return true;
}

namespace skip_list::test
{
/*############################################################################*
 * Global constants and types
 *############################################################################*/

using List = SkipList<uint64_t, uint64_t>;
using ListFixLen = SkipListFixLen<uint64_t, uint64_t>;
using VarList = SkipList<char*, char*, CompareAsCString>;
using DefaultGC = DefaultGC_t<uint64_t, uint64_t, std::less<>>;

/**
 * @brief A key class whose alignment is larger than the default one.
 *
 */
struct alignas(k64) AlignedKey {
  uint64_t val{};

  constexpr auto
  operator<(                                 //
      const AlignedKey& rhs) const noexcept  //
      -> bool
  {
    return val < rhs.val;
  }
};

constexpr size_t kLen = sizeof(uint64_t);
constexpr size_t kRecNum = 1000;
constexpr size_t kThreadNum = 8;

/*############################################################################*
 * Static assertions for APIs
 *############################################################################*/

static_assert(HasReadWithBuf<List, uint64_t, uint64_t>());
static_assert(HasScan<List, uint64_t, uint64_t>());
static_assert(!HasScanBackward<List, uint64_t, uint64_t>());
static_assert(HasWriteWithBuf<List, uint64_t, uint64_t>());
static_assert(HasUpsertWithBuf<List, uint64_t, uint64_t>());
static_assert(HasInsertWithBuf<List, uint64_t, uint64_t>());
static_assert(HasUpdateWithBuf<List, uint64_t, uint64_t>());
static_assert(HasDeleteWithBuf<List, uint64_t, uint64_t>());
static_assert(HasBulkload<List, uint64_t, uint64_t>());
static_assert(HasMemoryUsage<List>());

/*############################################################################*
 * Global utilities
 *############################################################################*/

/**
 * @brief A merger for adding payloads or deltas.
 *
 */
template <class T>
auto
Add(  //
    const uint64_t* old_pay,
    [[maybe_unused]] const size_t old_len,
    const T* delta,
    [[maybe_unused]] const size_t delta_len,
    uint64_t* out_pay)  //
    -> size_t
{
  *out_pay = *old_pay + *delta;
  return sizeof(uint64_t);
}

/**
 * @brief A merger for concatenating C strings.
 *
 */
auto
Concat(  //
    const char* old_pay,
    const size_t old_len,
    const char* delta,
    const size_t delta_len,
    char* out_pay)  //
    -> size_t
{
  std::memcpy(out_pay, old_pay, old_len - 1);
  std::memcpy(out_pay + old_len - 1, delta, delta_len);
  return old_len + delta_len - 1;
}

/**
 * @brief Run a function with multiple threads.
 *
 */
void
RunMT(  //
    const std::function<void(size_t)>& func)
{
  std::vector<std::thread> threads{};
  threads.reserve(kThreadNum);
  for (size_t i = 0; i < kThreadNum; ++i) {
    threads.emplace_back(func, i);
  }
  for (auto& t : threads) {
    t.join();
  }
}

auto
MakeEntries(           //
    const size_t num)  //
    -> std::vector<std::pair<uint64_t, uint64_t>>
{
  std::vector<std::pair<uint64_t, uint64_t>> entries{};
  entries.reserve(num);
  for (size_t i = 0; i < num; ++i) {
    entries.emplace_back(i, i + 1);
  }
  return entries;
}

template <class Index>
auto
CountRecords(      //
    Index& index)  //
    -> size_t
{
  size_t count = 0;
  for (auto&& iter = index.Scan(); iter; ++iter) {
    ++count;
  }
  return count;
}

/*############################################################################*
 * Unit tests for builders
 *############################################################################*/

TEST(SkipListBuilderTest, BuiltIndexesWithAllParametersStoreRecords)
{
  auto list = List::Builder{}
                  .SetMaxLevel(4)
                  .SetProbability(0.5)
                  .SetGCInterval(10)
                  .SetGCThreadNum(2)
                  .Build();
  for (uint64_t i = 0; i < kRecNum; ++i) {
    EXPECT_TRUE(list->Insert(i, kLen, i, kLen));
  }
  EXPECT_EQ(list->MemoryUsageDetailed().size(), 4);
  EXPECT_EQ(CountRecords(*list), kRecNum);
}

TEST(SkipListBuilderTest, BuiltFixLenIndexesStoreRecords)
{
  auto list = ListFixLen::Builder{}.SetMaxLevel(1).Build();
  EXPECT_FALSE(list->Insert(1, 2));
  EXPECT_EQ(list->Read(1), 2);
}

TEST(SkipListBuilderTest, BuiltIndexesShareGivenGC)
{
  auto gc = std::make_shared<DefaultGC>(10, 1);
  {
    auto list_1 = List::Builder{}.SetGC(gc).Build();
    auto list_2 = ListFixLen::Builder{}.SetGC(gc).Build();
    EXPECT_EQ(gc.use_count(), 3);
    for (uint64_t i = 0; i < kRecNum; ++i) {
      list_1->Write(i, kLen, i, kLen);
      list_2->Write(i, i + 1);
      EXPECT_TRUE(list_1->Delete(i, kLen));
      EXPECT_EQ(list_2->Delete(i), i + 1);
    }
  }
  EXPECT_EQ(gc.use_count(), 1);
}

TEST(SkipListBuilderTest, InvalidParametersThrowExceptions)
{
  EXPECT_THROW(List{std::shared_ptr<DefaultGC>{}}, std::invalid_argument);
  EXPECT_THROW((void)List::Builder{}.SetMaxLevel(0).Build(), std::invalid_argument);
  EXPECT_THROW((void)List::Builder{}.SetMaxLevel(kMaxHeightLimit + 1).Build(),
               std::invalid_argument);
  EXPECT_NO_THROW((void)List::Builder{}.SetMaxLevel(kMaxHeightLimit).Build());
  for (const auto p : {0.0, 1.0, -0.5, std::numeric_limits<double>::quiet_NaN()}) {
    EXPECT_THROW((void)List::Builder{}.SetProbability(p).Build(), std::invalid_argument);
  }
  EXPECT_THROW((void)List::Builder{}.SetGCThreadNum(0).Build(), std::invalid_argument);
}

/*############################################################################*
 * Unit tests for verifying lengths
 *############################################################################*/

TEST(SkipListLengthTest, InvalidFixedLengthsThrowExceptions)
{
  List list{};
  List::PayloadBuf buf{};
  EXPECT_THROW(list.Read(0, 4, &buf), std::invalid_argument);
  EXPECT_THROW(list.Write(0, 4, 0, kLen), std::invalid_argument);
  EXPECT_THROW(list.Upsert(0, kLen, 0, 4), std::invalid_argument);
  EXPECT_THROW(list.Insert(0, kLen, 0, 4), std::invalid_argument);
  EXPECT_THROW(list.Update(0, kLen, 0, 4), std::invalid_argument);
  EXPECT_THROW(list.Delete(0, 4), std::invalid_argument);
  EXPECT_THROW((void)list.Scan(std::make_tuple(0UL, 4UL, kClosed)), std::invalid_argument);
  EXPECT_EQ(CountRecords(list), 0);
}

TEST(SkipListLengthTest, InvalidVariableLengthsThrowExceptions)
{
  VarList list{};
  std::string key(kMaxVarKeySize, 'k');
  std::string pay(kMaxVarPaySize, 'p');
  EXPECT_THROW(list.Insert(key.data(), 0, pay.data(), 1), std::invalid_argument);
  EXPECT_THROW(list.Insert(key.data(), kMaxVarKeySize + 1, pay.data(), 1), std::invalid_argument);
  EXPECT_THROW(list.Insert(key.data(), 1, pay.data(), kMaxVarPaySize + 1), std::invalid_argument);

  key.back() = '\0';
  EXPECT_TRUE(list.Insert(key.data(), kMaxVarKeySize, pay.data(), kMaxVarPaySize));
  VarList::PayloadBuf buf{};
  EXPECT_TRUE(list.Read(key.data(), kMaxVarKeySize, &buf));
  EXPECT_EQ(std::string(buf.Get(), buf.len), pay);

  // empty payloads are also allowed
  EXPECT_TRUE(list.Update(key.data(), kMaxVarKeySize, nullptr, 0, &buf));
  EXPECT_EQ(buf.len, kMaxVarPaySize);
  EXPECT_TRUE(list.Delete(key.data(), kMaxVarKeySize, &buf));
  EXPECT_EQ(buf.len, 0);
}

/*############################################################################*
 * Unit tests for write APIs
 *############################################################################*/

TEST(SkipListWriteTest, WriteAPIsReturnPreviousPayloads)
{
  List list{};
  List::PayloadBuf buf{};
  EXPECT_FALSE(list.Read(1, kLen, &buf));
  EXPECT_FALSE(list.Update(1, kLen, 1, kLen, &buf));
  EXPECT_FALSE(list.Delete(1, kLen, &buf));

  EXPECT_FALSE(list.Upsert(1, kLen, 10, kLen, &buf));
  EXPECT_TRUE(list.Upsert(1, kLen, 11, kLen, &buf));
  EXPECT_EQ(buf.Get(), 10);
  EXPECT_FALSE(list.Insert(1, kLen, 12, kLen, &buf));
  EXPECT_EQ(buf.Get(), 11);
  EXPECT_TRUE(list.Update(1, kLen, 13, kLen, &buf));
  EXPECT_EQ(buf.Get(), 11);
  EXPECT_TRUE(list.Delete(1, kLen, &buf));
  EXPECT_EQ(buf.Get(), 13);
  EXPECT_EQ(buf.len, kLen);
  EXPECT_FALSE(list.Delete(1, kLen));
  EXPECT_TRUE(list.Insert(1, kLen, 14, kLen));
  EXPECT_TRUE(list.Read(1, kLen, nullptr));
}

TEST(SkipListWriteTest, FixLenAPIsReturnPreviousPayloads)
{
  ListFixLen list{};
  EXPECT_EQ(list.Read(1), std::nullopt);
  EXPECT_EQ(list.Upsert(1, 10), std::nullopt);
  EXPECT_EQ(list.Upsert(1, 1, kLen, &Add<uint64_t>), 10);
  EXPECT_EQ(list.Insert(1, 0), 11);
  EXPECT_EQ(list.Update(1, 12), 11);
  EXPECT_EQ(list.Read(1), 12);
  EXPECT_EQ(list.Delete(1), 12);
  EXPECT_EQ(list.Update(1, 0), std::nullopt);
}

TEST(SkipListWriteTest, PayloadsWithMSBAreNotMistakenForDeletedOnes)
{
  constexpr auto kMax = std::numeric_limits<uint64_t>::max();
  ListFixLen list{};
  EXPECT_FALSE(list.Insert(1, kMax));
  EXPECT_EQ(list.Read(1), kMax);

  SkipListFixLen<uint64_t, int32_t> small_list{};
  EXPECT_FALSE(small_list.Insert(1, -1));
  EXPECT_EQ(small_list.Read(1), -1);
}

TEST(SkipListWriteTest, MergersCanExtendVariableLengthPayloads)
{
  VarList list{};
  std::string key{"key"};
  std::string pay{"ab"};
  VarList::PayloadBuf buf{};
  list.Write(key.data(), 4, pay.data(), 3, &Concat);
  EXPECT_TRUE(list.Upsert(key.data(), 4, pay.data(), 3, &buf, &Concat));
  EXPECT_STREQ(buf.Get(), "ab");
  EXPECT_TRUE(list.Update(key.data(), 4, pay.data(), 3, &buf, &Concat));
  EXPECT_STREQ(buf.Get(), "abab");
  EXPECT_TRUE(list.Read(key.data(), 4, &buf));
  EXPECT_STREQ(buf.Get(), "ababab");
  EXPECT_EQ(buf.len, 7);
}

TEST(SkipListWriteTest, DeltasAreMergedIntoPayloads)
{
  using DeltaList = SkipList<uint64_t, uint64_t, std::less<>, DefaultGC, uint32_t>;
  DeltaList list{};
  DeltaList::PayloadBuf buf{};
  EXPECT_FALSE(list.Update<uint32_t>(1, kLen, 1, 4, &buf, &Add<uint32_t>));
  list.Write(1, kLen, 10, kLen);
  EXPECT_TRUE(list.Update<uint32_t>(1, kLen, 1, 4, &buf, &Add<uint32_t>));
  EXPECT_EQ(buf.Get(), 10);
  EXPECT_THROW(list.Update<uint32_t>(1, kLen, 1, kLen, &buf, &Add<uint32_t>),
               std::invalid_argument);
  EXPECT_THROW(list.Update<uint32_t>(1, kLen, 1, 4), std::invalid_argument);
  EXPECT_TRUE(list.Read(1, kLen, &buf));
  EXPECT_EQ(buf.Get(), 11);
}

/*############################################################################*
 * Unit tests for memory usage
 *############################################################################*/

TEST(SkipListMemoryUsageTest, MemoryUsageReflectsRecords)
{
  List list{};
  const auto empty = list.MemoryUsage();
  EXPECT_GT(empty.first, 0);

  for (uint64_t i = 0; i < kRecNum; ++i) {
    list.Write(i, kLen, i, kLen);
  }
  const auto usage = list.MemoryUsage();
  EXPECT_GT(usage.first, empty.first + (kRecNum * 2 * kLen));
  std::pair<size_t, size_t> sum{};
  for (const auto& [used, allocated] : list.MemoryUsageDetailed()) {
    sum.first += used;
    sum.second += allocated;
  }
  EXPECT_EQ(sum, usage);

  for (uint64_t i = 0; i < kRecNum; ++i) {
    list.Delete(i, kLen);
  }
  EXPECT_EQ(list.MemoryUsage(), empty);
}

/*############################################################################*
 * Unit tests for iterators
 *############################################################################*/

TEST(SkipListIteratorTest, ScansReturnRecordsInRange)
{
  List list{};
  for (uint64_t i = 0; i < kRecNum; ++i) {
    list.Write(2 * i, kLen, i, kLen);
  }

  const auto verify = [&](const uint64_t b, const bool b_closed, const uint64_t e,
                          const bool e_closed) {
    std::vector<uint64_t> expected{};
    for (uint64_t k = 0; k < 2 * kRecNum; k += 2) {
      if ((b_closed ? k >= b : k > b) && (e_closed ? k <= e : k < e)) {
        expected.emplace_back(k);
      }
    }
    std::vector<uint64_t> actual{};
    for (auto&& it =
             list.Scan(std::make_tuple(b, kLen, b_closed), std::make_tuple(e, kLen, e_closed));
         it; ++it) {
      const auto [key, payload] = *it;
      EXPECT_EQ(key, 2 * payload);
      EXPECT_EQ(it.GetKeyLength(), kLen);
      EXPECT_EQ(it.GetPayloadLength(), kLen);
      actual.emplace_back(key);
    }
    EXPECT_EQ(actual, expected);
  };
  for (const auto b_closed : {kClosed, kOpen}) {
    for (const auto e_closed : {kClosed, kOpen}) {
      verify(10, b_closed, 20, e_closed);
      verify(11, b_closed, 21, e_closed);
      verify(10, b_closed, 10, e_closed);
      verify(20, b_closed, 10, e_closed);
      verify(0, b_closed, 2 * kRecNum, e_closed);
      verify(2 * kRecNum, b_closed, 3 * kRecNum, e_closed);
    }
  }
}

TEST(SkipListIteratorTest, MovedIteratorsContinueScans)
{
  List list{};
  EXPECT_FALSE(list.Scan());
  for (uint64_t i = 0; i < 4; ++i) {
    list.Write(i, kLen, i, kLen);
  }

  List::Iterator iter{};
  EXPECT_FALSE(iter);
  iter = list.Scan();
  ++iter;
  auto moved = std::move(iter);
  EXPECT_FALSE(iter);  // NOLINT(bugprone-use-after-move)
  EXPECT_TRUE(moved);
  EXPECT_EQ(moved.GetKey(), 1);
  ++moved;
  EXPECT_EQ(moved.GetKey(), 2);

  // assignments must release the current guard
  iter = std::move(moved);
  EXPECT_EQ(iter.GetPayload(), 2);
}

TEST(SkipListIteratorTest, IteratorsReturnVariableLengthData)
{
  VarList list{};
  std::vector<std::string> keys{"a", "ab", "abc", "b"};
  for (auto& key : keys) {
    list.Write(key.data(), key.size() + 1, key.data(), key.size() + 1);
  }
  size_t pos = 0;
  for (auto&& iter = list.Scan(); iter; ++iter, ++pos) {
    EXPECT_STREQ(iter.GetKey(), keys[pos].c_str());
    EXPECT_STREQ(iter.GetPayload(), keys[pos].c_str());
    EXPECT_EQ(iter.GetKeyLength(), keys[pos].size() + 1);
    EXPECT_EQ(iter.GetPayloadLength(), keys[pos].size() + 1);
  }
  EXPECT_EQ(pos, keys.size());
}

TEST(SkipListIteratorTest, IteratorsRetainCopiedEndKeys)
{
  VarList list{};
  std::vector<std::string> keys{"a", "ab", "abc", "b"};
  for (auto& key : keys) {
    list.Write(key.data(), key.size() + 1, key.data(), key.size() + 1);
  }

  auto end_key = std::make_unique<char[]>(4);
  std::memcpy(end_key.get(), "abc", 4);
  auto iter = list.Scan(std::nullopt, std::make_tuple(end_key.get(), size_t{4}, kClosed));
  std::memcpy(end_key.get(), "a", 2);
  end_key.reset();  // the iterator must not refer to the given key

  auto moved = std::move(iter);  // the copied key must also be moved
  size_t count = 0;
  for (; moved; ++moved, ++count) {
    EXPECT_STREQ(moved.GetKey(), keys[count].c_str());
  }
  EXPECT_EQ(count, 3);
}

TEST(SkipListIteratorTest, OverAlignedKeysCanBeScanned)
{
  SkipListFixLen<AlignedKey, uint64_t> list{};
  for (uint64_t i = 0; i < kRecNum; ++i) {
    list.Write(AlignedKey{i}, i);
  }
  uint64_t expected = 0;
  const auto end_key = std::make_tuple(AlignedKey{10}, sizeof(AlignedKey), kOpen);
  for (auto&& iter = list.Scan(std::nullopt, end_key); iter; ++iter, ++expected) {
    EXPECT_EQ(iter.GetKey().val, expected);
    EXPECT_EQ(iter.GetPayload(), expected);
  }
  EXPECT_EQ(expected, 10);
}

TEST(SkipListIteratorTest, IteratorsReadLatestRecordsAfterDeletionOfCurrentNodes)
{
  List list{};
  for (uint64_t i = 0; i < 4; ++i) {
    list.Write(2 * i, kLen, i, kLen);
  }

  auto&& iter = list.Scan();
  std::thread{[&] {
    list.Delete(0, kLen);  // the iterator indicates this record
    list.Write(1, kLen, 10, kLen);
    list.Delete(2, kLen);
    list.Write(2, kLen, 20, kLen);
  }}.join();

  EXPECT_EQ(iter.GetPayload(), 0);  // the read record is protected
  ++iter;
  EXPECT_EQ(iter.GetPayload(), 10);
  ++iter;
  EXPECT_EQ(iter.GetPayload(), 20);
  ++iter;
  EXPECT_EQ(iter.GetKey(), 4);
}

/*############################################################################*
 * Unit tests for bulkloading
 *############################################################################*/

TEST(SkipListBulkloadTest, BulkloadedRecordsCanBeModified)
{
  const auto entries = MakeEntries(kRecNum);
  for (const size_t th_num : {1, 3, 8}) {
    ListFixLen list{};
    list.Bulkload(entries, th_num, 1.0, 1.0, 1);
    uint64_t expected = 0;
    for (auto&& iter = list.Scan(); iter; ++iter, ++expected) {
      EXPECT_EQ(iter.GetKey(), expected);
      EXPECT_EQ(iter.GetPayload(), expected + 1);
    }
    EXPECT_EQ(expected, kRecNum);
    for (uint64_t i = 0; i < kRecNum; i += 2) {
      EXPECT_EQ(list.Delete(i), i + 1);
      EXPECT_EQ(list.Read(i + 1), i + 2);
    }
    EXPECT_EQ(CountRecords(list), kRecNum / 2);
  }
}

TEST(SkipListBulkloadTest, FewerEntriesThanThreadsCanBeBulkloaded)
{
  List list{};
  list.Bulkload(std::vector<std::pair<uint64_t, uint64_t>>{});
  EXPECT_EQ(CountRecords(list), 0);
  list.Bulkload(MakeEntries(3), kThreadNum, 1.0, 1.0, 1);
  EXPECT_EQ(CountRecords(list), 3);
}

TEST(SkipListBulkloadTest, VariableLengthDataCanBeBulkloaded)
{
  std::vector<std::string> keys{"a", "ab", "abc", "b"};
  std::vector<std::tuple<char*, char*, size_t, size_t>> entries{};
  entries.reserve(keys.size());
  for (auto& key : keys) {
    entries.emplace_back(key.data(), key.data(), key.size() + 1, key.size() + 1);
  }
  VarList list{};
  list.Bulkload(entries, 2, 1.0, 1.0, 1);
  VarList::PayloadBuf buf{};
  for (auto& key : keys) {
    EXPECT_TRUE(list.Read(key.data(), key.size() + 1, &buf));
    EXPECT_STREQ(buf.Get(), key.c_str());
  }
}

TEST(SkipListBulkloadTest, InvalidBulkloadThrowsExceptionsAndKeepsIndexEmpty)
{
  List list{};
  const auto entries = MakeEntries(kRecNum);
  EXPECT_THROW(list.Bulkload(entries, 1, 1.0, 1.0, 0), std::invalid_argument);

  // duplicate keys at/within the boundaries of partitions
  for (const size_t pos : {kRecNum / 2, kRecNum / 4, kRecNum - 1}) {
    auto invalid = entries;
    invalid[pos].first = invalid[pos - 1].first;
    EXPECT_THROW(list.Bulkload(invalid, 2, 1.0, 1.0, 1), std::invalid_argument);
    EXPECT_THROW(list.Bulkload(invalid), std::invalid_argument);
  }
  EXPECT_EQ(CountRecords(list), 0);

  list.Bulkload(entries);
  EXPECT_THROW(list.Bulkload(entries), std::logic_error);
  EXPECT_EQ(CountRecords(list), kRecNum);
}

/*############################################################################*
 * Unit tests for concurrency
 *############################################################################*/

/**
 * @brief A fixture for making threads contend for a few keys.
 *
 */
template <class Payload>
class SkipListConcurrencyFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Types and constants
   *##########################################################################*/

  using Index = SkipListFixLen<uint64_t, Payload>;

  static constexpr size_t kExecNum = 1E5;

  static constexpr uint64_t kKeyNum = 4;

  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    ::dbgroup::thread::IDManager::SetMaxThreadNum(::dbgroup::kMaxThreadCapacity);
    // use tall nodes to increase conflicts at the upper levels
    list_ = typename Index::Builder{}  //
                .SetMaxLevel(8)
                .SetProbability(0.7)
                .SetGCInterval(1)
                .Build();
  }

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  std::unique_ptr<Index> list_{};
};

using Payloads = ::testing::Types<uint32_t, uint64_t>;
TYPED_TEST_SUITE(SkipListConcurrencyFixture, Payloads);

TYPED_TEST(SkipListConcurrencyFixture, OnlyOneThreadInsertsEachKey)
{
  auto& list = *(this->list_);
  constexpr size_t kNum = 1E4;
  std::atomic_size_t count{};
  RunMT([&](const size_t id) {
    size_t inserted = 0;
    for (uint64_t i = 0; i < kNum; ++i) {
      inserted += list.Insert(i, static_cast<TypeParam>(id)) ? 0 : 1;
    }
    count += inserted;
  });
  EXPECT_EQ(count, kNum);
  EXPECT_EQ(CountRecords(list), kNum);
}

TYPED_TEST(SkipListConcurrencyFixture, InsertsAndDeletesOfSameKeysAreConsistent)
{
  auto& list = *(this->list_);
  std::atomic_int64_t sum{};
  std::atomic_int64_t count{};
  RunMT([&](const size_t id) {
    std::mt19937_64 rand{id};
    int64_t diff = 0;
    int64_t num = 0;
    for (size_t i = 0; i < TestFixture::kExecNum; ++i) {
      const uint64_t key = rand() % TestFixture::kKeyNum;
      const auto val = static_cast<TypeParam>(rand() % kRecNum);
      switch (rand() % 4) {
        case 0:
          if (!list.Insert(key, val)) {
            diff += val;
            ++num;
          }
          break;
        case 1: {
          const auto old = list.Upsert(key, val);
          diff += static_cast<int64_t>(val) - static_cast<int64_t>(old.value_or(0));
          num += old ? 0 : 1;
          break;
        }
        case 2:
          if (const auto old = list.Update(key, val); old) {
            diff += static_cast<int64_t>(val) - static_cast<int64_t>(*old);
          }
          break;
        default:
          if (const auto old = list.Delete(key); old) {
            diff -= *old;
            --num;
          }
          break;
      }
    }
    sum += diff;
    count += num;
  });

  // the results of all the operations must be consistent with the final state
  int64_t actual_sum = 0;
  int64_t actual_count = 0;
  for (auto&& iter = list.Scan(); iter; ++iter) {
    actual_sum += iter.GetPayload();
    ++actual_count;
  }
  EXPECT_EQ(actual_sum, sum);
  EXPECT_EQ(actual_count, count);

  // deleted nodes must be unlinked from all the levels
  for (uint64_t key = 0; key < TestFixture::kKeyNum; ++key) {
    list.Delete(key);
  }
  typename TestFixture::Index empty_list{8};
  EXPECT_EQ(list.MemoryUsage(), empty_list.MemoryUsage());
}

TYPED_TEST(SkipListConcurrencyFixture, AdjacentNodesCanBeDeletedConcurrently)
{
  constexpr uint64_t kAdjacentNum = 32;
  auto& list = *(this->list_);
  std::atomic_int64_t count{};
  RunMT([&](const size_t id) {
    std::mt19937_64 rand{id};
    int64_t num = 0;
    for (size_t i = 0; i < TestFixture::kExecNum / kAdjacentNum; ++i) {
      // sweep the same range to make runs of deleted nodes
      const auto is_insert = rand() % 2 == 0;
      for (uint64_t key = 0; key < kAdjacentNum; ++key) {
        if (is_insert) {
          num += list.Insert(key, static_cast<TypeParam>(key)) ? 0 : 1;
        } else {
          num -= list.Delete(key) ? 1 : 0;
        }
      }
    }
    count += num;
  });
  EXPECT_EQ(CountRecords(list), count);

  // deleted nodes must be unlinked without the help of other operations
  for (uint64_t key = 0; key < kAdjacentNum; ++key) {
    list.Delete(key);
  }
  typename TestFixture::Index empty_list{8};
  EXPECT_EQ(list.MemoryUsage(), empty_list.MemoryUsage());

  // released nodes must not be reachable from the upper levels
  for (uint64_t key = 0; key < kAdjacentNum; ++key) {
    EXPECT_FALSE(list.Insert(key, static_cast<TypeParam>(key)));
    EXPECT_EQ(list.Read(key), static_cast<TypeParam>(key));
  }
}

TYPED_TEST(SkipListConcurrencyFixture, StableRecordsAreAlwaysVisible)
{
  // even keys are never deleted while odd keys are repeatedly modified
  auto& list = *(this->list_);
  constexpr uint64_t kNum = 32;
  for (uint64_t key = 0; key < kNum; key += 2) {
    list.Write(key, static_cast<TypeParam>(key));
  }
  RunMT([&](const size_t id) {
    std::mt19937_64 rand{id};
    for (size_t i = 0; i < TestFixture::kExecNum / 4; ++i) {
      const uint64_t key = rand() % kNum;
      if (id % 2 == 0) {
        const auto odd = key | 1UL;
        if (rand() % 2 == 0) {
          list.Write(odd, static_cast<TypeParam>(odd));
        } else {
          list.Delete(odd);
        }
      } else if (id % 4 == 1) {
        const auto even = key & ~1UL;
        ASSERT_EQ(list.Read(even), static_cast<TypeParam>(even));
      } else {
        uint64_t even = 0;
        std::optional<uint64_t> prev{};
        for (auto&& iter = list.Scan(); iter; ++iter) {
          const auto [k, v] = *iter;
          ASSERT_EQ(k, v);
          ASSERT_TRUE(!prev || *prev < k);
          prev = k;
          if (k % 2 == 0) {
            ASSERT_EQ(k, even);
            even += 2;
          }
        }
        ASSERT_EQ(even, kNum);
      }
    }
  });
}

TEST(SkipListMergerTest, ConcurrentWritesWithMergersAreAtomic)
{
  constexpr size_t kExecNum = 1E4;
  ListFixLen list{};
  RunMT([&](const size_t id) {
    for (size_t i = 0; i < kExecNum; ++i) {
      if (id % 2 == 0) {
        list.Write(i % 2, 1, kLen, &Add<uint64_t>);
      } else {
        list.Upsert(i % 2, 1, kLen, &Add<uint64_t>);
      }
    }
  });
  EXPECT_EQ(list.Read(0), kThreadNum * kExecNum / 2);
  EXPECT_EQ(list.Read(1), kThreadNum * kExecNum / 2);
}

}  // namespace skip_list::test
}  // namespace dbgroup::index
