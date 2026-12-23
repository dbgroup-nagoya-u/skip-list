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
#include "dbgroup/index/skip_list/component/node.hpp"

// C++ standard libraries
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index/skip_list/component/common.hpp"

namespace dbgroup::index::skip_list::component::test
{
/*############################################################################*
 * Global constants and types
 *############################################################################*/

using Node_t = Node<uint64_t, std::less<>>;

constexpr size_t kLevel = 4;

/*############################################################################*
 * Fixture classes
 *############################################################################*/

class NodeFixture : public ::testing::Test
{
 protected:
  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  void
  SetUp() override
  {
    head_ = Node_t::CreateHead(kLevel);
    for (size_t i = 0; i < kNodeNum; ++i) {
      nodes_[i] = Node_t::Create(kLevel, GetKey(i), sizeof(uint64_t));
    }
    for (size_t pos = 0; pos < kLevel; ++pos) {
      head_->StoreNext(pos, nodes_[0]);
      for (size_t i = 1; i < kNodeNum; ++i) {
        nodes_[i - 1]->StoreNext(pos, nodes_[i]);
      }
    }
  }

  void
  TearDown() override
  {
    Node_t::Release(head_);
    for (const auto* node : nodes_) {
      Node_t::Release(node);
    }
  }

  static constexpr auto
  GetKey(              //
      const size_t i)  //
      -> uint64_t
  {
    return 10 * (i + 1);
  }

  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  static constexpr size_t kNodeNum = 3;

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  Node_t* head_{};

  std::array<Node_t*, kNodeNum> nodes_{};
};

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

TEST_F(NodeFixture, CreatedNodesHaveKeysWithoutLinks)
{
  auto* const node = Node_t::Create(kLevel, 1, sizeof(uint64_t));
  EXPECT_EQ(node->GetLevel(), kLevel);
  EXPECT_EQ(node->GetKey(), 1);
  EXPECT_EQ(node->GetKeyLength(), sizeof(uint64_t));
  EXPECT_FALSE(node->LT(1));
  EXPECT_TRUE(node->LT(2));
  EXPECT_FALSE(node->GT(1));
  EXPECT_TRUE(node->GT(0));
  for (size_t pos = 0; pos < kLevel; ++pos) {
    EXPECT_EQ(node->LoadLink(pos), 0);
  }
  Node_t::Release(node);
}

TEST_F(NodeFixture, CASNextFailsWithUnexpectedOrDeletedLinks)
{
  auto* const node = nodes_[0];
  EXPECT_FALSE(node->CASNext(0, nodes_[2], nullptr));
  EXPECT_TRUE(node->CASNext(0, nodes_[1], nodes_[2]));
  EXPECT_EQ(node->GetNext(0), nodes_[2]);

  node->DeleteLinks();
  EXPECT_FALSE(node->CASNext(0, nodes_[2], nodes_[1]));
  EXPECT_EQ(node->GetNext(0), nodes_[2]);
}

TEST_F(NodeFixture, CASRecordFailsWithDeletedRecords)
{
  auto* const node = nodes_[0];
  node->StoreRecord(1);
  uint64_t expected = 1;
  EXPECT_TRUE(node->CASRecord(expected, 2));
  EXPECT_TRUE(node->CASRecord(expected = 2, uint64_t{2} | kDelBit));
  EXPECT_FALSE(node->CASRecord(expected = 2, 3));
  EXPECT_EQ(expected, uint64_t{2} | kDelBit);
}

TEST_F(NodeFixture, OnlyLastOwnerRetiresNodes)
{
  auto* const node = nodes_[0];
  node->AddOwner();
  EXPECT_FALSE(node->RemoveOwner());
  EXPECT_TRUE(node->RemoveOwner());
}

TEST_F(NodeFixture, SearchReturnsFirstNodesInRange)
{
  EXPECT_EQ(head_->Search<kClosed>(0), nodes_[0]);
  EXPECT_EQ(head_->Search<kClosed>(GetKey(0)), nodes_[0]);
  EXPECT_EQ(head_->Search<kOpen>(GetKey(0)), nodes_[1]);
  EXPECT_EQ(head_->Search<kClosed>(GetKey(0) + 1), nodes_[1]);
  EXPECT_EQ(head_->Search<kOpen>(GetKey(2)), nullptr);
}

TEST_F(NodeFixture, SearchSkipsDeletedNodes)
{
  nodes_[0]->DeleteLinks();
  EXPECT_EQ(head_->Search<kClosed>(0), nodes_[1]);
  EXPECT_EQ(head_->Search<kClosed>(GetKey(0)), nodes_[1]);
  EXPECT_EQ(head_->Search<kOpen>(GetKey(1)), nodes_[2]);
}

}  // namespace dbgroup::index::skip_list::component::test
