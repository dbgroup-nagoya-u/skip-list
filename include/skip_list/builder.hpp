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

#ifndef SKIP_LIST_BUILDER_HPP
#define SKIP_LIST_BUILDER_HPP

// local sources
#include "skip_list/skip_list.hpp"

namespace dbgroup::index::skip_list
{
/**
 * @brief A class for creating an index and managing its parameters.
 *
 * @tparam Key A class of stored keys.
 * @tparam Payload A class of stored payloads.
 * @tparam Comp A class for ordering keys.
 */
template <class Key, class Payload, class Comp = std::less<Key>>
class Builder
{
 public:
  /*####################################################################################
   * Type aliases
   *##################################################################################*/

  using SkipList_t = SkipList<Key, Payload, Comp>;

  /*####################################################################################
   * Public constructors and assignment operators
   *##################################################################################*/

  /**
   * @brief Prepare a builder for an index.
   *
   */
  constexpr Builder() = default;

  constexpr Builder(const Builder &) = default;
  constexpr Builder(Builder &&) noexcept = default;

  constexpr Builder &operator=(const Builder &) = default;
  constexpr Builder &operator=(Builder &&) noexcept = default;

  /*####################################################################################
   * Public destructor
   *##################################################################################*/

  ~Builder() = default;

  /*####################################################################################
   * Public utilities
   *##################################################################################*/

  /**
   * @brief Construct an index using the specified parameters.
   *
   * @return The @c std::unique_ptr of an index.
   */
  [[nodiscard]] auto
  Build() const
  {
    return std::make_unique<SkipList_t>(max_level_, p_, gc_interval_, gc_num_);
  }

  /**
   * @brief Set the maxmum level of nodes
   *
   * @param max_level The maxmum level of nodes.
   * @return Oneself.
   */
  void
  SetMaxLevel(const size_t max_level)
  {
    max_level_ = max_level;
  }

  /**
   * @brief Set a probability to determine node heights.
   *
   * @param p The probability to determine node heights.
   * @return Oneself.
   */
  void
  SetProbability(const double p)
  {
    p_ = p;
  }

  /**
   * @brief Set the GC interval.
   *
   * @param gc_interval The GC interval in microseconds.
   * @return Oneself.
   */
  void
  SetGCInterval(const size_t gc_interval)
  {
    gc_interval_ = gc_interval;
  }

  /**
   * @brief Set the number of worker threads for GC.
   *
   * @param gc_thread_num The number of worker threads for GC.
   * @return Oneself.
   */
  void
  SetGCThreadNum(const size_t gc_thread_num)
  {
    gc_num_ = gc_thread_num;
  }

 protected:
  /*####################################################################################
   * Internal member variables
   *##################################################################################*/

  /// @brief The maximum level in this skip list.
  size_t max_level_{kDefaultMaxHeight};

  /// @brief The probability of determining the levels of each node.
  double p_{kDefaultProb};

  /// @brief The garbage collection interval.
  size_t gc_interval_{kDefaultGCTime};

  /// @brief The number of worker threads used for garbage collection.
  size_t gc_num_{kDefaultGCThreadNum};
};

}  // namespace dbgroup::index::skip_list

#endif  // SKIP_LIST_BUILDER_HPP
