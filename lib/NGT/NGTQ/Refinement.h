//
// Copyright (C) 2026 Masajiro Iwasaki
// SPDX-License-Identifier: Apache-2.0
//

#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <stdexcept>

// Set to 0 at compile time to retain the original full-refinement path.
#ifndef NGTQG_PARTIAL_REFINEMENT
#define NGTQG_PARTIAL_REFINEMENT 1
#endif

namespace NGTQG {
namespace detail {

inline size_t refinementPrefixSize(size_t k, size_t expandedSize, float rate) {
  if (!std::isfinite(rate) || rate < 0.0f) {
    throw std::invalid_argument("QG refinement rate must be finite and nonnegative.");
  }
  if (expandedSize <= k) {
    return k;
  }
  // Compare before converting to size_t: rates greater than one can move
  // the boundary before rank 1, and must not overflow or wrap unsigned IDs.
  const double refined = std::floor(static_cast<double>(expandedSize - k) * rate);
  return refined >= static_cast<double>(k) ? 0 : k - static_cast<size_t>(refined);
}

// Candidates have already been collected by the search. Partition at the
// approximate-distance boundary, then refine/sort only the suffix. The prefix
// Selects the nearest-approximate prefix with nth_element; only the suffix is
// refined and ranked by exact distance.
// Distances deliberately mix approximate and exact values.
template <typename Results, typename ExactDistance>
void partiallyRefine(Results &results, size_t k, size_t expandedSize, float rate, float radius,
                     ExactDistance exactDistance) {
  const size_t prefixSize = std::min(refinementPrefixSize(k, expandedSize, rate), results.size());
  if (k == 0) {
    results.clear();
    return;
  }
  auto firstRefined = results.begin() + prefixSize;
  if (prefixSize != 0) {
    // Keep the nearest-approximate prefix as a set, without sorting either
    // partition. nth_element provides the boundary membership in linear time.
    if (firstRefined != results.end()) std::nth_element(results.begin(), firstRefined, results.end());
  }
  for (auto it = firstRefined; it != results.end(); ++it) {
    it->distance = exactDistance(it->id, static_cast<size_t>(it - results.begin()));
  }
  std::partial_sort(firstRefined, results.begin() + std::min(k, results.size()), results.end());
  results.resize(std::min(k, results.size()));
  // The concatenated result is not globally sorted by its mixed distances.
  results.erase(
      std::remove_if(results.begin(), results.end(), [radius](const auto &o) { return o.distance > radius; }),
      results.end());
}

} // namespace detail
} // namespace NGTQG
