//
// Copyright (C) 2026 Masajiro Iwasaki
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

#include "NGT/defines.h"
#ifdef NGT_FLAT_OBJECT_REPOSITORY
// CMake unconditionally builds this file. When the flat repository is
// disabled, compile nothing so that this file remains portable to the
// platforms without the POSIX mmap such as Windows.
#include "NGT/Common.h"
#include "ObjectRepositoryFlat.h"

#include <cerrno>
#include <cstring>
#include <iostream>

#include <sys/mman.h>

#if defined(__linux__)
#include <unistd.h>
#elif defined(__APPLE__)
#include <sys/sysctl.h>
#include <sys/types.h>
#endif

#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif
#ifndef MAP_NORESERVE
#define MAP_NORESERVE 0
#endif

namespace NGT {

// Returns the physical memory size of the running system.
size_t FlatObjectRepository::getPhysicalMemorySize() {
#if defined(__linux__)
  const long pages    = sysconf(_SC_PHYS_PAGES);
  const long pageSize = sysconf(_SC_PAGESIZE);
  if (pages <= 0 || pageSize <= 0) {
    NGTThrowException("FlatObjectRepository: cannot get the physical memory size of this system.");
  }
  return static_cast<size_t>(pages) * static_cast<size_t>(pageSize);
#elif defined(__APPLE__)
  size_t size   = 0;
  size_t length = sizeof(size);
  if (sysctlbyname("hw.memsize", &size, &length, 0, 0) != 0 || size == 0) {
    NGTThrowException("FlatObjectRepository: cannot get the physical memory size of this system.");
  }
  return size;
#else
  NGTThrowException(
      "FlatObjectRepository: this platform is not supported. Rebuild without NGT_FLAT_OBJECT_REPOSITORY.");
  return 0; // Not reached.
#endif
}

// Reserves the virtual memory region with the physical memory size.
// The pages are committed on demand, therefore the physical memory usage grows
// only for the objects actually stored and extending the repository costs
// almost nothing. When the address space is constrained more tightly than the
// physical memory (RLIMIT_AS, strict overcommit accounting, ...), the first
// reservation fails with ENOMEM and the region size is reduced and retried.
void FlatObjectRepository::openRegion() {
  if (base_ != 0) {
    return;
  }
  if (dataSize_ == 0) {
    NGTThrowException("FlatObjectRepository: the object size is not set yet.");
  }
  const size_t requestedRegionSize = getPhysicalMemorySize();
  // The object data starts at the beginning of the slot on a 64-byte boundary
  // like the legacy aligned allocation did. The object header is placed at the
  // end of the slot. Since the data size is always a multiple of 16 bytes and
  // the stride is a multiple of 64 bytes, every header is 16-byte aligned.
  headerOffset_ = dataSize_;
  stride_       = ((dataSize_ + sizeof(Object) + 63) / 64) * 64;
  // The number of cache lines per slot must be an odd number. If it is a
  // power of two, slots whose IDs differ by a multiple of the cache set count
  // map to the same cache sets and cause conflict misses during the graph
  // search where the lines of many objects are live at the same time.
  if ((stride_ / 64) % 2 == 0) {
    stride_ += 64;
  }
  // The floor keeps the repository usable under the tightest address space
  // limits and also guarantees a positive number of slots for large objects.
  size_t minimumRegionSize = stride_ * 1024;
  if (minimumRegionSize < 64 * 1024 * 1024) {
    minimumRegionSize = 64 * 1024 * 1024;
  }
  size_t regionSize = requestedRegionSize;
  void *region      = MAP_FAILED;
  for (;;) {
    region = mmap(0, regionSize, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
    if (region != MAP_FAILED || errno != ENOMEM || regionSize <= minimumRegionSize) {
      break;
    }
    // The address space is tighter than the physical memory. Reduce the region
    // size and retry so that the repository degrades gracefully instead of
    // failing hard. The reduced capacity is still honest: a process that
    // cannot map the full region could not commit that many objects anyway.
    regionSize = regionSize / 4 * 3;
    if (regionSize < minimumRegionSize) {
      regionSize = minimumRegionSize;
    }
  }
  if (region == MAP_FAILED) {
    std::stringstream msg;
    msg << "FlatObjectRepository: cannot reserve the region. size=" << regionSize << " errno=" << errno << "("
        << strerror(errno) << ")";
    NGTThrowException(msg.str());
  }
  if (regionSize != requestedRegionSize) {
    std::cerr << "FlatObjectRepository: Warning! The address space is smaller than the physical memory. "
                 "The region size is reduced to "
              << regionSize << " bytes. The maximum number of objects is " << regionSize / stride_ << "."
              << std::endl;
  }
  regionSize_ = regionSize;
  capacity_   = regionSize_ / stride_;
#ifdef MADV_HUGEPAGE
  // Advise transparent huge pages. Without this, the region is backed by
  // 4 KiB pages and the random access to the object slots pays a page table
  // walk for every object, which makes the search significantly slower than
  // the legacy heap allocation. The glibc malloc transparently backs the
  // legacy objects with huge pages, therefore the flat repository needs this
  // to keep up. The advice is best effort and no-ops when THP is disabled.
  madvise(region, regionSize_, MADV_HUGEPAGE);
#endif
  base_ = static_cast<uint8_t *>(region);
}

// Unmaps the region. The constructed headers are destroyed first with
// detaching, so that their destructors never free the region memory.
void FlatObjectRepository::closeRegion() {
  if (base_ == 0) {
    return;
  }
  for (size_t i = 0; i < size_; i++) {
    Object *h = getHeader(i);
    h->detach();
    h->~Object();
  }
  if (munmap(base_, regionSize_) != 0) {
    std::cerr << "FlatObjectRepository: Warning! Cannot unmap the region. errno=" << errno << "("
              << strerror(errno) << ")" << std::endl;
  }
  base_         = 0;
  regionSize_   = 0;
  capacity_     = 0;
  stride_       = 0;
  headerOffset_ = 0;
}

// Throws an exception for an empty or out-of-range ID. Kept out of line so
// that the hot path of get() remains small enough to be inlined into the
// graph search loop.
[[gnu::noinline]] [[noreturn]] void FlatObjectRepository::getError(size_t idx) {
  std::stringstream msg;
  msg << "get: Not in-memory or invalid offset of node. idx=" << idx << " size=" << size_;
  NGTThrowException(msg.str());
}

} // namespace NGT
#endif // NGT_FLAT_OBJECT_REPOSITORY
