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

// FlatObjectRepository
//
// A flat object repository replacing the pointer array of Repository<Object>.
// Objects are stored in a single mmap-reserved region. The address of an
// object is computed directly from its object ID as base + ID * stride,
// so no pointer array and no per-object heap allocation are needed.
// The region is reserved with the size of the physical memory using
// MAP_NORESERVE, therefore extending the repository costs almost nothing
// and the physical memory is committed only for the pages actually touched.
// The region is process-local and never persisted. Serialization keeps the
// existing file format of Repository<Object>.
//
// Slot layout (stride is a multiple of 64 bytes so that every object data
// starts on a 64-byte boundary as the legacy aligned allocation did):
//
//   slot: [ object data (paddedByteSize) ][ pad ][ Object header (16 bytes) ]
//
// The Object header is a real constructed Object whose vector member points
// to the data at the beginning of its own slot. An empty slot is represented
// by a header whose vector is null, which is the same convention as
// Object::isEmpty() of the legacy implementation.

#pragma once

#include "ObjectSpace.h"

#include <cstring>
#include <functional>
#include <iomanip>
#include <queue>
#include <sstream>

namespace NGT {

class FlatObjectRepository {
 public:
  FlatObjectRepository() {}
  ~FlatObjectRepository() { closeRegion(); }

  // The following members mirror the Repository<Object> API that
  // ObjectRepository and its users rely on.

  void push_back(PersistentObject *obj) {
    ensure();
    if (size_ >= capacity_) {
      rangeError("push_back");
    }
    constructHeader(size_);
    if (obj != 0) {
      adopt(size_, obj);
    }
    size_++;
  }

  void reserve(size_t n) {
    ensure();
    if (n > capacity_) {
      rangeError("reserve");
    }
  }

  size_t size() const { return size_; }

  bool empty() const { return size_ == 0; }

  Object *operator[](size_t idx) { return getWithoutCheck(idx); }

  bool isEmpty(size_t idx) const {
    if (idx >= size_) {
      return true;
    }
    return getHeader(idx)->isEmpty();
  }

  Object *get(size_t idx) {
    if (isEmpty(idx)) {
      getError(idx);
    }
    return getHeader(idx);
  }

  Object *getWithoutCheck(size_t idx) {
    if (idx >= size_) {
      return 0;
    }
    Object *h = getHeader(idx);
    // A removed slot reads as null, matching the legacy Repository<Object>
    // contract that the callers' null checks rely on.
    return h->isEmpty() ? 0 : h;
  }

  void erase(size_t idx) {
    if (isEmpty(idx)) {
      NGTThrowException("erase: Not in-memory or invalid id");
    }
    // The header object is kept alive and only marked empty, so that the
    // slot can be reused by simply attaching it again.
    getHeader(idx)->detach();
  }

  void remove(size_t idx) {
    erase(idx);
#ifdef ADVANCED_USE_REMOVED_LIST
    removedList.push(idx);
#endif
  }

  void put(size_t idx, PersistentObject *obj) {
    ensure();
    if (idx >= size_) {
      extendTo(idx + 1);
    }
    if (!isEmpty(idx)) {
      NGTThrowException("put: Not empty");
    }
    if (obj != 0) {
      adopt(idx, obj);
    }
  }

  void set(size_t idx, PersistentObject *obj) {
    ensure();
    if (idx >= size_) {
      extendTo(idx + 1);
    }
    if (obj != 0) {
      adopt(idx, obj);
    }
  }

  size_t insert(PersistentObject *obj) {
#ifdef ADVANCED_USE_REMOVED_LIST
    if (!removedList.empty()) {
      size_t idx = removedList.top();
      removedList.pop();
      put(idx, obj);
      return idx;
    }
#endif
    push_back(obj);
    return size_ - 1;
  }

  size_t insert(size_t idx, PersistentObject *obj) {
#ifdef ADVANCED_USE_REMOVED_LIST
    removedListRemove(idx);
#endif
    put(idx, obj);
    return idx;
  }

#ifdef ADVANCED_USE_REMOVED_LIST
  size_t count() { return size_ == 0 ? 0 : size_ - removedList.size() - 1; }
#endif

  void deleteAll() {
    for (size_t i = 0; i < size_; i++) {
      Object *h = getHeader(i);
      // detach first so that the destructor never frees the region memory.
      h->detach();
      h->~Object();
    }
    size_ = 0;
#ifdef ADVANCED_USE_REMOVED_LIST
    while (!removedList.empty()) {
      removedList.pop();
    }
#endif
  }

  // Serialization. The file format is identical to Repository<Object>:
  // the number of entries followed by, for each entry, '+' or '-' and the
  // object data. The per-object (de)serialization of BaseObject is reused,
  // therefore the produced and accepted files are byte-for-byte the same
  // as the legacy implementation.

  void serialize(std::ofstream &os, ObjectSpace *objectspace = 0) {
    if (!os.is_open()) {
      NGTThrowException("NGT::Common: Not open the specified stream yet.");
    }
    // The region is reserved only when the repository actually has objects.
    if (size_ > 0) {
      ensure();
    }
    NGT::Serializer::write(os, size_);
    for (size_t idx = 0; idx < size_; idx++) {
      if (isEmpty(idx)) {
        NGT::Serializer::write(os, '-');
      } else {
        NGT::Serializer::write(os, '+');
        getHeader(idx)->serialize(os, objectspace);
      }
    }
  }

  void deserialize(std::ifstream &is, ObjectSpace *objectspace = 0) {
    if (!is.is_open()) {
      NGTThrowException("NGT::Common: Not open the specified stream yet.");
    }
    deleteAll();
    size_t s;
    NGT::Serializer::read(is, s);
    // The region is reserved only when the file actually contains objects, so
    // that an empty repository (e.g., the unused refinement object repository)
    // does not reserve the address space.
    if (s > 0) {
      ensure();
    }
    if (s > capacity_) {
      rangeError("deserialize");
    }
    for (size_t i = 0; i < s; i++) {
      char type;
      NGT::Serializer::read(is, type);
      switch (type) {
      case '-': {
        constructHeader(size_);
        size_++;
#ifdef ADVANCED_USE_REMOVED_LIST
        if (i != 0) {
          removedList.push(i);
        }
#endif
      } break;
      case '+': {
        constructHeader(size_);
        Object *h = getHeader(size_);
        h->attach(getData(size_));
        h->deserialize(is, objectspace);
        size_++;
      } break;
      default: {
        assert(type == '-' || type == '+');
        break;
      }
      }
    }
  }

  void serializeAsText(std::ofstream &os, ObjectSpace *objectspace = 0) {
    if (!os.is_open()) {
      NGTThrowException("NGT::Common: Not open the specified stream yet.");
    }
    // The region is reserved only when the repository actually has objects.
    if (size_ > 0) {
      ensure();
    }
    os.setf(std::ios_base::fmtflags(0), std::ios_base::floatfield);
    os << std::setprecision(8);

    os << size_ << std::endl;
    for (size_t idx = 0; idx < size_; idx++) {
      if (isEmpty(idx)) {
        os << idx << " - " << std::endl;
      } else {
        os << idx << " + ";
        getHeader(idx)->serializeAsText(os, objectspace);
        os << std::endl;
      }
    }
    os << std::fixed;
  }

  void deserializeAsText(std::ifstream &is, ObjectSpace *objectspace = 0) {
    if (!is.is_open()) {
      NGTThrowException("NGT::Common: Not open the specified stream yet.");
    }
    deleteAll();
    size_t s;
    NGT::Serializer::readAsText(is, s);
    // The region is reserved only when the file actually contains objects, so
    // that an empty repository (e.g., the unused refinement object repository)
    // does not reserve the address space.
    if (s > 0) {
      ensure();
    }
    if (s > capacity_) {
      rangeError("deserializeAsText");
    }
    for (size_t i = 0; i < s; i++) {
      size_t idx;
      NGT::Serializer::readAsText(is, idx);
      if (i != idx) {
        std::cerr << "Repository: Error. index of a specified import file is invalid. " << idx << ":" << i
                  << std::endl;
      }
      char type;
      NGT::Serializer::readAsText(is, type);
      switch (type) {
      case '-': {
        constructHeader(size_);
        size_++;
#ifdef ADVANCED_USE_REMOVED_LIST
        if (i != 0) {
          removedList.push(i);
        }
#endif
      } break;
      case '+': {
        constructHeader(size_);
        Object *h = getHeader(size_);
        h->attach(getData(size_));
        h->deserializeAsText(is, objectspace);
        size_++;
      } break;
      default: {
        assert(type == '-' || type == '+');
        break;
      }
      }
    }
  }

  // Flat repository specific members.

  // The padded byte size of an object. Called from ObjectRepository when
  // the object size is fixed. The region is opened lazily on the first use.
  void setFlatDataSize(size_t paddedByteSize) {
    if (base_ != 0 && dataSize_ != paddedByteSize) {
      NGTThrowException("FlatObjectRepository: the object size cannot be changed after opening.");
    }
    dataSize_ = paddedByteSize;
  }

  // Disables the flat repository. Called for object spaces that the flat
  // repository does not support (e.g., sparse object spaces).
  void disableFlat(const std::string &reason) { unavailable_ = reason; }

  // The address of the object header of the specified ID.
  Object *getHeader(size_t idx) const {
    return reinterpret_cast<Object *>(base_ + idx * stride_ + headerOffset_);
  }

  // The address of the object data of the specified ID.
  void *getData(size_t idx) const { return base_ + idx * stride_; }

  size_t getStride() const { return stride_; }
  size_t getCapacity() const { return capacity_; }

 protected:
  // Opens the region lazily. The object size must have been fixed already.
  void ensure() {
    if (base_ != 0) {
      return;
    }
    if (!unavailable_.empty()) {
      std::stringstream msg;
      msg << "FlatObjectRepository: unavailable. " << unavailable_
          << " Rebuild without NGT_FLAT_OBJECT_REPOSITORY.";
      NGTThrowException(msg.str());
    }
    if (dataSize_ == 0) {
      NGTThrowException("FlatObjectRepository: the object size is not set yet.");
    }
    openRegion();
  }

  // Takes over the data of a legacy allocated object into the slot and
  // deletes the temporary object.
  void adopt(size_t idx, PersistentObject *obj) {
    Object *h = getHeader(idx);
    h->attach(getData(idx));
    memcpy(getData(idx), &(*obj)[0], dataSize_);
    delete obj;
  }

  // Constructs an empty Object header for a fresh slot.
  void constructHeader(size_t idx) { new (getHeader(idx)) Object(); }

  void extendTo(size_t newSize) {
    if (newSize > capacity_) {
      rangeError("extend");
    }
    for (size_t i = size_; i < newSize; i++) {
      constructHeader(i);
    }
    size_ = newSize;
  }

#ifdef ADVANCED_USE_REMOVED_LIST
  void removedListRemove(size_t id) {
    if (!removedList.empty()) {
      std::priority_queue<size_t, std::vector<size_t>, std::greater<size_t>> rl = removedList;
      std::priority_queue<size_t, std::vector<size_t>, std::greater<size_t>> newrl;
      while (rl.size() != 0) {
        if (rl.top() == id) {
          rl.pop();
          while (rl.size() != 0) {
            newrl.push(rl.top());
            rl.pop();
          }
          removedList = newrl;
          break;
        }
        if (rl.top() > id) break;
        newrl.push(rl.top());
        rl.pop();
      }
    }
  }
#endif

  // Throws an exception for an empty or out-of-range ID. Kept out of line so
  // that get() stays small enough to be inlined into the search hot path.
  [[gnu::noinline]] [[noreturn]] void getError(size_t idx);

  void rangeError(const char *where) {
    std::stringstream msg;
    msg << "FlatObjectRepository: " << where << ": the region is full. capacity=" << capacity_
        << " The region size is the physical memory size. Reduce the number of objects, or rebuild without "
           "NGT_FLAT_OBJECT_REPOSITORY.";
    NGTThrowException(msg.str());
  }

  // Platform dependent. Defined in ObjectRepositoryFlat.cpp.
  static size_t getPhysicalMemorySize();
  void openRegion();
  void closeRegion();

  uint8_t *base_       = 0;
  size_t regionSize_   = 0;
  size_t capacity_     = 0;
  size_t stride_       = 0;
  size_t headerOffset_ = 0;
  size_t dataSize_     = 0; // the padded byte size of an object
  size_t size_         = 0; // the number of entries including empty ones
  std::string unavailable_;
#ifdef ADVANCED_USE_REMOVED_LIST
  std::priority_queue<size_t, std::vector<size_t>, std::greater<size_t>> removedList;
#endif
};

} // namespace NGT
