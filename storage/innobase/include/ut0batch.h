/*****************************************************************************

Copyright (c) 2026, Percona LLC.

This program is free software; you can redistribute it and/or modify
it under the terms of the GNU General Public License, version 2.0,
as published by the Free Software Foundation.

This program is designed to work with certain software (including
but not limited to OpenSSL) that is licensed under separate terms,
as designated in a particular file or component or in included license
documentation.  The authors of MySQL hereby grant you an additional
permission to link the program and your derivative works with the
separately licensed software that they have either included with
the program or referenced in the documentation.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU General Public License, version 2.0, for more details.

You should have received a copy of the GNU General Public License
along with this program; if not, write to the Free Software
Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

*****************************************************************************/

/** @file include/ut0batch.h
Synchronous delegation of short latch-protected operations. */

#pragma once

#include <atomic>
#include <cstdint>
#include <thread>
#include "scope_guard.h"
#include "sync0rw.h"
#include "ut0mutex.h"
#include "ut0ut.h"

namespace ut {

/** One queue per latch and operation. Only the first submitter in a group
waits for the latch. Other submitters retain their arguments until return.
Apply must be the same operation for every caller, cannot throw or re-enter
this queue, and must not depend on the submitting thread's identity. */
template <typename T>
class Batch {
 public:
  template <typename Apply>
  void run(ib_mutex_t &mutex, T arg, Apply apply, Location loc) {
    run(
        arg, apply, [&] { return mutex.trylock(loc.filename, loc.line) == 0; },
        [&] { mutex_enter_inline(&mutex, loc); }, [&] { mutex.exit(); });
  }

  /** Run under exclusive ownership of the supplied rw-lock. */
  template <typename Apply>
  void run_x(rw_lock_t &latch, T arg, Apply apply, Location loc) {
    run(
        arg, apply, [&] { return rw_lock_x_lock_nowait(&latch, loc); },
        [&] { rw_lock_x_lock_gen(&latch, 0, loc); },
        [&] { rw_lock_x_unlock(&latch); });
  }

  template <typename Apply, typename Try, typename Lock, typename Unlock>
  void run(T arg, Apply apply, Try try_lock, Lock lock,
           Unlock unlock) noexcept {
#ifdef __cpp_lib_atomic_wait
    auto *head = m_pending.load(std::memory_order_relaxed);
    if (head == nullptr && try_lock()) {
      auto guard = create_scope_guard(unlock);
      apply(arg);
      return;
    }

    Request mine{arg};
    do {
      mine.next = head;
    } while (!m_pending.compare_exchange_weak(
        head, &mine, std::memory_order_acq_rel, std::memory_order_relaxed));
    if (head != nullptr) {
      mine.wait();
      return;
    }

    /* Sole consumer. Detach once so arrivals cannot extend this hold. */
    {
      lock();
      auto guard = create_scope_guard(unlock);
      head = m_pending.exchange(nullptr, std::memory_order_acquire);
      for (auto *r = head; r != nullptr; r = r->next) {
        apply(r->arg);
      }
    }

    /* Wakeups can enter the kernel. Keep them outside the latch. The
    first submitter is the tail and must never notify itself. */
    while (head != &mine) {
      auto *next = head->next;
      head->finish();
      head = next;
    }
#else
    /* Older standard libraries have no private wait primitive. */
    lock();
    auto guard = create_scope_guard(unlock);
    apply(arg);
#endif
  }

 private:
#ifdef __cpp_lib_atomic_wait
  struct Request {
    T arg;
    Request *next{};
    enum : int32_t { SPINNING, PARKED, NOTIFYING, DONE };
    std::atomic<int32_t> state{SPINNING};

    void wait() {
      const auto spins = srv_n_spin_wait_rounds;
      for (uint32_t i = 0; i < spins; ++i) {
        if (state.load(std::memory_order_acquire) == DONE) return;
        ut_delay(1);
      }
      int32_t expected = SPINNING;
      if (state.compare_exchange_strong(expected, PARKED)) {
        state.wait(PARKED, std::memory_order_relaxed);
        while (state.load(std::memory_order_acquire) != DONE) {
          std::this_thread::yield();
        }
      } else {
        ut_ad(expected == DONE);
      }
    }

    void finish() {
      int32_t expected = SPINNING;
      if (!state.compare_exchange_strong(expected, DONE,
                                         std::memory_order_release,
                                         std::memory_order_relaxed)) {
        ut_ad(expected == PARKED);
        /* DONE permits immediate stack reuse, including destruction of
        state. Keep it alive until notify_one() itself has returned. */
        state.store(NOTIFYING, std::memory_order_relaxed);
        state.notify_one();
        state.store(DONE, std::memory_order_release);
      }
    }
  };

  std::atomic<Request *> m_pending{nullptr};
#endif
};

}  // namespace ut
