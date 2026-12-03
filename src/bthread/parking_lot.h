// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

// bthread - An M:N threading library to make applications more concurrent.

// Date: 2017/07/27 23:07:06

#ifndef BTHREAD_PARKING_LOT_H
#define BTHREAD_PARKING_LOT_H

#include <gflags/gflags.h>
#include "butil/atomicops.h"
#include "bthread/sys_futex.h"

namespace bthread {

DECLARE_bool(parking_lot_no_signal_when_no_waiter);
DECLARE_bool(bthread_worker_poll_mode);
DECLARE_uint32(bthread_worker_idle_spin_us);
DECLARE_int32(bthread_worker_max_spinners);
DECLARE_uint32(bthread_pthread_wait_spin_us);

// Park idle workers (with blockcache-style Doorbell + IdleSpinner polling support).
class BAIDU_CACHELINE_ALIGNMENT ParkingLot {
public:
    class State {
    public:
        State(): val(0) {}
        bool stopped() const { return val & 1; }
        bool operator==(const State& rhs) const { return val == rhs.val; }
        bool operator!=(const State& rhs) const { return val != rhs.val; }
    private:
    friend class ParkingLot;
        State(int val) : val(val) {}
        int val;
    };

    ParkingLot()
        : _pending_signal(0), _waiter_num(0), _spinner_num(0)
        , _no_signal_when_no_waiter(FLAGS_parking_lot_no_signal_when_no_waiter) {}

    // Wake up at most `num_task' workers.
    // Returns #workers woken up (or claimed by active spinners).
    int signal(int num_task) {
        _pending_signal.fetch_add((num_task << 1), butil::memory_order_seq_cst);
        const int spinners = _spinner_num.load(butil::memory_order_seq_cst);
        if (spinners > 0) {
            return spinners < num_task ? spinners : num_task;
        }
        if ((_no_signal_when_no_waiter || FLAGS_bthread_worker_poll_mode ||
             FLAGS_bthread_worker_idle_spin_us > 0) &&
            _waiter_num.load(butil::memory_order_seq_cst) == 0) {
            return 0;
        }
        return futex_wake_private(&_pending_signal, num_task);
    }

    // Wake up at most `num_task' spinning workers without futex_wake.
    // Returns #spinners woken (> 0), or 0 if no spinner was active on this lot.
    int try_signal_spinner(int num_task) {
        if (_spinner_num.load(butil::memory_order_acquire) <= 0) {
            return 0;
        }
        _pending_signal.fetch_add((num_task << 1), butil::memory_order_seq_cst);
        const int spinners = _spinner_num.load(butil::memory_order_seq_cst);
        if (spinners > 0) {
            return spinners < num_task ? spinners : num_task;
        }
        return 0;
    }

    // Get a state for later wait().
    State get_state() {
        return _pending_signal.load(butil::memory_order_acquire);
    }

    void begin_spin() {
        _spinner_num.fetch_add(1, butil::memory_order_seq_cst);
    }

    void end_spin() {
        _spinner_num.fetch_sub(1, butil::memory_order_seq_cst);
    }

    // Atomically arm _waiter_num BEFORE disarming _spinner_num and re-checking
    // _pending_signal (Dekker/Doorbell handshake), so a concurrent signal()
    // either sees _spinner_num > 0 (and we catch its _pending_signal update)
    // or sees _waiter_num > 0 (and calls futex_wake_private).
    void end_spin_and_wait(const State& expected_state) {
        _waiter_num.fetch_add(1, butil::memory_order_seq_cst);
        _spinner_num.fetch_sub(1, butil::memory_order_seq_cst);
        if (get_state().val == expected_state.val) {
            futex_wait_private(&_pending_signal, expected_state.val, nullptr);
        }
        _waiter_num.fetch_sub(1, butil::memory_order_seq_cst);
    }

    // Wait for tasks.
    // If the `expected_state' does not match, wait() may finish directly.
    void wait(const State& expected_state) {
        if (get_state().val != expected_state.val) {
            // Fast path, no need to futex_wait.
            return;
        }
        const bool track_waiters = _no_signal_when_no_waiter ||
                                   FLAGS_bthread_worker_poll_mode ||
                                   FLAGS_bthread_worker_idle_spin_us > 0;
        if (track_waiters) {
            _waiter_num.fetch_add(1, butil::memory_order_seq_cst);
            if (get_state().val != expected_state.val) {
                _waiter_num.fetch_sub(1, butil::memory_order_seq_cst);
                return;
            }
        }
        futex_wait_private(&_pending_signal, expected_state.val, nullptr);
        if (track_waiters) {
            _waiter_num.fetch_sub(1, butil::memory_order_seq_cst);
        }
    }

    // Wakeup suspended wait() and make them unwaitable ever. 
    void stop() {
        _pending_signal.fetch_or(1, butil::memory_order_seq_cst);
        futex_wake_private(&_pending_signal, 10000);
    }

private:
    // higher 31 bits for signalling, LSB for stopping.
    butil::atomic<int> _pending_signal;
    butil::atomic<int> _waiter_num;
    butil::atomic<int> _spinner_num;
    // Whether to signal when there is no waiter.
    // In busy worker scenarios, signal overhead
    // can be reduced.
    bool _no_signal_when_no_waiter;
};

}  // namespace bthread

#endif  // BTHREAD_PARKING_LOT_H
