// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `pkg/server/internal/dump/dump_test.go`.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;

use tidb_datatype::{CoreTime, Time, TimeType};
use tidb_server_internal_dump::{append_length_encoded_int, binary_date_time, binary_time};

fn date_time(core: CoreTime, kind: TimeType) -> Vec<u8> {
    let mut data = Vec::new();
    binary_date_time(&mut data, Time::new(core, kind, 6).expect("time"));
    data
}

fn time(nanoseconds: i64) -> Vec<u8> {
    let mut data = Vec::new();
    binary_time(&mut data, nanoseconds);
    data
}

/// Go `TestDumpBinaryTime`.
#[test]
fn test_dump_binary_time() {
    use TimeType::{Date, DateTime, Timestamp};
    let at = CoreTime::from_date;
    for kind in [Timestamp, DateTime, Date] {
        assert_eq!(date_time(CoreTime::default(), kind), [0]);
    }
    assert_eq!(
        date_time(at(1991, 5, 1, 1, 1, 1, 100_001), Timestamp),
        [11, 199, 7, 5, 1, 1, 1, 1, 161, 134, 1, 0]
    );
    assert_eq!(
        date_time(at(1993, 7, 13, 1, 1, 1, 0), DateTime),
        [7, 201, 7, 7, 13, 1, 1, 1]
    );
    assert_eq!(date_time(at(1992, 6, 1, 0, 0, 0, 0), Date), [4, 200, 7, 6, 1]);
    // Midnight has no time part, and neither has a DATE.
    assert_eq!(date_time(at(2017, 1, 5, 0, 0, 0, 0), DateTime), [4, 225, 7, 1, 5]);
    assert_eq!(
        date_time(at(2020, 6, 15, 10, 20, 30, 123_456), Date),
        [4, 228, 7, 6, 15]
    );

    assert_eq!(time(0), [0]);
    assert_eq!(time(-1), [12, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(
        time(1 + 86_400 * 1_000 * 1_000),
        [12, 0, 0, 0, 0, 0, 0, 1, 26, 128, 26, 6, 0]
    );
    // Whole seconds have no microseconds.
    assert_eq!(time(2 * 1_000_000_000), [8, 0, 0, 0, 0, 0, 0, 0, 2]);
    // The smallest int64 is its own negative in Go.
    assert_eq!(time(i64::MIN), [12, 1, 1, 0, 0, 0, 233, 209, 240, 9, 245, 242, 255]);
}

/// Go `TestDumpLengthEncodedInt`, and the bounds of each form.
#[test]
fn test_dump_length_encoded_int() {
    let cases = [
        (0, vec![0x00]),
        (250, vec![0xfa]),
        (251, vec![0xfc, 0xfb, 0x00]),
        (513, vec![0xfc, 0x01, 0x02]),
        (0xffff, vec![0xfc, 0xff, 0xff]),
        (0x1_0000, vec![0xfd, 0x00, 0x00, 0x01]),
        (197_121, vec![0xfd, 0x01, 0x02, 0x03]),
        (0xff_ffff, vec![0xfd, 0xff, 0xff, 0xff]),
        (
            0x0100_0000,
            vec![0xfe, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00],
        ),
        (
            578_437_695_752_307_201,
            vec![0xfe, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08],
        ),
        (
            u64::MAX,
            vec![0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        ),
    ];
    for (value, expected) in cases {
        let mut got = vec![0xaa];
        append_length_encoded_int(&mut got, value);
        assert_eq!(&got[..1], &[0xaa], "the caller's prefix is preserved");
        assert_eq!(&got[1..], expected);
    }
}
