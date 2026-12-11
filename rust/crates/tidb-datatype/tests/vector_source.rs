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

//! Source-backed boundary tests for Go `pkg/types/vector.go`.

use std::cmp::Ordering;

use tidb_datatype::{
    check_vector_dim_valid, deserialize_vector_float32, peek_vector_float32, VectorFloat32,
    VectorFloat32Ref, MAX_VECTOR_DIMENSION,
};

fn vector_text(dimensions: usize) -> String {
    if dimensions == 0 {
        return "[]".to_owned();
    }
    format!("[{}0]", "0,".repeat(dimensions - 1))
}

fn wire(bits: &[u32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(4 + bits.len() * 4);
    bytes.extend_from_slice(&(bits.len() as u32).to_le_bytes());
    for value in bits {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

#[test]
fn vector_constructor_and_dimension_rules_match_source() {
    assert_eq!(
        check_vector_dim_valid(-1).unwrap_err().to_string(),
        "dimensions for type vector must be at least 0"
    );
    assert!(check_vector_dim_valid(0).is_ok());
    assert!(check_vector_dim_valid(MAX_VECTOR_DIMENSION as isize).is_ok());
    let dimension = MAX_VECTOR_DIMENSION + 1;
    assert_eq!(
        check_vector_dim_valid(dimension as isize)
            .unwrap_err()
            .to_string(),
        "vector cannot have more than 16383 dimensions"
    );
    let vector = VectorFloat32::create(vec![0.0; dimension]).unwrap();
    assert_eq!(vector.len(), dimension);

    for (value, message) in [
        (f32::NAN, "NaN not allowed in vector"),
        (f32::INFINITY, "infinite value not allowed in vector"),
        (f32::NEG_INFINITY, "infinite value not allowed in vector"),
    ] {
        assert_eq!(
            VectorFloat32::create(vec![value]).unwrap_err().to_string(),
            message
        );
    }
    assert!(std::panic::catch_unwind(|| VectorFloat32::must_create(vec![f32::NAN])).is_err());
    assert_eq!(
        VectorFloat32::must_create(vec![1.0, 2.0]).elements(),
        [1.0, 2.0]
    );

    let mut source = vec![1.0, 2.0];
    let copied = VectorFloat32::create(source.as_slice()).unwrap();
    source[0] = 9.0;
    assert_eq!(copied.elements(), [1.0, 2.0]);

    let mut initialized = VectorFloat32::init(2);
    assert_eq!(initialized.elements(), [0.0, 0.0]);
    initialized.elements_mut().copy_from_slice(&[1.1, 2.2]);
    assert_eq!(initialized.len(), 2);
    assert!(initialized.check_dims_fit_column(None).is_ok());
    assert!(initialized.check_dims_fit_column(Some(2)).is_ok());
    for expected in [0, 3] {
        assert_eq!(
            initialized
                .check_dims_fit_column(Some(expected))
                .unwrap_err()
                .to_string(),
            format!("vector has 2 dimensions, does not fit VECTOR({expected})")
        );
    }
}

#[test]
fn vector_text_parse_and_format_rules_match_source() {
    for text in [
        "abc",
        "null",
        "  null\t",
        "NULL",
        "\"json_str\"",
        "123",
        "[123",
        "123]",
        "[123,]",
        "[NaN]",
        "[Infinity]",
        "[-Infinity]",
        "[null]",
        "[true]",
        "[\"1\"]",
        "[[1]]",
        "[1,2,3]extra",
        "[1,2,3,4.4]ddddddddddddfasfa",
        "[1] null",
    ] {
        assert_eq!(
            VectorFloat32::parse(text).unwrap_err().to_string(),
            format!("Invalid vector text: {text}")
        );
    }

    let empty = VectorFloat32::parse("[]").unwrap();
    assert!(empty.is_zero_value());
    assert_eq!(empty.to_string(), "[]");
    assert_eq!(empty.compare(&VectorFloat32::default()), Ordering::Equal);
    assert_eq!(VectorFloat32::default().compare(&empty), Ordering::Equal);
    let ordinary = VectorFloat32::parse("[1.1, 2.2, 3.3]   ").unwrap();
    assert_eq!(ordinary.elements(), [1.1, 2.2, 3.3]);
    assert_eq!(ordinary.len(), 3);
    assert!(!ordinary.is_zero_value());
    assert_eq!(ordinary.compare(&empty), Ordering::Greater);
    assert_eq!(empty.compare(&ordinary), Ordering::Less);
    assert_eq!(ordinary.to_string(), "[1.1,2.2,3.3]");

    let maximum = VectorFloat32::parse("[3.4028234663852886e38]").unwrap();
    assert_eq!(maximum.elements(), [f32::MAX]);

    assert_eq!(
        VectorFloat32::parse("[3.402823466385289e38]")
            .unwrap_err()
            .to_string(),
        "value 3.402823466385289e+38 out of range for float32"
    );

    for text in ["[1e9999]", "[-1e9999]"] {
        assert_eq!(
            VectorFloat32::parse(text).unwrap_err().to_string(),
            format!("Invalid vector text: {text}")
        );
    }
    assert_eq!(VectorFloat32::parse("[1e-9999]").unwrap().elements(), [0.0]);

    let signed_and_extreme = VectorFloat32::parse("[-0,0,1e-45,3.4028234663852886e38]").unwrap();
    assert_eq!(
        signed_and_extreme.elements()[0].to_bits(),
        (-0.0_f32).to_bits()
    );
    assert_eq!(
        signed_and_extreme.elements()[1].to_bits(),
        0.0_f32.to_bits()
    );
    assert_eq!(signed_and_extreme.elements()[2].to_bits(), 1);
    assert_eq!(signed_and_extreme.elements()[3], f32::MAX);
    assert_eq!(
        signed_and_extreme.to_string(),
        "[-0,0,0.000000000000000000000000000000000000000000001,340282350000000000000000000000000000000]"
    );

    assert_eq!(
        VectorFloat32::parse("[-1e39, 1e39]")
            .unwrap_err()
            .to_string(),
        "value -1e+39 out of range for float32"
    );
    assert_eq!(
        VectorFloat32::parse(&vector_text(MAX_VECTOR_DIMENSION))
            .unwrap()
            .len(),
        MAX_VECTOR_DIMENSION
    );
    assert_eq!(
        VectorFloat32::parse(&vector_text(MAX_VECTOR_DIMENSION + 1))
            .unwrap_err()
            .to_string(),
        "vector cannot have more than 16383 dimensions"
    );

    let mut formatted = VectorFloat32::init(11);
    formatted.elements_mut().copy_from_slice(&[
        -0.0,
        0.0,
        f32::from_bits(1),
        -f32::from_bits(1),
        1e-5,
        1e-4,
        1.1,
        12.34,
        1e20,
        f32::MAX,
        -f32::MAX,
    ]);
    assert_eq!(
        formatted.to_string(),
        "[-0,0,0.000000000000000000000000000000000000000000001,-0.000000000000000000000000000000000000000000001,0.00001,0.0001,1.1,12.34,100000000000000000000,340282350000000000000000000000000000000,-340282350000000000000000000000000000000]"
    );
    assert_eq!(
        formatted.truncated_string(),
        "[-0,0,1.4e-45,-1.4e-45,1e-05,(6 more)...]"
    );
    for (dimension, expected) in [
        (0, "[]"),
        (1, "[1.2]"),
        (5, "[1.2,2.2,3.2,4.2,5.2]"),
        (6, "[1.2,2.2,3.2,4.2,5.2,(1 more)...]"),
    ] {
        let mut value = VectorFloat32::init(dimension);
        for (index, element) in value.elements_mut().iter_mut().enumerate() {
            *element = (index + 1) as f32 + 0.25;
        }
        assert_eq!(value.truncated_string(), expected);
    }
}

#[test]
fn vector_text_number_tokens_and_error_order_match_go() {
    let vector = VectorFloat32::parse("[+1,-+1,+.5,-0,-1e-500]").unwrap();
    assert_eq!(
        vector
            .elements()
            .iter()
            .map(|value| value.to_bits())
            .collect::<Vec<_>>(),
        [1.0_f32, -1.0, 0.5, -0.0, -0.0].map(f32::to_bits),
    );
    for text in ["[1e39,]", "[1e39]suffix", "[1e39,2"] {
        assert_eq!(
            VectorFloat32::parse(text).unwrap_err().to_string(),
            "value 1e+39 out of range for float32",
        );
    }
    for text in ["[1e39", "[false,1e39]", "[01]", "[1.]", "[1]\u{a0}"] {
        assert_eq!(
            VectorFloat32::parse(text).unwrap_err().to_string(),
            format!("Invalid vector text: {text}"),
        );
    }
    assert_eq!(VectorFloat32::parse("[1]\x0b").unwrap().elements(), [1.0]);
}

#[test]
fn vector_text_formats_halfway_values_and_nonfinite_values_like_go() {
    let rounded = VectorFloat32::parse("[-181168.625,447746.625]").unwrap();
    assert_eq!(rounded.to_string(), "[-181168.62,447746.62]");

    let mut nonfinite = VectorFloat32::init(3);
    nonfinite
        .elements_mut()
        .copy_from_slice(&[f32::INFINITY, f32::NEG_INFINITY, f32::NAN]);
    assert_eq!(nonfinite.to_string(), "[+Inf,-Inf,NaN]");
}

#[test]
fn vector_wire_format_and_decode_rules_match_source() {
    let mut vector = VectorFloat32::init(2);
    vector.elements_mut().copy_from_slice(&[1.1, 2.2]);
    assert_eq!(
        vector.serialize(),
        [2, 0, 0, 0, 0xcd, 0xcc, 0x8c, 0x3f, 0xcd, 0xcc, 0x0c, 0x40]
    );
    let mut prefixed = vec![9, 8, 7];
    vector.serialize_to(&mut prefixed);
    assert_eq!(
        prefixed,
        [9, 8, 7, 2, 0, 0, 0, 0xcd, 0xcc, 0x8c, 0x3f, 0xcd, 0xcc, 0x0c, 0x40]
    );
    assert_eq!(vector.serialized_size(), 12);

    for bytes in [&[][..], &[0xf1, 0xfc][..]] {
        assert_eq!(
            peek_vector_float32(bytes).unwrap_err().to_string(),
            format!("bad VectorFloat32 value header (len={})", bytes.len())
        );
        assert!(deserialize_vector_float32(bytes).is_err());
    }
    assert_eq!(
        peek_vector_float32(&[1, 0, 0, 0]).unwrap_err().to_string(),
        "bad VectorFloat32 value (len=4, expected=8)"
    );

    // Go TestVectorSerialize uses three elements, independently of the two-element wire layout.
    let vector = VectorFloat32::parse("[1.1, 2.2, 3.3]").unwrap();
    let mut serialized = vector.serialize();
    serialized.extend_from_slice(&[1, 2, 3, 4]);
    assert_eq!(peek_vector_float32(&serialized).unwrap(), 16);
    let (round_trip, remaining) = deserialize_vector_float32(&serialized).unwrap();
    assert_eq!(round_trip, vector);
    assert_eq!(remaining, [1, 2, 3, 4]);

    let bits = [0x8000_0000, 0x0000_0001, 0x7f80_1234, 0xff80_0000];
    let encoded = wire(&bits);
    let mut unaligned = vec![42];
    unaligned.extend_from_slice(&encoded);
    unaligned.extend_from_slice(b"tail");
    let (decoded, remaining) = deserialize_vector_float32(&unaligned[1..]).unwrap();
    assert_eq!(remaining, b"tail");
    assert!(decoded
        .elements()
        .iter()
        .map(|value| value.to_bits())
        .eq(bits));
    let view = VectorFloat32Ref::from_encoded(&unaligned[1..]).unwrap();
    assert!(view.l2_norm().is_nan());
    assert!(VectorFloat32Ref::from_encoded(&unaligned[1..encoded.len()]).is_err());
    let mut prefixed = vec![42];
    decoded.serialize_to(&mut prefixed);
    assert_eq!(prefixed, unaligned[..1 + encoded.len()]);
    let mut changed = decoded.clone();
    changed.elements_mut()[0] = 5.0;
    assert_eq!(changed.elements()[0], 5.0);
    assert_eq!(decoded.serialize(), encoded);

    let large_wire = wire(&vec![0; MAX_VECTOR_DIMENSION + 1]);
    let (large, remaining) = deserialize_vector_float32(&large_wire).unwrap();
    assert_eq!(large.len(), MAX_VECTOR_DIMENSION + 1);
    assert!(remaining.is_empty());

    for bits in [0x7fc0_0000, 0x7f80_0000, 0xff80_0000] {
        let bytes = wire(&[bits]);
        let (decoded, remaining) = deserialize_vector_float32(&bytes).unwrap();
        assert_eq!(decoded.elements()[0].to_bits(), bits);
        assert!(remaining.is_empty());
    }

    let bytes = wire(&[f32::NAN.to_bits()]);
    let (nan, _) = deserialize_vector_float32(&bytes).unwrap();
    let zero = VectorFloat32::init(1);
    assert_eq!(nan.compare(&zero), Ordering::Equal);
    assert_eq!(zero.compare(&nan), Ordering::Equal);
    assert_eq!(nan.compare(&nan), Ordering::Equal);

    // Go TestVectorDeserializeOverflow: reject uint32 byte-size overflow in both APIs.
    for header in [0x4000_0000_u32, 0xffff_ffff] {
        assert!(deserialize_vector_float32(&header.to_le_bytes()).is_err());
        assert_eq!(
            peek_vector_float32(&header.to_le_bytes())
                .unwrap_err()
                .to_string(),
            "bad VectorFloat32 value size overflow"
        );
    }
}

#[test]
fn vector_clone_zero_and_memory_rules_match_source() {
    let zero = VectorFloat32::default();
    assert!(zero.is_zero_value());
    assert!(zero.is_empty());
    assert!(zero.elements().is_empty());
    assert_eq!(zero.serialize(), [0, 0, 0, 0]);
    assert_eq!(zero.serialized_size(), 4);
    assert_eq!(zero.to_string(), "[]");
    assert_eq!(zero.compare(&zero), Ordering::Equal);
    let mut prefixed = vec![1, 2, 3];
    zero.serialize_to(&mut prefixed);
    assert_eq!(prefixed, [1, 2, 3, 0, 0, 0, 0]);
    let serialized = zero.serialize();
    let (round_trip, remaining) = deserialize_vector_float32(&serialized).unwrap();
    assert!(remaining.is_empty());
    assert!(round_trip.is_zero_value());
    assert_eq!(round_trip.len(), 0);
    assert_eq!(round_trip.to_string(), "[]");
    assert_eq!(round_trip.compare(&zero), Ordering::Equal);
    assert_eq!(zero.compare(&round_trip), Ordering::Equal);

    let mut original = VectorFloat32::must_create(vec![1.0, 2.0]);
    assert!(!original.is_zero_value());
    let mut cloned = original.clone();
    cloned.elements_mut()[0] = 9.0;
    assert_eq!(original.elements(), [1.0, 2.0]);
    assert_eq!(cloned.elements(), [9.0, 2.0]);
    original.elements_mut()[1] = 7.0;
    assert_eq!(cloned.elements(), [9.0, 2.0]);

    // Go's EstimatedMemUsage charges the slice header and the wire bytes.
    assert_eq!(
        original.estimated_mem_usage(),
        3 * std::mem::size_of::<usize>() + original.serialized_size()
    );
    if std::mem::size_of::<usize>() == 8 {
        assert_eq!(original.estimated_mem_usage(), 36);
    }
}

#[test]
fn test_vector_datum() {
    let datum = tidb_datatype::Datum::new_vector_float32(VectorFloat32::default());
    let tidb_datatype::Datum::VectorFloat32(vector) = datum else {
        panic!("expected vector datum")
    };
    assert_eq!(vector.len(), 0);
    assert_eq!(vector.to_string(), "[]");
    assert!(vector.is_zero_value());
    assert_eq!(vector.compare(&VectorFloat32::default()), Ordering::Equal);
    assert_eq!(VectorFloat32::default().compare(&vector), Ordering::Equal);
}

#[test]
fn test_vector_compare() {
    let parsed = VectorFloat32::parse("[1.1, 2.2, 3.3]").unwrap();
    let other = VectorFloat32::parse("[-1.1, 4.2]").unwrap();
    assert_eq!(parsed.compare(&other), Ordering::Greater);
    assert_eq!(other.compare(&parsed), Ordering::Less);
    let other = VectorFloat32::parse("[1.1, 4.2]").unwrap();
    assert_eq!(parsed.compare(&other), Ordering::Less);
    assert_eq!(other.compare(&parsed), Ordering::Greater);
}

#[test]
fn vector_functions_cover_source_precision_errors_and_edge_cases() {
    let left = VectorFloat32::must_create(vec![1.0, 2.0, 3.0]);
    let right = VectorFloat32::must_create(vec![4.0, 5.0, 6.0]);
    assert_eq!(left.l2_squared_distance(&right).unwrap(), 27.0);
    assert_eq!(left.l2_distance(&right).unwrap(), 27_f64.sqrt());
    assert_eq!(left.inner_product(&right).unwrap(), 32.0);
    assert_eq!(left.negative_inner_product(&right).unwrap(), -32.0);
    assert_eq!(left.l1_distance(&right).unwrap(), 9.0);
    assert_eq!(left.add(&right).unwrap().elements(), [5.0, 7.0, 9.0]);
    assert_eq!(right.sub(&left).unwrap().elements(), [3.0, 3.0, 3.0]);
    assert_eq!(left.mul(&right).unwrap().elements(), [4.0, 10.0, 18.0]);
    assert!(left.add(&VectorFloat32::must_create(vec![1.0])).is_err());
    assert!(VectorFloat32::must_create(vec![f32::MAX])
        .add(&VectorFloat32::must_create(vec![f32::MAX]))
        .is_err());
    assert!(VectorFloat32::default()
        .cosine_distance(&VectorFloat32::default())
        .unwrap()
        .is_nan());
}

#[cfg(target_arch = "aarch64")]
#[test]
fn vector_distance_rounding_matches_go_arm64() {
    let left = VectorFloat32::must_create(
        [0xbf0c_255f, 0xbf8f_e21a, 0x3f9b_184b, 0x3f22_91c0].map(f32::from_bits),
    );
    let right = VectorFloat32::must_create(
        [0xbf4f_7a25, 0xbdc8_c8c9, 0x3f1d_47f3, 0xbfa5_a5a6].map(f32::from_bits),
    );
    // Go 1.27.4 arm64 results for the exact four-element inputs above.
    assert_eq!(
        left.l2_squared_distance(&right).unwrap().to_bits(),
        0x4014_cd29_6000_0000
    );
    assert_eq!(
        left.inner_product(&right).unwrap().to_bits(),
        0x3fde_7f0a_8000_0000
    );
    assert_eq!(
        left.cosine_distance(&right).unwrap().to_bits(),
        0x3feb_0293_ce85_0ded
    );
}
