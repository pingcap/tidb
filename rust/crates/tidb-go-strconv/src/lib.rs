// Copyright 2013 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license.

//! Go `strconv.IsPrint` and `strconv.Quote` (`strconv/isprint.go`,
//! `strconv/quote.go`), the tables ported from Go 1.27.4. Keeping the
//! generated ranges source-faithful avoids host-language Unicode
//! classification differences in `%q` compatibility formatting.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

mod float;
pub use float::{append_float, format_float, parse_float64, ParseFloatError};
mod unquote;
pub use unquote::{decode_rune, unquote, unquote_char, unquote_view, SyntaxError};

const IS_PRINT16: &[u16] = &[
    0x0020, 0x007e, 0x00a1, 0x0377, 0x037a, 0x037f, 0x0384, 0x0556, 0x0559, 0x058a, 0x058d, 0x05c7,
    0x05d0, 0x05ea, 0x05ef, 0x05f4, 0x0606, 0x070d, 0x0710, 0x074a, 0x074d, 0x07b1, 0x07c0, 0x07fa,
    0x07fd, 0x082d, 0x0830, 0x085b, 0x085e, 0x086a, 0x0870, 0x088f, 0x0897, 0x098c, 0x098f, 0x0990,
    0x0993, 0x09b2, 0x09b6, 0x09b9, 0x09bc, 0x09c4, 0x09c7, 0x09c8, 0x09cb, 0x09ce, 0x09d7, 0x09d7,
    0x09dc, 0x09e3, 0x09e6, 0x09fe, 0x0a01, 0x0a0a, 0x0a0f, 0x0a10, 0x0a13, 0x0a39, 0x0a3c, 0x0a42,
    0x0a47, 0x0a48, 0x0a4b, 0x0a4d, 0x0a51, 0x0a51, 0x0a59, 0x0a5e, 0x0a66, 0x0a76, 0x0a81, 0x0ab9,
    0x0abc, 0x0acd, 0x0ad0, 0x0ad0, 0x0ae0, 0x0ae3, 0x0ae6, 0x0af1, 0x0af9, 0x0b0c, 0x0b0f, 0x0b10,
    0x0b13, 0x0b39, 0x0b3c, 0x0b44, 0x0b47, 0x0b48, 0x0b4b, 0x0b4d, 0x0b55, 0x0b57, 0x0b5c, 0x0b63,
    0x0b66, 0x0b77, 0x0b82, 0x0b8a, 0x0b8e, 0x0b95, 0x0b99, 0x0b9f, 0x0ba3, 0x0ba4, 0x0ba8, 0x0baa,
    0x0bae, 0x0bb9, 0x0bbe, 0x0bc2, 0x0bc6, 0x0bcd, 0x0bd0, 0x0bd0, 0x0bd7, 0x0bd7, 0x0be6, 0x0bfa,
    0x0c00, 0x0c39, 0x0c3c, 0x0c4d, 0x0c55, 0x0c5d, 0x0c60, 0x0c63, 0x0c66, 0x0c6f, 0x0c77, 0x0cb9,
    0x0cbc, 0x0ccd, 0x0cd5, 0x0cd6, 0x0cdc, 0x0ce3, 0x0ce6, 0x0cf3, 0x0d00, 0x0d4f, 0x0d54, 0x0d63,
    0x0d66, 0x0d96, 0x0d9a, 0x0dbd, 0x0dc0, 0x0dc6, 0x0dca, 0x0dca, 0x0dcf, 0x0ddf, 0x0de6, 0x0def,
    0x0df2, 0x0df4, 0x0e01, 0x0e3a, 0x0e3f, 0x0e5b, 0x0e81, 0x0ebd, 0x0ec0, 0x0ed9, 0x0edc, 0x0edf,
    0x0f00, 0x0f6c, 0x0f71, 0x0fda, 0x1000, 0x10c7, 0x10cd, 0x10cd, 0x10d0, 0x124d, 0x1250, 0x125d,
    0x1260, 0x128d, 0x1290, 0x12b5, 0x12b8, 0x12c5, 0x12c8, 0x1315, 0x1318, 0x135a, 0x135d, 0x137c,
    0x1380, 0x1399, 0x13a0, 0x13f5, 0x13f8, 0x13fd, 0x1400, 0x169c, 0x16a0, 0x16f8, 0x1700, 0x1715,
    0x171f, 0x1736, 0x1740, 0x1753, 0x1760, 0x1773, 0x1780, 0x17dd, 0x17e0, 0x17e9, 0x17f0, 0x17f9,
    0x1800, 0x1819, 0x1820, 0x1878, 0x1880, 0x18aa, 0x18b0, 0x18f5, 0x1900, 0x192b, 0x1930, 0x193b,
    0x1940, 0x1940, 0x1944, 0x196d, 0x1970, 0x1974, 0x1980, 0x19ab, 0x19b0, 0x19c9, 0x19d0, 0x19da,
    0x19de, 0x1a1b, 0x1a1e, 0x1a7c, 0x1a7f, 0x1a89, 0x1a90, 0x1a99, 0x1aa0, 0x1aad, 0x1ab0, 0x1add,
    0x1ae0, 0x1aeb, 0x1b00, 0x1bf3, 0x1bfc, 0x1c37, 0x1c3b, 0x1c49, 0x1c4d, 0x1c8a, 0x1c90, 0x1cba,
    0x1cbd, 0x1cc7, 0x1cd0, 0x1cfa, 0x1d00, 0x1f15, 0x1f18, 0x1f1d, 0x1f20, 0x1f45, 0x1f48, 0x1f4d,
    0x1f50, 0x1f7d, 0x1f80, 0x1fd3, 0x1fd6, 0x1fef, 0x1ff2, 0x1ffe, 0x2010, 0x2027, 0x2030, 0x205e,
    0x2070, 0x2071, 0x2074, 0x209c, 0x20a0, 0x20c1, 0x20d0, 0x20f0, 0x2100, 0x218b, 0x2190, 0x2429,
    0x2440, 0x244a, 0x2460, 0x2b73, 0x2b76, 0x2cf3, 0x2cf9, 0x2d27, 0x2d2d, 0x2d2d, 0x2d30, 0x2d67,
    0x2d6f, 0x2d70, 0x2d7f, 0x2d96, 0x2da0, 0x2e5d, 0x2e80, 0x2ef3, 0x2f00, 0x2fd5, 0x2ff0, 0x3096,
    0x3099, 0x30ff, 0x3105, 0x31e5, 0x31ef, 0xa48c, 0xa490, 0xa4c6, 0xa4d0, 0xa62b, 0xa640, 0xa6f7,
    0xa700, 0xa7dc, 0xa7f1, 0xa82c, 0xa830, 0xa839, 0xa840, 0xa877, 0xa880, 0xa8c5, 0xa8ce, 0xa8d9,
    0xa8e0, 0xa953, 0xa95f, 0xa97c, 0xa980, 0xa9d9, 0xa9de, 0xaa36, 0xaa40, 0xaa4d, 0xaa50, 0xaa59,
    0xaa5c, 0xaac2, 0xaadb, 0xaaf6, 0xab01, 0xab06, 0xab09, 0xab0e, 0xab11, 0xab16, 0xab20, 0xab6b,
    0xab70, 0xabed, 0xabf0, 0xabf9, 0xac00, 0xd7a3, 0xd7b0, 0xd7c6, 0xd7cb, 0xd7fb, 0xf900, 0xfa6d,
    0xfa70, 0xfad9, 0xfb00, 0xfb06, 0xfb13, 0xfb17, 0xfb1d, 0xfdcf, 0xfdf0, 0xfe19, 0xfe20, 0xfe6b,
    0xfe70, 0xfefc, 0xff01, 0xffbe, 0xffc2, 0xffc7, 0xffca, 0xffcf, 0xffd2, 0xffd7, 0xffda, 0xffdc,
    0xffe0, 0xffee, 0xfffc, 0xfffd,
];

const IS_NOT_PRINT16: &[u16] = &[
    0x00ad, 0x038b, 0x038d, 0x03a2, 0x0530, 0x0590, 0x061c, 0x06dd, 0x083f, 0x085f, 0x08e2, 0x0984,
    0x09a9, 0x09b1, 0x09de, 0x0a04, 0x0a29, 0x0a31, 0x0a34, 0x0a37, 0x0a3d, 0x0a5d, 0x0a84, 0x0a8e,
    0x0a92, 0x0aa9, 0x0ab1, 0x0ab4, 0x0ac6, 0x0aca, 0x0b00, 0x0b04, 0x0b29, 0x0b31, 0x0b34, 0x0b5e,
    0x0b84, 0x0b91, 0x0b9b, 0x0b9d, 0x0bc9, 0x0c0d, 0x0c11, 0x0c29, 0x0c45, 0x0c49, 0x0c57, 0x0c5b,
    0x0c8d, 0x0c91, 0x0ca9, 0x0cb4, 0x0cc5, 0x0cc9, 0x0cdf, 0x0cf0, 0x0d0d, 0x0d11, 0x0d45, 0x0d49,
    0x0d80, 0x0d84, 0x0db2, 0x0dbc, 0x0dd5, 0x0dd7, 0x0e83, 0x0e85, 0x0e8b, 0x0ea4, 0x0ea6, 0x0ec5,
    0x0ec7, 0x0ecf, 0x0f48, 0x0f98, 0x0fbd, 0x0fcd, 0x10c6, 0x1249, 0x1257, 0x1259, 0x1289, 0x12b1,
    0x12bf, 0x12c1, 0x12d7, 0x1311, 0x1680, 0x176d, 0x1771, 0x180e, 0x191f, 0x1a5f, 0x1b4d, 0x1f58,
    0x1f5a, 0x1f5c, 0x1f5e, 0x1fb5, 0x1fc5, 0x1fdc, 0x1ff5, 0x208f, 0x2d26, 0x2da7, 0x2daf, 0x2db7,
    0x2dbf, 0x2dc7, 0x2dcf, 0x2dd7, 0x2ddf, 0x2e9a, 0x3000, 0x3040, 0x3130, 0x318f, 0x321f, 0xa9ce,
    0xa9ff, 0xab27, 0xab2f, 0xfb37, 0xfb3d, 0xfb3f, 0xfb42, 0xfb45, 0xfe53, 0xfe67, 0xfe75, 0xffe7,
];

const IS_PRINT32: &[u32] = &[
    0x010000, 0x01004d, 0x010050, 0x01005d, 0x010080, 0x0100fa, 0x010100, 0x010102, 0x010107,
    0x010133, 0x010137, 0x01019c, 0x0101a0, 0x0101a0, 0x0101d0, 0x0101fd, 0x010280, 0x01029c,
    0x0102a0, 0x0102d0, 0x0102e0, 0x0102fb, 0x010300, 0x010323, 0x01032d, 0x01034a, 0x010350,
    0x01037a, 0x010380, 0x0103c3, 0x0103c8, 0x0103d5, 0x010400, 0x01049d, 0x0104a0, 0x0104a9,
    0x0104b0, 0x0104d3, 0x0104d8, 0x0104fb, 0x010500, 0x010527, 0x010530, 0x010563, 0x01056f,
    0x0105bc, 0x0105c0, 0x0105f3, 0x010600, 0x010736, 0x010740, 0x010755, 0x010760, 0x010767,
    0x010780, 0x0107ba, 0x010800, 0x010805, 0x010808, 0x010838, 0x01083c, 0x01083c, 0x01083f,
    0x01089e, 0x0108a7, 0x0108af, 0x0108e0, 0x0108f5, 0x0108fb, 0x01091b, 0x01091f, 0x010939,
    0x01093f, 0x010959, 0x010980, 0x0109b7, 0x0109bc, 0x0109cf, 0x0109d2, 0x010a06, 0x010a0c,
    0x010a35, 0x010a38, 0x010a3a, 0x010a3f, 0x010a48, 0x010a50, 0x010a58, 0x010a60, 0x010a9f,
    0x010ac0, 0x010ae6, 0x010aeb, 0x010af6, 0x010b00, 0x010b35, 0x010b39, 0x010b55, 0x010b58,
    0x010b72, 0x010b78, 0x010b91, 0x010b99, 0x010b9c, 0x010ba9, 0x010baf, 0x010c00, 0x010c48,
    0x010c80, 0x010cb2, 0x010cc0, 0x010cf2, 0x010cfa, 0x010d27, 0x010d30, 0x010d39, 0x010d40,
    0x010d65, 0x010d69, 0x010d85, 0x010d8e, 0x010d8f, 0x010e60, 0x010ead, 0x010eb0, 0x010eb1,
    0x010ec2, 0x010ec7, 0x010ed0, 0x010ed8, 0x010efa, 0x010f27, 0x010f30, 0x010f59, 0x010f70,
    0x010f89, 0x010fb0, 0x010fcb, 0x010fe0, 0x010ff6, 0x011000, 0x01104d, 0x011052, 0x011075,
    0x01107f, 0x0110c2, 0x0110d0, 0x0110e8, 0x0110f0, 0x0110f9, 0x011100, 0x011147, 0x011150,
    0x011176, 0x011180, 0x0111f4, 0x011200, 0x011241, 0x011280, 0x0112a9, 0x0112b0, 0x0112ea,
    0x0112f0, 0x0112f9, 0x011300, 0x01130c, 0x01130f, 0x011310, 0x011313, 0x011344, 0x011347,
    0x011348, 0x01134b, 0x01134d, 0x011350, 0x011350, 0x011357, 0x011357, 0x01135d, 0x011363,
    0x011366, 0x01136c, 0x011370, 0x011374, 0x011380, 0x01138b, 0x01138e, 0x0113c2, 0x0113c5,
    0x0113d8, 0x0113e1, 0x0113e2, 0x011400, 0x011461, 0x011480, 0x0114c7, 0x0114d0, 0x0114d9,
    0x011580, 0x0115b5, 0x0115b8, 0x0115dd, 0x011600, 0x011644, 0x011650, 0x011659, 0x011660,
    0x01166c, 0x011680, 0x0116b9, 0x0116c0, 0x0116c9, 0x0116d0, 0x0116e3, 0x011700, 0x01171a,
    0x01171d, 0x01172b, 0x011730, 0x011746, 0x011800, 0x01183b, 0x0118a0, 0x0118f2, 0x0118ff,
    0x011906, 0x011909, 0x011909, 0x01190c, 0x011938, 0x01193b, 0x011946, 0x011950, 0x011959,
    0x0119a0, 0x0119a7, 0x0119aa, 0x0119d7, 0x0119da, 0x0119e4, 0x011a00, 0x011a47, 0x011a50,
    0x011aa2, 0x011ab0, 0x011af8, 0x011b00, 0x011b09, 0x011b60, 0x011b67, 0x011bc0, 0x011be1,
    0x011bf0, 0x011bf9, 0x011c00, 0x011c45, 0x011c50, 0x011c6c, 0x011c70, 0x011c8f, 0x011c92,
    0x011cb6, 0x011d00, 0x011d36, 0x011d3a, 0x011d47, 0x011d50, 0x011d59, 0x011d60, 0x011d98,
    0x011da0, 0x011da9, 0x011db0, 0x011ddb, 0x011de0, 0x011de9, 0x011ee0, 0x011ef8, 0x011f00,
    0x011f3a, 0x011f3e, 0x011f5a, 0x011fb0, 0x011fb0, 0x011fc0, 0x011ff1, 0x011fff, 0x012399,
    0x012400, 0x012474, 0x012480, 0x012543, 0x012f90, 0x012ff2, 0x013000, 0x01342f, 0x013440,
    0x013455, 0x013460, 0x0143fa, 0x014400, 0x014646, 0x016100, 0x016139, 0x016800, 0x016a38,
    0x016a40, 0x016a69, 0x016a6e, 0x016ac9, 0x016ad0, 0x016aed, 0x016af0, 0x016af5, 0x016b00,
    0x016b45, 0x016b50, 0x016b77, 0x016b7d, 0x016b8f, 0x016d40, 0x016d79, 0x016e40, 0x016e9a,
    0x016ea0, 0x016eb8, 0x016ebb, 0x016ed3, 0x016f00, 0x016f4a, 0x016f4f, 0x016f87, 0x016f8f,
    0x016f9f, 0x016fe0, 0x016fe4, 0x016ff0, 0x016ff6, 0x017000, 0x018cd5, 0x018cff, 0x018d1e,
    0x018d80, 0x018df2, 0x01aff0, 0x01b122, 0x01b132, 0x01b132, 0x01b150, 0x01b152, 0x01b155,
    0x01b155, 0x01b164, 0x01b167, 0x01b170, 0x01b2fb, 0x01bc00, 0x01bc6a, 0x01bc70, 0x01bc7c,
    0x01bc80, 0x01bc88, 0x01bc90, 0x01bc99, 0x01bc9c, 0x01bc9f, 0x01cc00, 0x01ccfc, 0x01cd00,
    0x01ceb3, 0x01ceba, 0x01ced0, 0x01cee0, 0x01cef0, 0x01cf00, 0x01cf2d, 0x01cf30, 0x01cf46,
    0x01cf50, 0x01cfc3, 0x01d000, 0x01d0f5, 0x01d100, 0x01d126, 0x01d129, 0x01d172, 0x01d17b,
    0x01d1ea, 0x01d200, 0x01d245, 0x01d2c0, 0x01d2d3, 0x01d2e0, 0x01d2f3, 0x01d300, 0x01d356,
    0x01d360, 0x01d378, 0x01d400, 0x01d49f, 0x01d4a2, 0x01d4a2, 0x01d4a5, 0x01d4a6, 0x01d4a9,
    0x01d50a, 0x01d50d, 0x01d546, 0x01d54a, 0x01d6a5, 0x01d6a8, 0x01d7cb, 0x01d7ce, 0x01da8b,
    0x01da9b, 0x01daaf, 0x01df00, 0x01df1e, 0x01df25, 0x01df2a, 0x01e000, 0x01e018, 0x01e01b,
    0x01e02a, 0x01e030, 0x01e06d, 0x01e08f, 0x01e08f, 0x01e100, 0x01e12c, 0x01e130, 0x01e13d,
    0x01e140, 0x01e149, 0x01e14e, 0x01e14f, 0x01e290, 0x01e2ae, 0x01e2c0, 0x01e2f9, 0x01e2ff,
    0x01e2ff, 0x01e4d0, 0x01e4f9, 0x01e5d0, 0x01e5fa, 0x01e5ff, 0x01e5ff, 0x01e6c0, 0x01e6f5,
    0x01e6fe, 0x01e6ff, 0x01e7e0, 0x01e8c4, 0x01e8c7, 0x01e8d6, 0x01e900, 0x01e94b, 0x01e950,
    0x01e959, 0x01e95e, 0x01e95f, 0x01ec71, 0x01ecb4, 0x01ed01, 0x01ed3d, 0x01ee00, 0x01ee24,
    0x01ee27, 0x01ee3b, 0x01ee42, 0x01ee42, 0x01ee47, 0x01ee54, 0x01ee57, 0x01ee64, 0x01ee67,
    0x01ee9b, 0x01eea1, 0x01eebb, 0x01eef0, 0x01eef1, 0x01f000, 0x01f02b, 0x01f030, 0x01f093,
    0x01f0a0, 0x01f0ae, 0x01f0b1, 0x01f0f5, 0x01f100, 0x01f1ad, 0x01f1e6, 0x01f202, 0x01f210,
    0x01f23b, 0x01f240, 0x01f248, 0x01f250, 0x01f251, 0x01f260, 0x01f265, 0x01f300, 0x01f6d8,
    0x01f6dc, 0x01f6ec, 0x01f6f0, 0x01f6fc, 0x01f700, 0x01f7d9, 0x01f7e0, 0x01f7eb, 0x01f7f0,
    0x01f7f0, 0x01f800, 0x01f80b, 0x01f810, 0x01f847, 0x01f850, 0x01f859, 0x01f860, 0x01f887,
    0x01f890, 0x01f8ad, 0x01f8b0, 0x01f8bb, 0x01f8c0, 0x01f8c1, 0x01f8d0, 0x01f8d8, 0x01f900,
    0x01fa57, 0x01fa60, 0x01fa6d, 0x01fa70, 0x01fa7c, 0x01fa80, 0x01fa8a, 0x01fa8e, 0x01fac8,
    0x01facd, 0x01fadc, 0x01fadf, 0x01faea, 0x01faef, 0x01faf8, 0x01fb00, 0x01fbfa, 0x020000,
    0x02a6df, 0x02a700, 0x02b81d, 0x02b820, 0x02cead, 0x02ceb0, 0x02ebe0, 0x02ebf0, 0x02ee5d,
    0x02f800, 0x02fa1d, 0x030000, 0x03134a, 0x031350, 0x033479, 0x0e0100, 0x0e01ef,
];

const IS_NOT_PRINT32: &[u16] = &[
    0x000c, 0x0027, 0x003b, 0x003e, 0x018f, 0x039e, 0x057b, 0x058b, 0x0593, 0x0596, 0x05a2, 0x05b2,
    0x05ba, 0x0786, 0x07b1, 0x0809, 0x0836, 0x0856, 0x08f3, 0x0a04, 0x0a14, 0x0a18, 0x0e7f, 0x0eaa,
    0x10bd, 0x1135, 0x11e0, 0x1212, 0x1287, 0x1289, 0x128e, 0x129e, 0x1304, 0x1329, 0x1331, 0x1334,
    0x133a, 0x138a, 0x138f, 0x13b6, 0x13c1, 0x13c6, 0x13cb, 0x13d6, 0x145c, 0x1914, 0x1917, 0x1936,
    0x1c09, 0x1c37, 0x1ca8, 0x1d07, 0x1d0a, 0x1d3b, 0x1d3e, 0x1d66, 0x1d69, 0x1d8f, 0x1d92, 0x1f11,
    0x246f, 0x6a5f, 0x6abf, 0x6b5a, 0x6b62, 0xaff4, 0xaffc, 0xafff, 0xd455, 0xd49d, 0xd4ad, 0xd4ba,
    0xd4bc, 0xd4c4, 0xd506, 0xd515, 0xd51d, 0xd53a, 0xd53f, 0xd545, 0xd551, 0xdaa0, 0xe007, 0xe022,
    0xe025, 0xe6df, 0xe7e7, 0xe7ec, 0xe7ef, 0xe7ff, 0xee04, 0xee20, 0xee23, 0xee28, 0xee33, 0xee38,
    0xee3a, 0xee48, 0xee4a, 0xee4c, 0xee50, 0xee53, 0xee58, 0xee5a, 0xee5c, 0xee5e, 0xee60, 0xee63,
    0xee6b, 0xee73, 0xee78, 0xee7d, 0xee7f, 0xee8a, 0xeea4, 0xeeaa, 0xf0c0, 0xf0d0, 0xfac7, 0xfb93,
];

/// Go `strconv.IsPrint`.
#[must_use]
pub fn is_print(character: char) -> bool {
    let value = u32::from(character);
    if value <= 0xff {
        return (0x20..=0x7e).contains(&value) || ((0xa1..=0xff).contains(&value) && value != 0xad);
    }

    if value < 1 << 16 {
        let value = value as u16;
        let index = IS_PRINT16.partition_point(|candidate| *candidate < value);
        if index >= IS_PRINT16.len()
            || value < IS_PRINT16[index & !1]
            || IS_PRINT16[index | 1] < value
        {
            return false;
        }
        return IS_NOT_PRINT16.binary_search(&value).is_err();
    }

    let index = IS_PRINT32.partition_point(|candidate| *candidate < value);
    if index >= IS_PRINT32.len() || value < IS_PRINT32[index & !1] || IS_PRINT32[index | 1] < value
    {
        return false;
    }
    if value >= 0x20000 {
        return true;
    }
    IS_NOT_PRINT32
        .binary_search(&((value - 0x10000) as u16))
        .is_err()
}

/// Go `strconv.Quote` over a byte string -- what `%q` prints for one. A
/// printable rune stays verbatim; quote and backslash are escaped; the
/// named controls print as `\a`..`\v`; other runes print as `\x`, `\u`
/// or `\U` escapes; and every byte that is not valid UTF-8 prints as
/// `\xNN`.
#[must_use]
pub fn quote_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(quoted_capacity(bytes.len()));
    out.push('"');
    for chunk in bytes.utf8_chunks() {
        if !chunk.valid().is_empty() {
            write_quoted_text(&mut out, chunk.valid()).expect("writing to a String cannot fail");
        }
        for &byte in chunk.invalid() {
            write_hex_escape(&mut out, 'x', u32::from(byte), 2)
                .expect("writing to a String cannot fail");
        }
    }
    out.push('"');
    out
}

// Short escapes can expand by up to four output bytes per input byte.
fn quoted_capacity(len: usize) -> usize {
    2 + if len <= 16 { len * 4 } else { len }
}

fn write_quoted_text(out: &mut impl std::fmt::Write, text: &str) -> std::fmt::Result {
    if text
        .bytes()
        .all(|b| matches!(b, b' '..=b'~') && !matches!(b, b'"' | b'\\'))
    {
        return out.write_str(text);
    }
    for character in text.chars() {
        write_escaped_rune(out, character, '"', false)?;
    }
    Ok(())
}

fn write_hex_escape(
    out: &mut impl std::fmt::Write,
    prefix: char,
    value: u32,
    digits: u32,
) -> std::fmt::Result {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.write_char('\\')?;
    out.write_char(prefix)?;
    for index in (0..digits).rev() {
        out.write_char(char::from(HEX[((value >> (4 * index)) & 15) as usize]))?;
    }
    Ok(())
}

/// Go `strconv.QuoteToASCII` -- what `%+q` prints for a string.
#[must_use]
pub fn quote_to_ascii(text: &str) -> String {
    let mut out = String::with_capacity(quoted_capacity(text.len()));
    out.push('"');
    for character in text.chars() {
        write_escaped_rune(&mut out, character, '"', true).expect("writing to a String cannot fail");
    }
    out.push('"');
    out
}

/// Go `strconv.QuoteRuneToASCII` -- what `%+q` prints for a rune.
#[must_use]
pub fn quote_rune_to_ascii(character: char) -> String {
    let mut out = String::with_capacity(4);
    out.push('\'');
    write_escaped_rune(&mut out, character, '\'', true).expect("writing to a String cannot fail");
    out.push('\'');
    out
}

/// Go `strconv.CanBackquote`, of a valid UTF-8 text.
#[must_use]
pub fn can_backquote(text: &str) -> bool {
    text.chars().all(|character| match character {
        '\t' => true,
        '`' | '\u{7f}' | '\u{feff}' => false,
        character => character >= ' ',
    })
}

/// Go `strconv.QuoteRune` -- what `%q` prints for a rune or an integer:
/// a single-quoted Go character literal.
#[must_use]
pub fn quote_rune(character: char) -> String {
    let mut out = String::with_capacity(4);
    out.push('\'');
    write_escaped_rune(&mut out, character, '\'', false).expect("writing to a String cannot fail");
    out.push('\'');
    out
}

/// Go `appendEscapedRune(buf, r, quote, ascii_only, false)`.
fn write_escaped_rune(
    out: &mut impl std::fmt::Write,
    character: char,
    quote: char,
    ascii_only: bool,
) -> std::fmt::Result {
    if character == quote || character == '\\' {
        out.write_char('\\')?;
        return out.write_char(character);
    }
    if is_print(character) && (character.is_ascii() || !ascii_only) {
        return out.write_char(character);
    }
    match character {
        '\u{7}' => out.write_str("\\a"),
        '\u{8}' => out.write_str("\\b"),
        '\u{c}' => out.write_str("\\f"),
        '\n' => out.write_str("\\n"),
        '\r' => out.write_str("\\r"),
        '\t' => out.write_str("\\t"),
        '\u{b}' => out.write_str("\\v"),
        character if u32::from(character) < 0x20 || u32::from(character) == 0x7f => {
            write_hex_escape(out, 'x', u32::from(character), 2)
        }
        character if u32::from(character) < 0x10000 => {
            write_hex_escape(out, 'u', u32::from(character), 4)
        }
        character => write_hex_escape(out, 'U', u32::from(character), 8),
    }
}

/// Go `strconv.NumError`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NumError {
    /// Go `Func`: the failing function (`ParseInt`, `ParseUint`).
    pub func: &'static str,
    /// Go `Num`: the input.
    pub num: String,
    /// Go `Err`: `invalid syntax`, `value out of range`, or a base or bit
    /// size error.
    pub err: String,
}

impl std::fmt::Display for NumError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.write_message(formatter)
    }
}

impl NumError {
    /// Go `(*NumError).Error`.
    pub fn error(&self) -> String {
        let mut message = String::with_capacity(
            "strconv.: parsing : ".len()
                + self.func.len()
                + quoted_capacity(self.num.len())
                + self.err.len(),
        );
        self.write_message(&mut message)
            .expect("writing to a String cannot fail");
        message
    }

    fn write_message(&self, output: &mut impl std::fmt::Write) -> std::fmt::Result {
        output.write_str("strconv.")?;
        output.write_str(self.func)?;
        output.write_str(": parsing \"")?;
        write_quoted_text(output, &self.num)?;
        output.write_str("\": ")?;
        output.write_str(&self.err)
    }
}

impl std::error::Error for NumError {}

/// The text of a `NumError` whose `Num` is not UTF-8.
#[must_use]
pub fn num_error_text(func: &str, num: &[u8], err: &str) -> String {
    format!("strconv.{func}: parsing {}: {err}", quote_bytes(num))
}

/// Go `strconv.ErrSyntax`.
pub const ERR_SYNTAX: &str = "invalid syntax";
/// Go `strconv.ErrRange`.
pub const ERR_RANGE: &str = "value out of range";

enum IntegerError {
    Syntax,
    Range(u64),
    Base,
    BitSize,
}

#[cold]
fn num_error(func: &'static str, num: &str, error: IntegerError, base: u32, bits: u32) -> NumError {
    let err = match error {
        IntegerError::Syntax => ERR_SYNTAX.to_owned(),
        IntegerError::Range(_) => ERR_RANGE.to_owned(),
        IntegerError::Base => format!("invalid base {base}"),
        IntegerError::BitSize => format!("invalid bit size {bits}"),
    };
    NumError {
        func,
        num: num.to_owned(),
        err,
    }
}

fn lower(c: u8) -> u8 {
    c | (b'x' - b'X')
}

const RADIX_DIGITS: [u8; 256] = {
    let mut digits = [u8::MAX; 256];
    let mut value = 0;
    while value < 10 {
        digits[(b'0' + value) as usize] = value;
        value += 1;
    }
    while value < 36 {
        digits[(b'a' + (value - 10)) as usize] = value;
        digits[(b'A' + (value - 10)) as usize] = value;
        value += 1;
    }
    digits
};

/// Go `underscoreOK`: whether the underscores in `s` are where Go literal
/// syntax allows them.
fn underscore_ok(s: &str) -> bool {
    let mut s = s.as_bytes();
    // saw tracks the last character (class) we saw:
    // ^ for beginning of number, 0 for a base prefix, _ for an underscore,
    // and ! for none of the above.
    let mut saw = b'^';
    let mut i = 0;
    if !s.is_empty() && (s[0] == b'-' || s[0] == b'+') {
        s = &s[1..];
    }
    let mut hex = false;
    if s.len() >= 2 && s[0] == b'0' && matches!(lower(s[1]), b'b' | b'o' | b'x') {
        i = 2;
        saw = b'0';
        hex = lower(s[1]) == b'x';
    }
    while i < s.len() {
        let c = s[i];
        i += 1;
        if c.is_ascii_digit() || hex && (b'a'..=b'f').contains(&lower(c)) {
            saw = b'!';
            continue;
        }
        if c == b'_' {
            if saw != b'0' && saw != b'!' {
                return false;
            }
            saw = b'_';
            continue;
        }
        if saw == b'_' {
            return false;
        }
        saw = b'!';
    }
    saw != b'_'
}

/// Go `strconv.ParseUint(s, base, bitSize)`; on a range error the value is
/// the maximum, as Go returns it.
pub fn parse_uint(s: &str, base: u32, bit_size: u32) -> Result<u64, (u64, NumError)> {
    parse_unsigned(s, base, bit_size).map_err(|error| {
        let value = match error {
            IntegerError::Range(max) => max,
            _ => 0,
        };
        (value, num_error("ParseUint", s, error, base, bit_size))
    })
}

/// Go `strconv.ParseFloat(s, 64)`; on a range error the value is the signed
/// infinity, as Go returns it.
pub fn parse_float(s: &str) -> Result<f64, (f64, NumError)> {
    parse_float64(s).map_err(|error| {
        let (value, error) = match error {
            ParseFloatError::Syntax => (0.0, IntegerError::Syntax),
            ParseFloatError::Range if s.starts_with('-') => (f64::NEG_INFINITY, IntegerError::Range(0)),
            ParseFloatError::Range => (f64::INFINITY, IntegerError::Range(0)),
        };
        (value, num_error("ParseFloat", s, error, 10, 64))
    })
}

/// Go `strconv.ParseBool`.
pub fn parse_bool(s: &str) -> Result<bool, NumError> {
    match s {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(false),
        _ => Err(num_error("ParseBool", s, IntegerError::Syntax, 10, 64)),
    }
}

fn unsigned_max(bit_size: u32) -> u64 {
    match bit_size {
        0 | 64 => u64::MAX,
        _ => (1_u64 << bit_size) - 1,
    }
}

fn parse_short_decimal(digits: &[u8]) -> Result<u64, IntegerError> {
    let mut value = 0;
    for &byte in digits {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            return Err(IntegerError::Syntax);
        }
        value = value * 10 + u64::from(digit);
    }
    Ok(value)
}

fn parse_unsigned(s: &str, base: u32, bit_size: u32) -> Result<u64, IntegerError> {
    if s.is_empty() {
        return Err(IntegerError::Syntax);
    }
    if base == 10 {
        // Every decimal string of this length fits in the requested width.
        let max_digits = match bit_size {
            0 | 64 => 19,
            32 => 9,
            16 => 4,
            8 => 2,
            _ => 0,
        };
        if s.len() <= max_digits {
            return parse_short_decimal(s.as_bytes());
        }
    }
    let base0 = base == 0;
    let s0 = s;
    let mut digits = s.as_bytes();
    let base = match base {
        2..=36 => base,
        0 => {
            let mut base = 10;
            if digits[0] == b'0' {
                if digits.len() >= 3 && lower(digits[1]) == b'b' {
                    base = 2;
                    digits = &digits[2..];
                } else if digits.len() >= 3 && lower(digits[1]) == b'o' {
                    base = 8;
                    digits = &digits[2..];
                } else if digits.len() >= 3 && lower(digits[1]) == b'x' {
                    base = 16;
                    digits = &digits[2..];
                } else {
                    base = 8;
                    digits = &digits[1..];
                }
            }
            base
        }
        _ => return Err(IntegerError::Base),
    };
    if bit_size > 64 {
        return Err(IntegerError::BitSize);
    }
    // Skip runs of leading zeroes after reading the radix prefix.
    if digits.len() >= 32 {
        while let Some((b"0000000000000000", rest)) = digits.split_first_chunk::<16>() {
            digits = rest;
        }
    }
    // Cutoff is the smallest number such that cutoff*base > maxUint64.
    let cutoff = match base {
        10 => u64::MAX / 10 + 1,
        16 => u64::MAX / 16 + 1,
        _ => u64::MAX / u64::from(base) + 1,
    };
    let max_val = unsigned_max(bit_size);
    let mut underscores = false;
    let mut n: u64 = 0;
    for &c in digits {
        let d = RADIX_DIGITS[usize::from(c)];
        if u32::from(d) >= base {
            if base0 && c == b'_' {
                underscores = true;
                continue;
            }
            return Err(IntegerError::Syntax);
        }
        if n >= cutoff {
            // n*base overflows
            return Err(IntegerError::Range(max_val));
        }
        n *= u64::from(base);
        let n1 = n.wrapping_add(u64::from(d));
        if n1 < n || n1 > max_val {
            // n+d overflows
            return Err(IntegerError::Range(max_val));
        }
        n = n1;
    }
    if underscores && !underscore_ok(s0) {
        return Err(IntegerError::Syntax);
    }
    Ok(n)
}

/// Go `strconv.Atoi(s)`, `int` being 64 bits; on a range error the value is
/// the clamped bound, as Go returns it.
pub fn atoi(s: &str) -> Result<i64, (i64, NumError)> {
    parse_int(s, 10, 0).map_err(|(value, error)| (value, NumError { func: "Atoi", ..error }))
}

/// Go `strconv.ParseInt(s, base, bitSize)`; on a range error the value is
/// the clamped bound, as Go returns it.
pub fn parse_int(s: &str, base: u32, bit_size: u32) -> Result<i64, (i64, NumError)> {
    const FN: &str = "ParseInt";
    // Pick off leading sign.
    let (neg, unsigned) = match s.as_bytes().first() {
        Some(b'+') => (false, &s[1..]),
        Some(b'-') => (true, &s[1..]),
        _ => (false, s),
    };
    // Convert unsigned and check range.
    let un = match parse_unsigned(unsigned, base, bit_size) {
        Ok(un) => un,
        Err(IntegerError::Range(max)) => max,
        Err(error) => return Err((0, num_error(FN, s, error, base, bit_size))),
    };
    let bit_size = if bit_size == 0 { 64 } else { bit_size };
    let limit = (1_u64 << (bit_size - 1)) - u64::from(!neg);
    let n = un.min(limit) as i64;
    let value = if neg { n.wrapping_neg() } else { n };
    if un > limit {
        Err((
            value,
            num_error(FN, s, IntegerError::Range(limit), base, bit_size),
        ))
    } else {
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::{format_float, is_print, parse_bool, parse_float, quote_bytes, quote_rune};

    /// Go `%.4g`, including its non-finite spellings.
    #[test]
    fn test_format_g4() {
        assert_eq!(format_float(0.0001, b'g', 4, 64), "0.0001");
        assert_eq!(format_float(0.00001, b'g', 4, 64), "1e-05");
        assert_eq!(format_float(0.5, b'g', 4, 64), "0.5");
        assert_eq!(format_float(9999.0, b'g', 4, 64), "9999");
        assert_eq!(format_float(10000.0, b'g', 4, 64), "1e+04");
        // Rounding to four significant digits can push the value into the
        // exponent branch.
        assert_eq!(format_float(9999.5, b'g', 4, 64), "1e+04");
        assert_eq!(format_float(1.0006, b'g', 4, 64), "1.001");
        // `1.0005` is stored as 1.00049999...; both Go and Rust round it down.
        assert_eq!(format_float(1.0005, b'g', 4, 64), "1");
        assert_eq!(format_float(f64::NAN, b'g', 4, 64), "NaN");
        assert_eq!(format_float(f64::INFINITY, b'g', 4, 64), "+Inf");
        assert_eq!(format_float(f64::NEG_INFINITY, b'g', 4, 64), "-Inf");
    }

    /// `ParseInt`'s rules under `Atoi`'s name.
    #[test]
    fn atoi_as_go() {
        assert_eq!(super::atoi("+12"), Ok(12));
        for (text, value, message) in [
            ("", 0, "strconv.Atoi: parsing \"\": invalid syntax"),
            ("1_0", 0, "strconv.Atoi: parsing \"1_0\": invalid syntax"),
            ("a\u{7f}", 0, "strconv.Atoi: parsing \"a\\x7f\": invalid syntax"),
            ("-9223372036854775809", i64::MIN, "strconv.Atoi: parsing \"-9223372036854775809\": value out of range"),
        ] {
            let (got, error) = super::atoi(text).unwrap_err();
            assert_eq!((got, error.to_string().as_str()), (value, message));
        }
    }

    #[test]
    fn parse_float_and_bool_as_go() {
        assert_eq!(parse_float("0x1p-2"), Ok(0.25));
        for (text, value, message) in [
            ("1e999", f64::INFINITY, "strconv.ParseFloat: parsing \"1e999\": value out of range"),
            ("-1e999", f64::NEG_INFINITY, "strconv.ParseFloat: parsing \"-1e999\": value out of range"),
            ("1\u{200b}", 0.0, "strconv.ParseFloat: parsing \"1\\u200b\": invalid syntax"),
        ] {
            let (actual, error) = parse_float(text).unwrap_err();
            assert_eq!((actual, error.error().as_str()), (value, message));
        }
        assert_eq!((parse_bool("T"), parse_bool("False")), (Ok(true), Ok(false)));
        assert_eq!(parse_bool("tRUE").unwrap_err().error(), "strconv.ParseBool: parsing \"tRUE\": invalid syntax");
    }

    #[test]
    fn quote_rune_matches_go_strconv_quote_rune() {
        // Go: strconv.QuoteRune escapes the single quote, not the double one.
        assert_eq!(quote_rune('\''), r"'\''");
        assert_eq!(quote_rune('"'), "'\"'");
        assert_eq!(quote_rune('-'), "'-'");
        assert_eq!(quote_rune('\n'), r"'\n'");
        assert_eq!(quote_rune('\u{c3}'), "'\u{c3}'");
        assert_eq!(quote_rune('\u{ad}'), r"'\u00ad'");
    }

    #[test]
    fn quote_matches_go_strconv_quote() {
        // Go: strconv.Quote("\x89\a\xba%") over the raw bytes.
        assert_eq!(quote_bytes(b"\x89\x07\xba%"), r#""\x89\a\xba%""#);
        assert_eq!(quote_bytes(b"a\"b\\c"), r#""a\"b\\c""#);
        assert_eq!(quote_bytes("\u{8}\u{c}\u{b}\u{1}\u{7f}".as_bytes()), r#""\b\f\v\x01\x7f""#);
        assert_eq!(quote_bytes("猫\u{a0}\u{feff}\u{e0001}".as_bytes()), r#""猫\u00a0\ufeff\U000e0001""#);
        assert!(is_print('猫') && !is_print('\u{ad}'));
        assert_eq!(quote_bytes("\u{1e6c0}".as_bytes()), "\"\u{1e6c0}\"");
    }

    #[test]
    fn num_error_preserves_go_quoting() {
        use super::parse_int;

        for (input, expected) in [
            ("12x", r#"strconv.ParseInt: parsing "12x": invalid syntax"#),
            (
                "12\"\\\n\u{7f}猫\u{a0}",
                r#"strconv.ParseInt: parsing "12\"\\\n\x7f猫\u00a0": invalid syntax"#,
            ),
            (
                "9223372036854775808",
                r#"strconv.ParseInt: parsing "9223372036854775808": value out of range"#,
            ),
        ] {
            let (_, error) = parse_int(input, 10, 64).unwrap_err();
            assert_eq!(error.error(), expected);
            assert_eq!(error.to_string(), expected);
        }
    }

    /// Go `strconv` `TestParseInt64` / `TestParseInt64Base` cases.
    #[test]
    fn parse_int_follows_go() {
        use super::{parse_int, parse_uint};
        let ok = |s: &str, base: u32| parse_int(s, base, 64).unwrap();
        let err = |s: &str, base: u32| parse_int(s, base, 64).unwrap_err().1.to_string();
        assert_eq!(ok("12345", 10), 12345);
        assert_eq!(ok("-012345", 10), -12345);
        assert_eq!(ok("0x1f", 0), 31);
        assert_eq!(ok("-0X1F", 0), -31);
        assert_eq!(ok("0b101", 0), 5);
        assert_eq!(ok("0o17", 0), 15);
        assert_eq!(ok("017", 0), 15);
        assert_eq!(ok("1_000", 0), 1000);
        assert_eq!(ok("9223372036854775807", 10), i64::MAX);
        assert_eq!(ok("-9223372036854775808", 10), i64::MIN);
        assert_eq!(err("abc", 0), "strconv.ParseInt: parsing \"abc\": invalid syntax");
        assert_eq!(err("", 0), "strconv.ParseInt: parsing \"\": invalid syntax");
        assert_eq!(err("1_000", 10), "strconv.ParseInt: parsing \"1_000\": invalid syntax");
        assert_eq!(err("_1", 0), "strconv.ParseInt: parsing \"_1\": invalid syntax");
        assert_eq!(err("08", 0), "strconv.ParseInt: parsing \"08\": invalid syntax");
        assert_eq!(
            err("9223372036854775808", 10),
            "strconv.ParseInt: parsing \"9223372036854775808\": value out of range"
        );
        assert_eq!(parse_int("9223372036854775808", 10, 64).unwrap_err().0, i64::MAX);
        assert_eq!(parse_int("-9223372036854775809", 10, 64).unwrap_err().0, i64::MIN);
        assert_eq!(parse_uint("18446744073709551616", 10, 64).unwrap_err().0, u64::MAX);
        assert_eq!(parse_int("128", 10, 8).unwrap_err().0, 127);
    }

    #[test]
    fn integer_errors_follow_the_order_of_the_unsigned_scan() {
        use super::{parse_int, parse_uint, ERR_RANGE, ERR_SYNTAX};

        let (value, error) = parse_int("-256x", 10, 8).unwrap_err();
        assert_eq!(value, -128);
        assert_eq!(error.func, "ParseInt");
        assert_eq!(error.num, "-256x");
        assert_eq!(error.err, ERR_RANGE);

        let (value, error) = parse_int("-255x", 10, 8).unwrap_err();
        assert_eq!(value, 0);
        assert_eq!(error.err, ERR_SYNTAX);

        let (value, error) = parse_uint("256x", 10, 8).unwrap_err();
        assert_eq!(value, 255);
        assert_eq!(error.err, ERR_RANGE);

        // Go clamps the unsigned magnitude before checking the signed range.
        assert_eq!(parse_int("-2", 10, 1).unwrap(), -1);
    }

    #[test]
    fn leading_zeroes_preserve_radix_and_separator_rules() {
        use super::{parse_uint, ERR_SYNTAX};

        let zeroes = "0".repeat(64);
        assert_eq!(parse_uint(&zeroes, 10, 1).unwrap(), 0);
        assert_eq!(parse_uint(&format!("0x{zeroes}_F"), 0, 8).unwrap(), 15);
        assert_eq!(
            parse_uint(&format!("{zeroes}9"), 0, 64).unwrap_err().1.err,
            ERR_SYNTAX
        );
    }
}
