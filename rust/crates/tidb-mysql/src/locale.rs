// Copyright 2026 PingCAP, Inc.
// Licensed under the Apache License, Version 2.0 (the "License");

//! Locale-aware `FORMAT()` number grouping and separators.

use crate::charset::is_unicode_decimal_digit;
use std::{collections::HashMap, sync::OnceLock};

/// Separator/grouping rules for a MySQL locale.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LocaleFormatStyle {
    /// Thousands separator.
    pub thousands_separator: &'static str,
    /// Decimal point.
    pub decimal_point: &'static str,
    /// Whether grouping is 3 digits then repeated 2-digit groups.
    pub indian_grouping: bool,
}
const COMMA_DOT: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: ",",
    decimal_point: ".",
    indian_grouping: false,
};
const DOT_COMMA: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: ".",
    decimal_point: ",",
    indian_grouping: false,
};
const SPACE_COMMA: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: " ",
    decimal_point: ",",
    indian_grouping: false,
};
const NONE_COMMA: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: "",
    decimal_point: ",",
    indian_grouping: false,
};
const APOS_DOT: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: "'",
    decimal_point: ".",
    indian_grouping: false,
};
const APOS_COMMA: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: "'",
    decimal_point: ",",
    indian_grouping: false,
};
const NONE_DOT: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: "",
    decimal_point: ".",
    indian_grouping: false,
};
const INDIAN: LocaleFormatStyle = LocaleFormatStyle {
    thousands_separator: ",",
    decimal_point: ".",
    indian_grouping: true,
};

const COMMA_DOT_LOCALES: &[&str] = &[
    "aa_et", "af_za", "ak_gh", "am_et", "ar_ae", "ar_bh", "ar_dz", "ar_eg", "ar_in", "ar_iq",
    "ar_jo", "ar_kw", "ar_lb", "ar_ly", "ar_ma", "ar_om", "ar_qa", "ar_sd", "ar_ss", "ar_sy",
    "ar_tn", "ar_ye", "az_ir", "bi_vu", "bo_cn", "bo_in", "cy_gb", "dv_mv", "en_ag", "en_au",
    "en_bw", "en_ca", "en_gb", "en_hk", "en_ie", "en_il", "en_ng", "en_nz", "en_ph", "en_sg",
    "en_us", "en_za", "en_zm", "en_zw", "es_do", "es_gt", "es_hn", "es_ni", "es_pa", "es_pr",
    "es_sv", "es_us", "fa_ir", "ga_ie", "gd_gb", "gu_in", "gv_gb", "ha_ng", "he_il", "hi_in",
    "hy_am", "ig_ng", "ik_ca", "iu_ca", "ja_jp", "km_kh", "kn_in", "ko_kr", "ks_in", "kw_gb",
    "lg_ug", "lo_la", "mi_nz", "mr_in", "ms_my", "mt_mt", "my_mm", "ne_np", "nr_za", "om_et",
    "om_ke", "pa_in", "pa_pk", "sa_in", "sd_in", "si_lk", "sm_ws", "so_et", "so_ke", "so_so",
    "ss_za", "st_za", "sw_ke", "sw_tz", "th_th", "ti_et", "tk_tm", "tl_ph", "tn_za", "to_to",
    "ts_za", "ug_cn", "ur_in", "ur_pk", "ve_za", "xh_za", "yi_us", "yo_ng", "zh_cn", "zh_hk",
    "zh_sg", "zh_tw", "zu_za", "an_es", "az_az", "ca_ad", "ca_fr", "ca_it", "de_it", "en_dk",
    "es_pe", "ff_sn", "fy_de", "fy_nl", "ka_ge", "kl_gl", "ku_tr", "lb_lu", "li_be", "li_nl",
    "nl_aw", "sc_it", "se_no", "sq_mk", "tg_tj", "tr_cy", "wa_be", "br_fr", "kk_kz", "nn_no",
    "oc_fr", "uz_uz", "bs_ba", "el_cy", "es_cu", "ln_cd", "mg_mg", "rw_rw", "sr_me", "wo_sn",
    "es_mx", "ce_ru", "cv_ru", "ht_ht", "ia_fr", "ky_kg", "os_ru", "tt_ru", "aa_dj", "aa_er",
    "so_dj", "ti_er", "ps_af", "kv_ru", "su_id",
];
const DOT_COMMA_LOCALES: &[&str] = &[
    "be_by", "da_dk", "de_be", "de_de", "de_lu", "es_ar", "es_bo", "es_cl", "es_co", "es_ec",
    "es_es", "es_py", "es_uy", "es_ve", "fo_fo", "hu_hu", "id_id", "is_is", "lt_lt", "mn_mn",
    "ro_ro", "ru_ua", "sq_al", "tr_tr", "vi_vn", "nb_no", "uk_ua", "no_no",
];
const SPACE_COMMA_LOCALES: &[&str] = &[
    "cs_cz", "es_cr", "et_ee", "fi_fi", "lv_lv", "mk_mk", "ru_ru", "sk_sk", "sv_fi", "sv_se",
];
const NONE_COMMA_LOCALES: &[&str] = &[
    "el_gr", "gl_es", "pt_pt", "sl_si", "ca_es", "de_at", "eu_es", "fr_be", "hr_hr", "it_it",
    "nl_be", "nl_nl", "pt_br", "fr_ca", "fr_fr", "fr_lu", "pl_pl", "fr_ch", "bg_bg",
];

/// Returns a locale's rules and whether the case-insensitive locale was found.
/// Unknown locales use the source `en_US` fallback while returning false.
pub fn locale_format_style(locale: &str) -> (LocaleFormatStyle, bool) {
    static LOCALES: OnceLock<HashMap<&'static [u8], LocaleFormatStyle>> = OnceLock::new();
    let styles = LOCALES.get_or_init(|| {
        let mut styles = HashMap::new();
        for (locales, style) in [
            (COMMA_DOT_LOCALES, COMMA_DOT),
            (DOT_COMMA_LOCALES, DOT_COMMA),
            (SPACE_COMMA_LOCALES, SPACE_COMMA),
            (NONE_COMMA_LOCALES, NONE_COMMA),
            (&["de_ch"][..], APOS_DOT),
            (&["it_ch"][..], APOS_COMMA),
            (&["ar_sa", "sr_rs"][..], NONE_DOT),
            (&["en_in", "ta_in", "te_in"][..], INDIAN),
        ] {
            for locale in locales {
                styles.entry(locale.as_bytes()).or_insert(style);
            }
        }
        styles
    });
    let mut ascii = [0; 5];
    let lowered;
    let key = if locale.len() == ascii.len() && locale.is_ascii() {
        ascii.copy_from_slice(locale.as_bytes());
        ascii.make_ascii_lowercase();
        &ascii[..]
    } else {
        lowered = crate::to_lowercase_cow(locale);
        lowered.as_bytes()
    };
    styles.get(key).map_or((COMMA_DOT, false), |&style| (style, true))
}

impl LocaleFormatStyle {
    /// Go `formatByLocale`: appends `number` with `places` decimals. A number
    /// that does not begin with a digit (NaN, infinity) reads as zero.
    pub fn append_number(self, number: &str, places: u64, output: &mut Vec<u8>) {
        let style = self;
        let unsigned = number.strip_prefix('-').unwrap_or(number);
        let first = unsigned.as_bytes()[0];
        let (integer, rest) = match first {
            b'.' => ("0", unsigned),
            b'0'..=b'9' => unsigned.split_at(digit_prefix_len(unsigned)),
            _ => ("0", ""),
        };
        let negative = unsigned.len() < number.len() && (first.is_ascii_digit() || first == b'.');
        let separators = if style.indian_grouping {
            integer.len().saturating_sub(2) / 2
        } else {
            (integer.len() - 1) / 3
        };
        let (decimal, fraction) = if places == 0 {
            ("", &[][..])
        } else {
            (
                style.decimal_point,
                fraction_bytes(rest, integer.len() == 1, places),
            )
        };
        // Go passes int(position) - len(fraction) to strings.Repeat.
        let zeros = usize::try_from((places as isize).wrapping_sub(fraction.len() as isize))
            .expect("negative repeat count");
        let used = usize::from(negative)
            + integer.len()
            + separators * style.thousands_separator.len()
            + decimal.len()
            + fraction.len();
        let len = used.checked_add(zeros).expect("formatted number too large");
        let end = output.len() + len;
        output.reserve(len);
        if negative {
            output.push(b'-');
        }
        style.append_grouped_integer(integer.as_bytes(), output);
        output.extend_from_slice(decimal.as_bytes());
        output.extend_from_slice(fraction);
        output.resize(end, b'0');
    }

    /// Appends the grouped integer digits to a prepared output buffer.
    /// Grouping counts bytes, as does Go's locale formatter.
    fn append_grouped_integer(self, integer: &[u8], output: &mut Vec<u8>) {
        let separator = self.thousands_separator.as_bytes();
        if integer.len() <= 3 || separator.is_empty() {
            output.extend_from_slice(integer);
        } else if self.indian_grouping {
            let (leading, last) = integer.split_at(integer.len() - 3);
            append_groups(leading, 2, separator, output);
            output.extend_from_slice(separator);
            output.extend_from_slice(last);
        } else {
            append_groups(integer, 3, separator, output);
        }
    }
}

fn append_groups(integer: &[u8], width: usize, separator: &[u8], output: &mut Vec<u8>) {
    let first = (integer.len() - 1) % width + 1;
    output.extend_from_slice(&integer[..first]);
    for digits in integer[first..].chunks_exact(width) {
        output.extend_from_slice(separator);
        output.extend_from_slice(digits);
    }
}

/// Formats a decimal string using MySQL locale rules, returning the exact Go
/// string bytes and whether the locale was recognized. Numeric conversion
/// intentionally follows the source: it truncates at the first invalid
/// character and pads/truncates precision. The output is bytes because Go's
/// byte-counted grouping can split a UTF-8 rune.
pub fn format_by_locale(
    number: &str,
    precision: &str,
    locale: &str,
) -> Result<(Vec<u8>, bool), std::convert::Infallible> {
    // Go first tests rune(precision[0]), then parses the complete digit run
    // as an unsigned decimal. Non-ASCII digits in that run fail ParseUint.
    let places = if precision.as_bytes()[0].is_ascii_digit() {
        precision[..digit_prefix_len(precision)].parse::<u64>().unwrap_or(0)
    } else {
        0
    };
    let (style, found) = locale_format_style(locale);
    let mut output = Vec::new();
    style.append_number(number, places, &mut output);
    Ok((output, found))
}

// Scan long ASCII runs together. At the first other byte, resume at that
// character boundary with Go's Unicode decimal-digit classification.
fn digit_prefix_len(text: &str) -> usize {
    let blocks = text.as_bytes().as_chunks::<16>().0;
    let ascii_len = blocks
        .iter()
        .take_while(|block| {
            block
                .iter()
                .fold(true, |digits, byte| digits & byte.is_ascii_digit())
        })
        .count()
        * 16;
    text[ascii_len..]
        .char_indices()
        .find(|(_, c)| !is_unicode_decimal_digit(*c))
        .map_or(text.len(), |(i, _)| ascii_len + i)
}

fn fraction_bytes(rest: &str, single_integer_byte: bool, places: u64) -> &[u8] {
    let Some(fraction) = rest.strip_prefix('.') else {
        return &[];
    };
    let limit = usize::try_from(places)
        .unwrap_or(usize::MAX)
        .min(fraction.len());
    // With one integer byte, Go stops at a second point, so only the
    // requested prefix matters. Otherwise a later point discards the fraction.
    let scan = if single_integer_byte {
        &fraction[..fraction.ceil_char_boundary(limit)]
    } else {
        fraction
    };
    let end = digit_prefix_len(scan);
    if !single_integer_byte && fraction.as_bytes().get(end) == Some(&b'.') {
        return &[];
    }
    &fraction.as_bytes()[..end.min(limit)]
}
