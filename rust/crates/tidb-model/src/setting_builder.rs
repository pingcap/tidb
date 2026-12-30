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

//! The `writeSetting*ToBuilder` helpers from `pkg/meta/model/placement.go`,
//! shared by the placement- and resource-group-settings renderers.

/// Go `writeSettingItemToBuilder`: append `item`, preceded by `separator`
/// when the builder is non-empty. Go's variadic separator functions each write
/// a fixed text, a space when none is given.
pub(crate) fn write_setting_item_to_builder(sb: &mut String, item: &str, separator: &str) {
    if !sb.is_empty() {
        sb.push_str(separator);
    }
    sb.push_str(item);
}

/// Go `writeSettingStringToBuilder`: `ITEM="value"` with `"` escaped to `\"`.
pub(crate) fn write_setting_string_to_builder(sb: &mut String, item: &str, value: &str, separator: &str) {
    write_setting_item_to_builder(sb, &format!("{item}=\"{}\"", value.replace('"', "\\\"")), separator);
}

/// Go `writeSettingIntegerToBuilder`: `ITEM=value`.
pub(crate) fn write_setting_integer_to_builder(sb: &mut String, item: &str, value: u64, separator: &str) {
    write_setting_item_to_builder(sb, &format!("{item}={value}"), separator);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_separator_goes_between_two_items() {
        let mut builder = String::new();
        write_setting_item_to_builder(&mut builder, "A=1", " ");
        write_setting_item_to_builder(&mut builder, "B=2", " ");
        write_setting_string_to_builder(&mut builder, "S", "a\"b", ", ");
        write_setting_integer_to_builder(&mut builder, "N", 7, " ");
        assert_eq!(builder, "A=1 B=2, S=\"a\\\"b\" N=7");
    }
}
