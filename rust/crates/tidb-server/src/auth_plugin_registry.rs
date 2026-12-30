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

//! The client-side protocol of a server-side authentication plugin.

/// Go `clientConn.authSwitchRequest`: select the executable plugin's client protocol.
pub(crate) fn client_plugin_name(
    plugins: &tidb_extension::SessionExtensions,
    server_plugin: &str,
) -> String {
    match server_plugin {
        "authentication_ldap_sasl" => "authentication_ldap_sasl_client".to_owned(),
        "authentication_ldap_simple" => "mysql_clear_password".to_owned(),
        _ => plugins
            .get_auth_plugin(server_plugin)
            .map(|p| p.required_client_side_plugin.as_str())
            .filter(|name| !name.is_empty())
            .unwrap_or(server_plugin)
            .to_owned(),
    }
}
