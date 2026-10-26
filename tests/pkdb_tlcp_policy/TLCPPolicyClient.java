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
import java.io.*;
import java.net.*;
import java.security.*;
import java.security.cert.*;
import java.sql.*;
import java.util.*;
import com.tencent.kona.crypto.KonaCryptoProvider;
import com.tencent.kona.pkix.KonaPKIXProvider;
import com.tencent.kona.ssl.KonaSSLProvider;

public class TLCPPolicyClient {
    public static void main(String[] args) throws Exception {
        Security.insertProviderAt(new KonaCryptoProvider(), 1);
        Security.insertProviderAt(new KonaPKIXProvider(), 2);
        Security.insertProviderAt(new KonaSSLProvider(), 3);
        if (args[0].equals("store")) {
            KeyStore store = KeyStore.getInstance("JKS", "KonaPKIX");
            store.load(null, new char[0]);
            try (InputStream input = new FileInputStream(args[1])) {
                CertificateFactory factory = CertificateFactory.getInstance("X.509", "KonaPKIX");
                int i = 0;
                for (java.security.cert.Certificate cert : factory.generateCertificates(input)) {
                    store.setCertificateEntry("ca" + i++, cert);
                }
            }
            try (OutputStream output = new FileOutputStream(args[2])) {
                store.store(output, new char[0]);
            }
            return;
        }
        Properties properties = new Properties();
        properties.setProperty("user", args[2]);
        properties.setProperty("password", System.getenv().getOrDefault("TLCP_TEST_PASSWORD", ""));
        properties.setProperty("sslMode", "DISABLED");
        properties.setProperty("tlcpMode", "REQUIRED");
        properties.setProperty("trustTlcpCertificateKeyStoreUrl", new File(args[3]).toURI().toString());
        properties.setProperty("fallbackToSystemTrustStore", "false");
        properties.setProperty("connectTimeout", "3000");
        properties.setProperty("socketTimeout", "3000");
        Class.forName("com.mysql.cj.jdbc.Driver");
        try (Connection connection = DriverManager.getConnection("jdbc:mysql://127.0.0.1:" + args[1] + "/", properties);
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery("SELECT 1, CONNECTION_ID()")) {
            boolean ok = result.next() && result.getInt(1) == 1;
            System.out.println("{\"connected\":true,\"ok\":" + ok + ",\"connection_id\":" + result.getLong(2) + "}");
        } catch (SQLException error) {
            List<String> causes = new ArrayList<>();
            for (Throwable cause = error; cause != null && causes.size() < 6; cause = cause.getCause()) {
                causes.add("\"" + cause.getClass().getSimpleName() + "\"");
            }
            System.out.println("{\"connected\":false,\"ok\":false,\"errno\":" + error.getErrorCode()
                + ",\"state\":\"" + error.getSQLState() + "\",\"causes\":[" + String.join(",", causes) + "]}");
        }
    }
}
